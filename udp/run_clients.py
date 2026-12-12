"""Un generador asyncio independiente. No importa ni arranca SimulationServer."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import asdict
import json
from pathlib import Path
import random
import socket
import sys
import threading
import time
import signal

from core.client import SimulationClient
from core.protocol_rejections import ProtocolRejections
from core.path_trace import make_path_trace, selected_trace_options, trace_options
from core.client_mux import ClientSocket
from core.udp_batch import AckSendObservation, BatchSender, DatagramStats
from core.lan_runtime import (MAC_LAN_EXCLUDED_UDP_PORTS, adopt_udp_socket,
    check_generator_capacity, mac_ephemeral_udp_range, occupied_udp_ports, reserve_udp_sockets)
from core.protocol import MULTIPLEXED_VERSION, VERSION, identifier, validate_configuration
from core.runtime import (DEFAULT_REGISTRATION_TIMEOUT, optional_registration_timeout, Counters, RateLimiter, RetryPolicy, add_common_arguments,
    configure_socket, default_server_result, percentiles, policy_from, positive, write_json)
from core.distributed_config import RunManifest
from core.remote_control import GeneratorControl, validate_certificate
from core.parallel_runtime import udp_snmp, runtime_probe, key_values
from core.observability import memory_accounting


class PositionMeter:
    """Contadores del bucle local para DATA, fuera de la ruta de cada ACK."""

    def __init__(self):
        self.started = self.complete = self.expired = self.cancelled = 0
        self.inflight = self.peak = 0
        self.area = 0.0
        self.first = self.last = self.last_settled = None

    def update(self, now, delta):
        if self.last is not None:
            self.area += self.inflight * (now - self.last)
        self.last = now
        self.inflight += delta

    def start(self, now):
        self.update(now, 1)
        self.started += 1
        if self.first is None:
            self.first = now
        self.peak = max(self.peak, self.inflight)

    def settle(self, outcome):
        self.last_settled = time.perf_counter()
        self.update(self.last_settled, -1)
        if outcome is True:
            self.complete += 1
        elif outcome is False:
            self.expired += 1
        else:
            self.cancelled += 1

    def snapshot(self):
        now = time.perf_counter()
        return dict(started=self.started, complete=self.complete, expired=self.expired,
                    cancelled=self.cancelled, inflight=self.inflight, peak=self.peak,
                    first=self.first, last_settled=self.last_settled,
                    inflight_seconds=self.area + (self.inflight*(now-self.last) if self.last is not None else 0.0))


class ClientGenerator:
    def __init__(self, host, port, num_clients, neighbors, iterations, *, session_id,
                 server_result=None, result_path=None, generator_id="generador-1", local_clients=None,
                 local_host="0.0.0.0", timeout=60, deadline=120,
                 policy=None, request_rate=2000, retry_rate=100,
                 position_window=64, registration_window=64,
                 receive_buffer=64 * 1024, send_buffer=64 * 1024,
                 benchmark=False, verbose=False, client_factory=SimulationClient,
                 manifest=None, completion_mode=None, registration_rate=None, control_wrapper=None,
                 observe=False, export_samples=False, demo=False, lan=False, nat_keepalive=0,
                 bind_ports=None, observe_ack_batch=False, trace_udp=False, trace_paths=False,
                 registration_timeout=None, excluded_udp_ports=(), monitor_path=None, record_positions=False, trace_selection=None):
        validate_configuration(num_clients, neighbors, iterations)
        positive(timeout, "timeout")
        positive(deadline, "deadline")
        if manifest:
            if registration_timeout is not None and registration_timeout != manifest.registration_timeout:
                raise ValueError('plazo de registro distinto del manifiesto')
            registration_timeout = manifest.registration_timeout
        elif registration_timeout is None:
            registration_timeout = DEFAULT_REGISTRATION_TIMEOUT
        # None (por defecto): sin plazo global; el deadline del generador empieza tras REGISTRO.
        self.registration_timeout = optional_registration_timeout(registration_timeout)
        self.registration_opened_at = self.registration_deadline = self.registration_deadline_at = None
        if (type(position_window) is not int or position_window <= 0
                or type(registration_window) is not int or registration_window <= 0):
            raise ValueError("las ventanas deben ser enteros positivos")
        self.host, self.port = host, port
        self.n, self.v, self.i = num_clients, neighbors, iterations
        self.local_n = num_clients if local_clients is None else local_clients
        if type(self.local_n) is not int or not 1 <= self.local_n <= self.n:
            raise ValueError('N local debe ser entero entre 1 y N global')
        self.session_id = identifier(session_id, "sesion")
        self.generator_id = identifier(generator_id, "generador")
        self.server_result, self.result_path = Path(server_result) if server_result is not None else None, result_path
        self.completion_mode = completion_mode or ('local' if self.server_result is not None else 'remote')
        self.manifest, self.controller, self.control_wrapper = manifest, None, control_wrapper
        self.position_expiry = bool(manifest and manifest.position_expiry)
        self.position_recording = None
        if record_positions:
            if not self.position_expiry or not self.result_path:
                raise ValueError('--record-positions requiere position_expiry y --result')
            from core.position_recording import PositionRecording
            self.position_recording = PositionRecording(self.session_id, generator_id, self.n, self.v, self.i, self.local_n)
        if self.position_expiry and self.completion_mode != 'remote':
            raise ValueError('position_expiry requiere cierre remoto')
        if manifest:
            spec = manifest.generator(self.generator_id)
            if (manifest.session, manifest.n, manifest.v, manifest.i, spec.clients) != (
                    self.session_id, self.n, self.v, self.i, self.local_n):
                raise ValueError('N global/local, sesión o V/I no coinciden con el manifiesto')
            actual = dict(request_rate=request_rate, retry_rate=retry_rate, registration_rate=registration_rate,
                          position_window=position_window, registration_window=registration_window)
            if actual != spec.load():
                raise ValueError('presupuestos del generador distintos del manifiesto')
        if self.completion_mode not in ('local', 'remote'):
            raise ValueError('completion-mode debe ser local o remote')
        if self.completion_mode == 'remote' and manifest is None:
            raise ValueError('el cierre remoto exige un manifiesto global')
        if self.completion_mode == 'local' and self.server_result is None:
            raise ValueError('cierre local exige --server-result explícito')
        if self.local_n != self.n and manifest is None:
            raise ValueError('varios generadores exigen un manifiesto que valide la suma de N locales')
        self.local_host, self.timeout, self.deadline = local_host, timeout, deadline
        self.policy = policy or RetryPolicy()
        # Los clientes del generador consumen el jitter desde el mismo event loop.
        self.jitter_rng = random.Random()
        self.request_limiter, self.retry_limiter = RateLimiter(request_rate,observe), RateLimiter(retry_rate,observe)
        self.registration_limiter = RateLimiter(registration_rate,observe) if registration_rate is not None else None
        self.observe, self.export_samples = observe, export_samples
        self.monitor = None
        if monitor_path:
            if not (self.position_expiry and observe):
                raise ValueError('la telemetría de RAC Monitor requiere position_expiry y --observe')
            from monitor.metrics import GeneratorMonitor
            self.monitor = GeneratorMonitor(monitor_path)
        self.demo, self.demo_writer = demo, None
        if nat_keepalive and (self.completion_mode != 'remote' or not lan):
            raise ValueError('nat-keepalive solo se admite para el generador LAN remoto')
        if nat_keepalive:
            positive(nat_keepalive, 'nat-keepalive')
        if bind_ports is not None and (not lan or self.completion_mode != 'remote'):
            raise ValueError('--bind-ports exige un generador LAN con cierre remoto')
        self.lan = lan
        self.nat_keepalive = nat_keepalive
        self.nat_observations = dict(physical_flows=0, renewals_sent=0)
        self.mac_native_lan = sys.platform == 'darwin' and lan and self.completion_mode == 'remote'
        excluded = frozenset(excluded_udp_ports)
        if any(type(port) is not int or not 1 <= port <= 65535 for port in excluded):
            raise ValueError('puertos UDP excluidos fuera del intervalo 1–65535')
        if excluded and (not lan or self.completion_mode != 'remote' or bind_ports is None and not self.mac_native_lan):
            raise ValueError('--exclude-udp-port exige LAN con puertos locales explícitos; no controla NAT')
        self.excluded_udp_ports = excluded | MAC_LAN_EXCLUDED_UDP_PORTS if self.mac_native_lan else excluded
        self.bind_ports = bind_ports
        self.reserved_sockets = None
        self.port_policy = None
        self.wire_version = manifest.wire_version if manifest else VERSION
        self.clients_per_socket = manifest.clients_per_socket if manifest else 1
        self.shared_sockets = []
        self.batch_options = manifest.batch_options if manifest else None
        self.batch_sender = None
        self.path_trace = make_path_trace(trace_selection, trace_paths, n=self.n, v=self.v, i=self.i)
        if self.position_recording is not None and self.path_trace is not None:
            if self.path_trace.sample_only:
                self.position_recording.selection = self.path_trace.operations
                self.position_recording.metadata["capture_mode"] = "partial"
            elif self.path_trace.full:
                self.position_recording.metadata["capture_mode"] = "full"
        trace_udp = trace_udp or trace_paths
        self.first_events = {} if trace_udp else None
        self.ack_batch_tx = (AckSendObservation(per_socket=True, first_events=self.first_events)
                             if (observe_ack_batch or trace_udp) and self.batch_options else None)
        self.observations = []
        self.position_meter = PositionMeter() if observe and self.position_expiry else None
        self.protocol_rejections = ProtocolRejections(self.i)
        self.cpu_initial = key_values('/sys/fs/cgroup/cpu.stat') if observe else {}
        self.load = dict(request_rate=request_rate, registration_rate=registration_rate, retry_rate=retry_rate,
                         position_window=position_window, registration_window=registration_window)
        if retry_rate > request_rate:
            raise ValueError("retry-rate debe ser <= request-rate")
        self.position_window = asyncio.Semaphore(position_window)
        self.registration_window = asyncio.Semaphore(registration_window)
        self.receive_buffer, self.send_buffer = receive_buffer, send_buffer
        self.benchmark, self.verbose = benchmark, verbose and not benchmark
        self.client_factory = client_factory
        self.clients = []
        self.tasks = []
        self.created_at = time.perf_counter()
        # Primer INICIO aceptado: el servidor cerró REGISTRO. Desde ahí cuenta el deadline.
        self.registration_closed = asyncio.Event()
        self.registration_closed_at = None
        self.finished_at = None
        self.error = None
        self.success = False
        self.certificate = None
        self.result = None
        self.local_done_at = self.certificate_at = self.endpoints_closed_at = None
        self.loop_lag_max = self.loop_lag_sum = 0.0
        self.loop_lag_samples = 0
        self.monitor_task = None
        self.udp_initial = udp_snmp() if manifest else {}

    async def _monitor(self):
        loop = asyncio.get_running_loop()
        last_demo = last_trace = 0.
        trace_count = first_event_count = 0
        while True:
            expected = loop.time() + .1
            await asyncio.sleep(.1)
            lag = max(0, loop.time()-expected)
            self.loop_lag_max = max(self.loop_lag_max, lag)
            self.loop_lag_sum += lag
            self.loop_lag_samples += 1
            if self.first_events is not None:
                now = time.perf_counter()
                if len(self.first_events) != first_event_count or (trace_count < 12 and now - last_trace >= 1.):
                    totals = self.ack_batch_tx.by_reason if self.ack_batch_tx is not None else {}
                    urgent = totals.get('urgent_ack', {}).get('ack_logical', 0)
                    print(json.dumps(dict(event='traza_udp_generador', at=now,
                        first=self.first_events, lag_seconds=lag, urgent=urgent,
                        normal=sum(row['ack_logical'] for row in totals.values()) - urgent)), flush=True)
                    first_event_count = len(self.first_events)
                    trace_count += 1
                    last_trace = now
            if self.demo_writer is not None and loop.time()-last_demo>=1:
                await self.demo_writer.progress(self.clients)
                last_demo=loop.time()
            if self.monitor:
                self._publish_monitor()
            if self.observe:
                self.observations.append(dict(at=loop.time(),lag_seconds=lag,
                    cpu_seconds=time.process_time(),memory=memory_accounting(),
                    request_grants=self.request_limiter.observation['grants'],
                    retry_grants=self.retry_limiter.observation['grants'],
                    registration_grants=self.registration_limiter.observation['grants']
                        if self.registration_limiter else None))
                if self.position_meter is not None:
                    self.observations[-1]['position'] = self.position_sample()

    def _publish_monitor(self, final=False):
        try:
            self.monitor.publish(self, final)
        except Exception as exc:
            # La publicación opcional tampoco debe ocultar una excepción de UDP en el cierre.
            print(f'RAC Monitor: {exc}', file=sys.stderr)
            self.monitor.writer.shutdown(wait=False)
            self.monitor = None

    def position_sample(self):
        return dict(self.position_meter.snapshot(),
                    permits_used=self.load['position_window'] - self.position_window._value)

    async def _wait_certificate(self, proof=None):
        instances = {client.instance_id for client in self.clients}
        if len(instances) != 1 or None in instances:
            raise RuntimeError("los clientes no pertenecen a una misma instancia S")
        instance = instances.pop()
        if self.completion_mode == 'remote':
            if instance != self.controller.instance:
                raise RuntimeError('los clientes y el control pertenecen a instancias distintas')
            self.certificate = proof if proof is not None else await self.controller.certificate()
            return
        while True:
            try:
                report = json.loads(self.server_result.read_text(encoding="utf-8"))
            except (FileNotFoundError, json.JSONDecodeError):
                report = None
            if isinstance(report, dict) and (report.get("session"), report.get("instance")) == (
                    self.session_id, instance):
                if report.get("success") is not True:
                    raise RuntimeError(f"servidor incompleto: {report.get('error')}")
                self.certificate = validate_certificate(report, self.session_id, instance, self.n, self.v, self.i)
                return
            # Sondeo de coordinación local, fuera del dataplane y del RTT.
            await asyncio.sleep(0.01)

    async def _generate(self):
        loop = asyncio.get_running_loop()
        self.registration_opened_at = time.perf_counter()
        if self.registration_timeout is not None:
            self.registration_deadline = loop.time() + self.registration_timeout
            self.registration_deadline_at = self.registration_opened_at + self.registration_timeout
        # Resolución única de arranque, sin executor/thread interno del generador.
        addresses = socket.getaddrinfo(self.host, self.port, family=socket.AF_INET, type=socket.SOCK_DGRAM)
        remote_host, remote_port = addresses[0][4]
        if self.batch_options is not None:
            self.batch_sender = BatchSender(loop, self.session_id, self.batch_options,
                ClientSocket.emit, DatagramStats(), ack_observation=self.ack_batch_tx)
        if self.mac_native_lan and self.bind_ports is None:
            self.bind_ports = mac_ephemeral_udp_range()
        if self.bind_ports is not None:
            physical = self.manifest.socket_count(self.local_n)
            occupied = occupied_udp_ports() if self.monitor or self.mac_native_lan else ()
            self.reserved_sockets = reserve_udp_sockets(physical, self.local_host,
                (remote_host, remote_port), self.bind_ports, excluded_ports=self.excluded_udp_ports,
                occupied_ports=occupied)
            self.port_policy = dict(excluded=sorted(self.excluded_udp_ports),
                occupied_in_range=sorted(port for port in occupied
                                         if self.bind_ports[0] <= port <= self.bind_ports[1]),
                reserved_endpoints=[sock.getsockname() for sock in self.reserved_sockets])
        if self.completion_mode == 'remote':
            self.controller = GeneratorControl(self.manifest, self.manifest.generator(self.generator_id), self.policy)
            self.controller.protocol_rejections = self.protocol_rejections
            self.controller.first_events = self.first_events
            if self.reserved_sockets is None:
                await loop.create_datagram_endpoint(lambda: self.controller,
                    local_addr=(self.local_host, 0), remote_addr=(remote_host, remote_port))
            else:
                await adopt_udp_socket(loop, lambda: self.controller, self.reserved_sockets.popleft())
            if self.control_wrapper:
                self.controller.transport = self.control_wrapper(self.controller.transport)
            await self.controller.hello()
            self.registration_deadline = self.controller.registration_deadline
            self.registration_deadline_at = (None if self.registration_deadline is None else
                time.perf_counter() + self.registration_deadline - loop.time())
            if self.lan:
                print(json.dumps(dict(event='generador_conectado', generator=self.generator_id,
                    local_clients=self.local_n, observed_endpoint=self.controller.observed_endpoint)), flush=True)
            self.monitor_task = asyncio.create_task(self._monitor())
        client_options = {'wire_version': self.wire_version} if self.wire_version == MULTIPLEXED_VERSION else {}
        if self.position_expiry:
            client_options['position_expiry'] = True
        self.clients = [self.client_factory(remote_host, remote_port, self.i, self.timeout,
            num_clients=self.n, neighbors_per_group=self.v, session_id=self.session_id,
            generator_id=self.generator_id, policy=self.policy,
            request_limiter=self.request_limiter, retry_limiter=self.retry_limiter,
            registration_limiter=self.registration_limiter,
            position_window=self.position_window, registration_window=self.registration_window,
            local_host=self.local_host, receive_buffer=self.receive_buffer,
            send_buffer=self.send_buffer, verbose=self.verbose, jitter_rng=self.jitter_rng,
            **client_options) for _ in range(self.local_n)]
        for client in self.clients:
            client.registration_deadline = self.registration_deadline
            client.start_gate = self.registration_closed
            client.protocol_rejections = self.protocol_rejections
            client.first_events = self.first_events
            client.path_trace = self.path_trace
            client.position_meter = self.position_meter
            if self.position_recording is not None:
                client.position_recording = self.position_recording
            if self.monitor:
                client.rtt_observer = self.monitor.record_rtt
        if self.demo:
            from demo.events import EventWriter
            self.demo_writer = EventWriter(self.n, self.v, self.generator_id)
            for client in self.clients:
                client.demo_candidate = self.demo_writer
        if self.wire_version == MULTIPLEXED_VERSION:
            for start in range(0, self.local_n, self.clients_per_socket):
                clients = self.clients[start:start+self.clients_per_socket]
                receiver = ClientSocket(clients, self.session_id, self.batch_sender,
                                        self.protocol_rejections, self.path_trace)
                self.shared_sockets.append(receiver)
                if self.reserved_sockets is None:
                    transport, _ = await loop.create_datagram_endpoint(lambda: receiver,
                        local_addr=(self.local_host, 0), remote_addr=(remote_host, remote_port))
                else:
                    transport, _ = await adopt_udp_socket(loop, lambda: receiver, self.reserved_sockets.popleft())
                buffers = configure_socket(transport, self.receive_buffer, self.send_buffer)
                for client in clients:
                    client.buffers = buffers
                    endpoint = receiver if self.batch_sender is not None else transport
                    self.tasks.append(asyncio.create_task(client.run(keep_open=True,shared_transport=endpoint)))
        else:
            socket_options = {} if self.reserved_sockets is None else {'reserved_sockets': self.reserved_sockets}
            self.tasks = [asyncio.create_task(client.run(keep_open=True, **socket_options)) for client in self.clients]
        # Mantener los endpoints hasta poder recuperar el último GRUPO_FIN_ACK.
        if self.nat_keepalive:
            proof = await self._wait_with_nat()
            await self._wait_certificate(proof)
        else:
            await self._wait_local_clients()
            await self._wait_certificate()
        self.certificate_at = time.perf_counter()
        if any(client.error is not None for client in self.clients):
            raise RuntimeError("error UDP durante la espera del certificado")
        if self.controller:
            await self._close_client_endpoints()
            self.endpoints_closed_at = time.perf_counter()
            await self.controller.finish()
        self.success = True

    async def _close_client_endpoints(self):
        if self.batch_sender is not None:
            self.batch_sender.close()
        endpoints = self.shared_sockets if self.wire_version == MULTIPLEXED_VERSION else self.clients
        await asyncio.gather(*(endpoint.close() for endpoint in endpoints))

    async def _wait_local_clients(self):
        for completed in asyncio.as_completed(self.tasks):
            if not await completed:
                failures = [c.error for c in self.clients if c.error]
                raise RuntimeError(failures[0] if failures else "cliente fallido")
        self.local_done_at = time.perf_counter()

    async def _wait_with_nat(self):
        from core.lan_runtime import keep_client_endpoints

        local_done = asyncio.Event()

        async def wait_local():
            await self._wait_local_clients()
            local_done.set()

        keepalive = asyncio.create_task(keep_client_endpoints(
            self.clients, self.nat_keepalive, self.request_limiter,
            shared_sockets=self.shared_sockets, observations=self.nat_observations))
        local = asyncio.create_task(wait_local())
        certificate = asyncio.create_task(self.controller.certificate(
            idle_poll=self.nat_keepalive, local_done=local_done))
        try:
            _, proof = await asyncio.gather(local, certificate)
            return proof
        finally:
            for task in (keepalive, local, certificate):
                task.cancel()
            await asyncio.gather(keepalive, local, certificate, return_exceptions=True)

    async def run(self):
        if self.position_recording is not None:
            self.position_recording.start(Path(self.result_path).parent)
        generate = asyncio.create_task(self._generate())
        closed = asyncio.create_task(self.registration_closed.wait())
        try:
            # REGISTRO no tiene plazo global: el deadline del generador acota DATA y cierre.
            await asyncio.wait((generate, closed), return_when=asyncio.FIRST_COMPLETED)
            if generate.done():
                generate.result()
            else:
                self.registration_closed_at = time.perf_counter()
                await asyncio.wait_for(generate, self.deadline)
        except asyncio.TimeoutError:
            self.error = "deadline del generador agotado"
        except (ValueError, RuntimeError, OSError) as exc:
            self.error = str(exc)
        except asyncio.CancelledError:
            self.error = "generador cancelado"
            raise
        finally:
            for task in (generate, closed):
                if not task.done():
                    task.cancel()
            await asyncio.gather(generate, closed, return_exceptions=True)
            self.protocol_rejections.closing = True
            if self.monitor_task:
                self.monitor_task.cancel()
                await asyncio.gather(self.monitor_task, return_exceptions=True)
            for task in self.tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            if self.reserved_sockets is not None:
                while self.reserved_sockets:
                    self.reserved_sockets.popleft().close()
            await self._close_client_endpoints()
            if self.controller:
                await self.controller.close()
            self.finished_at = time.perf_counter()
            if self.demo_writer is not None:
                self.demo_writer.close()  # restaurar stdout antes del informe final
            if self.monitor is not None:
                self.monitor.writer.shutdown()  # finish telemetry before measuring generator threads
            recording_report = None
            if self.position_recording is not None:
                try:
                    recording_report = self.position_recording.write()
                except OSError as exc:
                    recording_report = {'error': str(exc)}
            self.result = self.report()
            if recording_report is not None:
                self.result['position_recording'] = recording_report
            if self.demo_writer is not None:
                self.result['demo_observation'] = self.demo_writer.report()
            if self.result_path:
                write_json(self.result_path, self.result)
                if self.monitor:
                    self._publish_monitor(final=True)
                if self.path_trace is not None:
                    try:
                        self.path_trace.save(Path(self.result_path).with_name('ruta-generador.json'),
                                             self.session_id, self.generator_id)
                    except OSError as exc:
                        print(f'RAC grabación: no se pudo guardar la traza de {self.generator_id}: {exc}', file=sys.stderr)
        return self.success

    def registration_report(self):
        now = self.finished_at or time.perf_counter()
        confirmed = [c.registration_confirmed_at for c in self.clients if c.registration_confirmed_at is not None]
        cutoff = min(now, self.registration_deadline_at) if self.registration_deadline_at is not None else now
        attempts = Counter(c.registration_attempts + c.registration_confirmation_attempts for c in self.clients)
        attempts[0] += self.local_n - len(self.clients)
        if not attempts[0]:
            del attempts[0]
        pending = Counter()
        pending['sin_primer_envio'] = self.local_n - len(self.clients)
        wait_ms, stalled = [], 0
        for client in self.clients:
            first = client.registration_first_send_at
            ack = client.registered_at
            done = client.registration_confirmed_at
            if first is None:
                pending['sin_primer_envio'] += 1
                continue
            if done is None:
                pending['sin_confirmacion_servidor' if ack is not None else 'sin_registro_ack'] += 1
            else:
                wait_ms.append((done - first) * 1000)
            longest_wait = max((ack or cutoff) - first,
                               (done or cutoff) - ack if ack is not None else 0)
            stalled += longest_wait >= 10
        end = max(confirmed) if len(confirmed) == self.local_n else cutoff
        return dict(timeout_seconds=self.registration_timeout,
                    global_timeout_disabled=self.registration_timeout is None,
                    expected_clients=self.local_n,
                    duration_seconds=end - self.registration_opened_at
                        if self.registration_opened_at is not None else None,
                    ack_received_clients=sum(c.registered_at is not None for c in self.clients),
                    confirmed_clients=len(confirmed), pending_clients=self.local_n - len(confirmed),
                    pending_by_reason=dict(pending),
                    attempts=sum(count * sent for sent, count in attempts.items()),
                    initial_stage_attempts=sum(c.registration_attempts for c in self.clients),
                    confirmation_stage_attempts=sum(c.registration_confirmation_attempts for c in self.clients),
                    attempts_per_client=dict(sorted(attempts.items())),
                    time_to_confirmation_ms=percentiles(wait_ms),
                    duplicate_acks=sum(c.registration_ack_duplicates for c in self.clients),
                    late_acks=sum(c.registration_ack_late for c in self.clients),
                    stall_threshold_seconds=10, clients_without_progress=stalled)

    def report(self):
        udp_final = udp_snmp() if self.manifest else {}
        counters = Counters().report()
        stats = [c.stats for c in self.clients] + [endpoint.stats for endpoint in self.shared_sockets]
        if self.controller:
            stats.append(self.controller.stats)
        for stat in stats:
            for name, value in stat.report().items():
                if isinstance(value, dict):
                    aggregate = Counter(counters[name])
                    aggregate.update(value)
                    counters[name] = dict(aggregate)
                else:
                    counters[name] += value
        registered = [c.registered_at for c in self.clients if c.registered_at is not None]
        starts = [c.simulation_at for c in self.clients if c.simulation_at is not None]
        ends = [c.iterations_finished_at for c in self.clients if c.iterations_finished_at is not None]
        samples=[value for c in self.clients for value in c.latencies]
        cpu_final=key_values('/sys/fs/cgroup/cpu.stat') if self.observe else {}
        expiry_data = {}
        if self.position_expiry:
            details = [
                dict(client=c.client_id, iteration=i, missing_ack_mask=hex(mask),
                     received_acks=c.num_neighbors-1-bin(mask).count('1'),
                     missing_acks=bin(mask).count('1'))
                for c in self.clients for i, mask in c.expired_positions
            ]
            expiry_data = dict(expired_iterations=len(details), expired_positions=details,
                position_timeouts=sum(c.position_timeouts for c in self.clients),
                position_retransmissions=sum(c.position_retransmissions for c in self.clients))
        return {"role": "generator", "session": self.session_id, **expiry_data,
                "registration": self.registration_report(),
                "generator": self.generator_id, "n": self.n, "v": self.v, "i": self.i,
                "n_global": self.n, "n_local": self.local_n, "completion_mode": self.completion_mode,
                "manifest_sha256": self.manifest.digest if self.manifest else None,
                "certificate_instance": self.certificate.get('instance') if self.certificate else None,
                "runtime": runtime_probe() if self.manifest else None,
                "simulation_clock": dict(start=min(starts) if starts else None,end=max(ends) if ends else None),
                "deadline": dict(seconds=self.deadline, starts='registro_completo',
                    started_at=self.registration_closed_at),
                "phase_clock": dict(created=self.created_at,registered=max(registered) if registered else None,
                    first_start=min(starts) if starts else None,last_start=max(starts) if starts else None,
                    iterations_finished=max(ends) if ends else None,local_done=self.local_done_at,
                    certificate=self.certificate_at,endpoints_closed=self.endpoints_closed_at,finished=self.finished_at),
                "limiter_observations": {name:limiter.observation for name,limiter in (
                    ('request',self.request_limiter),('retry',self.retry_limiter),('registration',self.registration_limiter)) if limiter},
                "observations": self.observations,
                "position_observation": self.position_sample() if self.position_meter is not None else None,
                "time_namespace": str(Path('/proc/self/ns/time').readlink())
                    if self.position_meter is not None and Path('/proc/self/ns/time').exists() else None,
                "nat_keepalive_observations": self.nat_observations,
                "cgroup_memory": memory_accounting() if self.observe else {},
                "cgroup_cpu_delta": {key:cpu_final[key]-value for key,value in self.cpu_initial.items() if key in cpu_final},
                "udp_namespace_delta": {k:udp_final[k]-v for k,v in self.udp_initial.items() if k in udp_final},
                "bind_ports": self.bind_ports, "udp_port_policy": self.port_policy,
                "udp_batch": asdict(self.batch_sender.stats) if self.batch_sender is not None else None,
                "client_mode": self.manifest.client_mode if self.manifest else 'independent',
                "wire_version": self.wire_version,
                "ack_batch_tx": self.ack_batch_tx.report() if self.ack_batch_tx is not None else None,
                "udp_first_events": self.first_events,
                "physical_client_endpoints": len({c.local_endpoint for c in self.clients if c.local_endpoint}),
                "ephemeral_port_range": Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().strip()
                    if self.manifest and Path('/proc/sys/net/ipv4/ip_local_port_range').exists() else None,
                "load": self.load, "python_threads": threading.active_count(),
                "os_threads": len(list(Path('/proc/self/task').iterdir())) if Path('/proc/self/task').exists() else None,
                "local_done_seconds": self.local_done_at-self.created_at if self.local_done_at else None,
                "certificate_seconds": self.certificate_at-self.created_at if self.certificate_at else None,
                "endpoints_closed_seconds": self.endpoints_closed_at-self.created_at if self.endpoints_closed_at else None,
                "global_close_wait_seconds": self.certificate_at-self.local_done_at
                    if self.certificate_at and self.local_done_at else None,
                "event_loop_lag": dict(maximum_seconds=self.loop_lag_max,
                    mean_seconds=self.loop_lag_sum/self.loop_lag_samples if self.loop_lag_samples else None),
                "control_counters": self.controller.stats.report() if self.controller else {},
                "control_endpoint": list(self.controller.local_endpoint) if self.controller else None,
                "server_endpoint": list(self.clients[0].peer) if self.clients else None,
                "control_observed_endpoint": self.controller.observed_endpoint if self.controller else None,
                "endpoints": [dict(id=c.client_id, group=c.group_id, endpoint=list(c.local_endpoint))
                              for c in self.clients if c.local_endpoint and c.client_id],
                "success": self.success, "server_close_validated": self.certificate is not None,
                "server_certificate_validated": bool(self.certificate and self.certificate["simulation_complete"]),
                "error": self.error, "registered_clients": sum(c.client_id > 0 for c in self.clients),
                "started_clients": len(starts), "completed_clients": sum(c.success for c in self.clients),
                "completed_iterations": sum(c.completed_iterations for c in self.clients),
                "group_done_clients": sum(c.success for c in self.clients),
                "metrics_confirmed_clients": sum(c.metrics_ack_received for c in self.clients),
                "missing_metrics_ack_client_ids": [c.client_id for c in self.clients
                    if c.client_id and not c.metrics_ack_received],
                "registration_seconds": max(registered) - self.created_at if registered else None,
                "simulation_seconds": max(ends) - min(starts) if ends and starts else None,
                "total_seconds": (self.finished_at or time.perf_counter()) - self.created_at,
                "latency": percentiles(samples),
                "latency_samples_ms": samples if self.export_samples else None,
                "counters": counters,
                "protocol_rejections": self.protocol_rejections.report(),
                "buffers_per_socket": self.clients[0].buffers if self.clients else {},
                "failures": [{"client_id": c.client_id, "token": c.token, "error": c.error}
                             for c in self.clients if c.error]}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Un proceso generador de N clientes UDP asyncio")
    add_common_arguments(parser)
    parser.add_argument("--session", help="la misma sesión que el servidor; implícita con manifiesto")
    parser.add_argument("--server-result", help="certificado JSON local del servidor")
    parser.add_argument('--manifest')
    parser.add_argument('--local-clients', type=int)
    parser.add_argument('--completion-mode', choices=('remote', 'local'))
    parser.add_argument('--observe',action='store_true')
    parser.add_argument('--monitor-file', help='snapshot de RAC Monitor, cada cinco segundos')
    parser.add_argument('--observe-ack-batch', action='store_true')
    parser.add_argument('--trace-udp', action='store_true')
    parser.add_argument('--trace-paths', action='store_true')
    trace_options(parser)
    parser.add_argument('--record-positions', action='store_true', help='grabar las operaciones DATA por bloques binarios')
    parser.add_argument('--export-samples',action='store_true')
    parser.add_argument('--lan', action='store_true', help='diagnóstico y preflight LAN')
    parser.add_argument('--nat-keepalive', type=float, default=0, help='intervalo de renovación UDP en segundos')
    parser.add_argument('--demo', action='store_true', help='muestra rotatoria acotada de clientes reales')
    parser.add_argument("--generator-id", default="generador-1")
    parser.add_argument("--local-host", default="0.0.0.0")
    parser.add_argument('--bind-ports', type=int, nargs=2, metavar=('DESDE', 'HASTA'))
    parser.add_argument('--exclude-udp-port', type=int, action='append', default=[], metavar='PUERTO',
                        help='puerto UDP local excluido, repetible')
    parser.add_argument("--timeout", type=float, default=60, help="límite por fase/operación")
    parser.add_argument("--request-rate", type=float, default=2000,
                        help="REGISTRO/POSICION/METRICAS iniciales y retries por segundo")
    parser.add_argument("--retry-rate", type=float, default=100)
    parser.add_argument('--registration-rate', type=float)
    parser.add_argument('--registration-timeout', type=float,
                        help='solo pruebas: plazo global de REGISTRO; por defecto, desactivado')
    parser.add_argument("--position-window", type=int, default=64)
    parser.add_argument("--registration-window", type=int, default=64)
    parser.add_argument("--receive-buffer", type=int, default=64 * 1024)
    parser.add_argument("--send-buffer", type=int, default=64 * 1024)
    parser.set_defaults(session=None, clients=None, neighbors=None, iterations=None,
        request_rate=None, retry_rate=None, position_window=None, registration_window=None)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    active_task = None
    stopping = False
    def terminate(*_):
        # No lanzar excepciones asíncronas dentro de asyncio.Runner/cleanup.
        nonlocal stopping
        stopping = True
        if active_task is not None and not active_task.done():
            active_task.get_loop().call_soon_threadsafe(active_task.cancel)
    signals = [signal.SIGTERM]
    if sys.platform == 'win32':
        signals.append(signal.SIGBREAK)
    previous = {sig: signal.signal(sig, terminate) for sig in signals}
    try:
        manifest = RunManifest.read(args.manifest) if args.manifest else None
        if manifest:
            spec = manifest.generator(args.generator_id)
            for attr, expected in dict(clients=manifest.n, neighbors=manifest.v, iterations=manifest.i,
                    session=manifest.session, local_clients=spec.clients, **spec.load()).items():
                value = getattr(args, attr)
                if value is not None and value != expected:
                    raise ValueError(attr + ' contradice el manifiesto')
                setattr(args, attr, expected)
        else:
            for attr, default in dict(clients=100, neighbors=25, iterations=5, request_rate=2000,
                    retry_rate=100, position_window=64, registration_window=64).items():
                if getattr(args, attr) is None:
                    setattr(args, attr, default)
            if args.session is None:
                raise ValueError('--session obligatorio sin manifiesto')
        if args.lan:
            local = args.local_clients or args.clients
            physical = manifest.socket_count(local) if manifest else local
            check_generator_capacity(physical, bind_ports=args.bind_ports)
        async def execute():
            nonlocal active_task
            active_task = asyncio.current_task()
            if stopping:
                asyncio.get_running_loop().call_soon(active_task.cancel)
            generator = ClientGenerator(args.host, args.port, args.clients, args.neighbors, args.iterations,
                session_id=args.session, server_result=args.server_result, result_path=args.result,
                local_clients=args.local_clients, manifest=manifest, completion_mode=args.completion_mode,
                registration_rate=args.registration_rate, registration_timeout=args.registration_timeout,
                observe=args.observe,monitor_path=args.monitor_file,record_positions=args.record_positions,export_samples=args.export_samples,demo=args.demo,
                lan=args.lan, nat_keepalive=args.nat_keepalive, bind_ports=args.bind_ports,
                excluded_udp_ports=args.exclude_udp_port,
                observe_ack_batch=args.observe_ack_batch, trace_udp=args.trace_udp, trace_paths=args.trace_paths,
                trace_selection=selected_trace_options(args),
                generator_id=args.generator_id, local_host=args.local_host, timeout=args.timeout,
                deadline=args.deadline, policy=policy_from(args), request_rate=args.request_rate,
                retry_rate=args.retry_rate, position_window=args.position_window,
                registration_window=args.registration_window, receive_buffer=args.receive_buffer,
                send_buffer=args.send_buffer, benchmark=args.benchmark, verbose=args.verbose)
            registration_trace = None
            if generator.session_id.startswith('rac-regtr-'):
                from core.registration_trace import install_generator
                registration_trace = install_generator(ClientGenerator, SimulationClient, ClientSocket,
                    Path(args.result).with_name('registro-app.jsonl'))
            try:
                ok = await generator.run()
            finally:
                if registration_trace is not None:
                    registration_trace.save()
            report = generator.result
            if args.lan:
                keys = ('generator', 'success', 'error', 'registered_clients', 'completed_iterations',
                        'metrics_confirmed_clients', 'latency')
                report = {key: report[key] for key in keys}
            print(json.dumps(report, ensure_ascii=False), flush=True)
            return 0 if ok else 1
        return asyncio.run(execute())
    except (ValueError, OSError) as exc:
        error = {"success": False, "error": str(exc)}
        if args.lan and args.result and not Path(args.result).exists():
            write_json(args.result, dict(error, role='generator', generator=args.generator_id))
        print(json.dumps(error), flush=True)
        return 1
    except KeyboardInterrupt:
        return 130
    except asyncio.CancelledError:
        return 130
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    raise SystemExit(main())
