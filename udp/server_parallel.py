"""Experimento Linux/free-threaded. W threads/loops/sockets, control propietario en W0."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import asdict
import json
import os
from pathlib import Path
import signal
import socket
import threading
import time
import uuid

from core.protocol import (MSG_ACK, MSG_ERROR, MSG_GROUP_DONE, MSG_GROUP_DONE_ACK,
    MSG_METRICS, MSG_METRICS_ACK, MSG_POSITION, MSG_REGISTER, MSG_START, MSG_START_ACK,
    MULTIPLEXED_VERSION, VERSION, ProtocolError, decode_message, encode_message,
    finish_position_forward, forward_data, identifier, message, prepare_position_forward)
from core.runtime import Counters, add_common_arguments, configure_socket, default_server_result, export_metrics_csv, policy_from, write_json
from core.registration import RegistrationState
from core.parallel_runtime import (ControlInbox, LinuxSampler, Notice, Routes, UdpDropTrace,
                                   require_runtime, runtime_probe, udp_sockets)
from core.protocol import GENERATOR_REQUESTS
from core.distributed_config import RunManifest
from core.udp_batch import AckReceiveObservation, AckSendObservation, BatchSender, DatagramStats
from core.worker_dispatch import ControlSender, DataInbox
from core.w0_fanout import PositionHelper
from core.path_trace import make_path_trace, selected_trace_options, trace_options

WORKER_COUNTS = (1, 2, 4, 6, 8, 16)
ARCHITECTURES = ('reuseport', 'separated', 'balanced', 'assist')
from core.remote_control import GeneratorInbox, RemoteNotice, RemoteRun


class RegistrationServer(RegistrationState):
    """Estado mutable de protocolo con un único propietario: loop del worker 0."""
    def __init__(self, worker, **config):
        super().__init__(**config)
        self.worker = worker
        self.stats = worker.stats
        self.full_registry = asyncio.Event()
        self.start_sent_at = worker.runtime.start_stamps
        self.done_sent_at = {}
        self.notice_event = asyncio.Event()
        self.notice_task = None
        self.notice_delay_max = 0.0
        self.data_done_at = None
        manifest = worker.runtime.manifest
        self.remote = RemoteRun(self, manifest) if manifest else None
        self.position_reports = {} if manifest and manifest.position_expiry else None
        self.grant_publish_seconds = self.grant_publish_cpu_seconds = self.grant_publish_max = 0.0
        self.grant_publish_count = 0
        self.initial_start_queue_ns = 0
        self.control_send_cpu_ns = Counter()
        self.notice_cpu_ns = 0
        self.notice_count = 0

    def _register(self, msg, addr):
        if self.remote:
            try:
                self.remote.before_register(msg, addr)
            except ValueError as exc:
                raise ProtocolError(str(exc)) from exc
        before = len(self.clients)
        if self.worker.path_trace is not None and self.worker.path_trace.full:
            self.worker.path_trace.control("receive", msg)
        super()._register(msg, addr)
        if self.worker.runtime.lan and before == 0 and self.clients:
            self.worker.runtime.lan_event('primer_registro_recibido', worker=self.worker.index)
        if self.remote and len(self.clients) > before:
            generator = msg['datos']['generador']
            self.remote.registered[generator] += 1
            if self.worker.runtime.lan:
                expected = self.remote.manifest.generator(generator).clients
                if self.remote.registered[generator] == expected:
                    self.worker.runtime.lan_event('generador_listo', generator=generator,
                        registered_clients=expected)

    def _registry_ready(self):
        if self.worker.runtime.lan:
            self.worker.runtime.lan_event('registro_completado', confirmed_clients=len(self.registration_confirmations))
        self.full_registry.set()  # activate publica rutas y abre todos los sockets antes de INICIO.

    def registration_report(self, end):
        report = super().registration_report(end)
        if self.remote:
            confirmed = Counter(self.clients[cid]['generator'] for cid in self.registration_confirmations)
            report['generators'] = {g.id: dict(expected_clients=g.clients,
                assigned_clients=self.remote.registered[g.id], confirmed_clients=confirmed[g.id],
                pending_clients=g.clients-confirmed[g.id]) for g in self.remote.manifest.generators}
        return report

    def fail(self, reason):
        if self.error is None and self.worker.path_trace is not None and self.worker.path_trace.full:
            self.worker.path_trace.error(reason)
        super().fail(reason)
        self.worker.runtime.abort(reason)

    def _send_raw(self, data, addr, kind):
        self.worker.send_raw(data, addr, kind)

    def _send(self, msg, addr):
        started = time.thread_time_ns()
        kind, body = msg['tipo'], msg['datos']
        runtime = self.worker.runtime
        first = False
        if kind == MSG_START and body['destino'] not in self.start_sent_at:
            cid = body['destino']
            stamp = time.perf_counter()
            if runtime.start_publication == 'shared':
                begin, cpu = time.perf_counter(), time.thread_time()
                with runtime.start_lock:
                    self.start_sent_at[cid] = stamp
                self._measure_publication(begin, cpu)
            else:
                self.start_sent_at[cid] = stamp
            first = True
        if kind == MSG_GROUP_DONE:
            self.done_sent_at.setdefault(body['destino'], time.perf_counter())
        super()._send(msg, addr)
        if self.worker.path_trace is not None and self.worker.path_trace.full:
            self.worker.path_trace.control("offer", msg)
        if first and len(self.start_sent_at) == 1 and runtime.lan:
            runtime.lan_event('inicio_simulacion', registered_clients=len(self.clients))
        if first and runtime.start_publication == 'broadcast':
            begin, cpu = time.perf_counter(), time.thread_time()
            for receiver in runtime.workers:
                receiver.publish_start(cid, stamp)
            self._measure_publication(begin, cpu)
        self.control_send_cpu_ns[kind] += time.thread_time_ns() - started

    def _measure_publication(self, begin, cpu):
        elapsed = time.perf_counter() - begin
        self.grant_publish_count += 1
        self.grant_publish_seconds += elapsed
        self.grant_publish_cpu_seconds += time.thread_time() - cpu
        self.grant_publish_max = max(self.grant_publish_max, elapsed)

    def accept_notice(self, notice):
        cid, kind = notice.client_id, notice.kind
        info = self.clients[cid]  # validado por rutas congeladas en el receptor
        if (notice.group_id != info['group_id'] or cid not in self.start_sent_at
                or notice.received_at < self.start_sent_at[cid]):
            raise ProtocolError('control recibido antes de INICIO')
        self.notice_delay_max = max(self.notice_delay_max, time.perf_counter() - notice.received_at)
        if kind == MSG_START_ACK:
            if notice.instance != self.instance_id:
                raise ProtocolError('INICIO_ACK de otra instancia')
            self.started_clients.add(cid)
            self.pending_controls.pop((MSG_START, cid), None)
            self._maybe_finish_group(info['group_id'])
            self.control_changed.set()
        elif kind == MSG_METRICS:
            v = self.neighbors_per_group - 1
            if self.position_reports is None:
                if (notice.expired is not None or notice.iterations != self.total_iterations
                        or notice.unique_acks != self.total_iterations * v):
                    raise ProtocolError('métricas de una simulación incompleta')
            else:
                expired = notice.expired
                complete = notice.iterations
                if (type(expired) is not int or complete + expired != self.total_iterations
                        or not complete*v <= notice.unique_acks <= complete*v + expired*(v-1)):
                    raise ProtocolError('recuento imposible de iteraciones o ACK')
                outcome = (complete, expired, notice.unique_acks)
                if cid in self.position_reports and self.position_reports[cid] != outcome:
                    raise ProtocolError('recuentos duplicados contradictorios')
                self.position_reports[cid] = outcome
            if cid in self.metrics:
                if self.metrics[cid] != notice.mean:
                    raise ProtocolError('métricas duplicadas contradictorias')
                self.stats.metrics_duplicates += 1
            else:
                self.metrics[cid] = notice.mean
                if len(self.metrics) == self.num_clients:
                    self.last_metrics_at = time.perf_counter()
                    self.all_metrics_event.set()
            self._send(self._control_message(MSG_METRICS_ACK, cid), info['addr'])
            self._maybe_finish_group(info['group_id'])
        elif kind == MSG_GROUP_DONE_ACK:
            if (notice.instance != self.instance_id or cid not in self.done_sent_at
                    or notice.received_at < self.done_sent_at[cid]
                    or info['group_id'] not in self.finished_groups):
                raise ProtocolError('GRUPO_FIN_ACK prematuro o de otra instancia')
            self.done_acks.add(cid)
            self.pending_controls.pop((MSG_GROUP_DONE, cid), None)
            self.control_changed.set()
            if (len(self.done_acks) == self.num_clients and len(self.metrics) == self.num_clients
                    and len(self.started_clients) == self.num_clients):
                self.complete_event.set()
                self.data_done_at = time.perf_counter()
                self.worker.runtime.protocol_done.set()
        else:
            raise ProtocolError('aviso de control desconocido')

    def position_totals(self):
        if self.position_reports is None:
            return {}
        complete = expired = ack = 0
        for c, e, a in self.position_reports.values():
            complete += c
            expired += e
            ack += a
        expected = self.num_clients*self.total_iterations*(self.neighbors_per_group-1)
        return dict(completed_iterations=complete, expired_iterations=expired,
                    ack_unique=ack, expected_acks=expected, missing_acks=expected-ack)

    def report(self):
        return dict(super().report(), **self.position_totals())

    async def notices(self):
        while True:
            self.notice_event.clear()
            started = time.thread_time_ns()
            for worker in self.worker.runtime.workers:
                if self.remote:
                    for notice in worker.generator_inbox.drain():
                        self.remote.handle(notice)
                for notice in worker.inbox.drain():
                    self.notice_count += 1
                    try:
                        self.accept_notice(notice)
                    except ProtocolError:
                        self.stats.protocol_errors += 1
            self.notice_cpu_ns += time.thread_time_ns() - started
            await self.notice_event.wait()


class ReceiverProtocol(asyncio.DatagramProtocol):
    def __init__(self, worker):
        self.worker = worker

    def connection_made(self, transport):
        self.worker.transport = transport
        if self.worker.server:
            self.worker.server.transport = transport

    def datagram_received(self, data, addr):
        self.worker.receive(data, addr)

    def error_received(self, exc):
        self.worker.stats.socket_errors += 1
        self.worker.runtime.abort(f'worker {self.worker.index}: UDP {exc}')

    def connection_lost(self, exc):
        self.worker.closed.set()
        if self.worker.server:
            self.worker.server.closed_event.set()


class Worker:
    HELPER_UTILIZATION = .65
    MIN_FANOUT_FOR_HELPER = 8

    def __init__(self, runtime, index):
        self.runtime, self.index = runtime, index
        self.routes = None  # asignado ANTES de Thread.start en los peers
        self.ready = threading.Event()
        self.finished = threading.Event()
        self.loop_ready = threading.Event()
        self.inbox = ControlInbox(3 * runtime.config['num_clients'])
        self.generator_inbox = GeneratorInbox(len(runtime.manifest.generators)) if runtime.manifest else None
        self.grant_lock = threading.Lock()  # solo publicaciones de control, nunca datos
        self.grant_pending = {}
        self.grant_armed = False
        self.local_starts = {}  # exclusivamente del loop receptor
        self.deferred = {}
        self.deferred_count = self.deferred_max = self.deferred_drops = 0
        self.grants_applied = 0
        self.grant_lag_sum = self.grant_lag_max = 0.0
        self.grant_lag_over_rto = 0
        self.stats = None
        self.data_received = self.data_forwarded = 0
        self.clients_seen = set()
        self.data_endpoints = set()
        self.data_wire_rx = self.control_wire_rx = 0
        self.cpu_stages = Counter()
        self.sample_batch = False
        self.start_shared_reads = 0
        self.work_inbox = DataInbox(self) if runtime.architecture in ('balanced','assist') and index < runtime.worker_count else None
        self.dispatch_rotation = self.dispatch_fallbacks = self.dispatch_moves = 0
        self.recent_cpu = 0.
        self.control_sender = None
        self.position_helpers = []
        self.next_helper = 0
        self.loop = self.stop = self.closed = self.transport = self.server = None
        self.inode = None
        self.result = None
        self.error = None
        self.native_id = None
        self.started_at = self.finished_at = self.cpu_seconds = None
        self.ready_at = None
        self.observation = None
        self.loop_lag_count = 0
        self.loop_lag_sum = self.loop_lag_max = 0.
        self.transport_queue_max = 0
        self.socket_last = {}
        self.buffers = {}
        self.probe = None
        self.demo_reuseport = None
        self.batch_sender = None
        self.path_trace = make_path_trace(runtime.trace_selection, runtime.trace_paths,
            n=runtime.config["num_clients"], v=runtime.config["neighbors_per_group"],
            i=runtime.config["total_iterations"])
        observe_ack = runtime.observe_ack_batch and runtime.batch_options is not None
        self.ack_batch_tx = AckSendObservation() if observe_ack else None
        self.ack_batch_rx = AckReceiveObservation() if observe_ack else None
        self.batch_stats = DatagramStats() if runtime.batch_options else None
        self.thread = threading.Thread(target=self.run, name=f'arc-udp-{index}', daemon=False)

    def run(self):
        self.native_id = threading.get_native_id()
        self.started_at = time.perf_counter()
        cpu_start = time.thread_time()
        self.stats = Counters()
        try:
            asyncio.run(self.serve())
        except BaseException as exc:
            self.error = f'{type(exc).__name__}: {exc}'
            self.runtime.abort(f'worker {self.index}: {self.error}')
        finally:
            self.finished_at = time.perf_counter()
            self.cpu_seconds = time.thread_time() - cpu_start
            self.result = {'worker': self.index, 'pid': os.getpid(), 'native_thread_id': self.native_id,
                'loop_id': id(self.loop), 'socket_inode': self.inode, 'error': self.error,
                'cpu_seconds': self.cpu_seconds,
                'cpu_percent_lifetime': 100 * self.cpu_seconds / (self.finished_at - self.started_at),
                'data_received': self.data_received, 'data_forwarded': self.data_forwarded,
                'data_observed_flows': len(self.data_endpoints),
                'data_physical_rx': self.data_wire_rx, 'control_physical_rx': self.control_wire_rx,
                'cpu_stage_samples': dict(self.cpu_stages),
                'start_cache_shared_reads': self.start_shared_reads,
                'dispatch_queue': self.work_inbox.report() if self.work_inbox else None,
                'dispatch_fallbacks': self.dispatch_fallbacks, 'dispatch_moves': self.dispatch_moves,
                'position_helpers': [helper.report() for helper in self.position_helpers],
                'control_egress_peak': self.control_sender.peak if self.control_sender else None,
                'unique_logical_clients': len(self.clients_seen),
                'unique_client_endpoints': (len({self.routes.clients[cid].addr for cid in self.clients_seen})
                    if self.routes and self.routes.wire_version == MULTIPLEXED_VERSION else len(self.clients_seen)),
                'counters': self.stats.report(),
                'startup_deferred_maximum': self.deferred_max,
                'startup_deferred_drops': self.deferred_drops, 'buffers': self.buffers,
                'control_inbox_maximum': self.inbox.maximum,
                'event_loop_lag': dict(samples=self.loop_lag_count,maximum_seconds=self.loop_lag_max,
                    mean_seconds=self.loop_lag_sum/self.loop_lag_count if self.loop_lag_count else None),
                'transport_queue_max_bytes': self.transport_queue_max,
                'grant_application': dict(count=self.grants_applied,
                    mean_seconds=self.grant_lag_sum/self.grants_applied if self.grants_applied else None,
                    maximum_seconds=self.grant_lag_max, over_initial_rto=self.grant_lag_over_rto),
                'runtime': self.probe}
            if self.batch_stats is not None:
                self.result['udp_batch'] = asdict(self.batch_stats)
            if self.ack_batch_rx is not None:
                self.result['ack_batch_rx'] = self.ack_batch_rx.report()
                self.result['ack_batch_tx'] = self.ack_batch_tx.report()
            if self.runtime.demo or self.runtime.lan:
                self.result['reuseport_enabled'] = self.demo_reuseport
            if self.path_trace is not None and self.runtime.result_path:
                path = Path(self.runtime.result_path).with_name(f'ruta-worker-{self.index}.json')
                try:
                    self.path_trace.save(path, self.runtime.config['session_id'], self.index)
                except OSError as exc:
                    self.result['trace_error'] = str(exc)
            self.finished.set()

    async def serve(self):
        self.loop = asyncio.get_running_loop()
        self.stop, self.closed = asyncio.Event(), asyncio.Event()
        self.loop_ready.set()
        if self.runtime.stop_flag.is_set():
            return
        is_owner = self is self.runtime.control_owner
        if is_owner:
            self.server = RegistrationServer(self, **self.runtime.config)
        sock = self.runtime.take_handoff_socket() if not is_owner and self.index == 0 else None
        prebound = sock is not None
        if sock is None:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            if self.runtime.demo or self.runtime.lan:
                self.demo_reuseport = bool(sock.getsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT))
            sock.setblocking(False)
            address = (self.runtime.config['host'], self.runtime.config['port']) if is_owner else self.runtime.address
            if not prebound:
                sock.bind(address)
            if is_owner:
                self.runtime.address = sock.getsockname()
            if sys_platform_linux():
                target = os.readlink(f'/proc/self/fd/{sock.fileno()}')
                self.inode = int(target.partition('[')[2].rstrip(']'))
            transport, _ = await self.loop.create_datagram_endpoint(lambda: ReceiverProtocol(self), sock=sock)
            sock = None  # ownership transferido al transport
            self.buffers = configure_socket(transport, self.runtime.config['receive_buffer'],
                                            self.runtime.config['send_buffer'])
            if self.server:
                self.server.buffers = self.buffers
            if self.runtime.transport_wrapper:
                self.transport = self.runtime.transport_wrapper(self.index, self.transport)
                if self.server:
                    self.server.transport = self.transport
            if self.batch_stats is not None:
                self.batch_sender = BatchSender(self.loop,self.runtime.config['session_id'],
                    self.runtime.batch_options, self._wire_send, self.batch_stats, ack_observation=self.ack_batch_tx)
            self.probe = runtime_probe()
            if self.runtime.enforce_runtime:
                require_runtime(self.probe)
            if self.index == 0:
                for index in range(self.runtime.w0_helpers):
                    self.position_helpers.append(PositionHelper(index, self.loop,
                        self.emit_prepared_position, self.position_helper_failed))
            self.ready_at = time.perf_counter()
            self.ready.set()
            monitor = asyncio.create_task(self.monitor())
            if is_owner:
                self.server.open_registration()
                self.runtime.bound.set()
                self.server.control_task = asyncio.create_task(self.server._control_loop())
                lifecycle = asyncio.create_task(self.activate())
                notices = asyncio.create_task(self.server.notices())
                self.server.notice_task = notices
                for task in (lifecycle, notices, self.server.control_task):
                    task.add_done_callback(self.task_finished)
            else:
                lifecycle = notices = None
            if self.runtime.stop_flag.is_set():
                self.stop.set()
            await self.stop.wait()
        finally:
            for helper in self.position_helpers:
                helper.close()
            if self.work_inbox is not None:
                self.work_inbox.close()
            if self.batch_sender is not None:
                self.batch_sender.close()
            if self.inode is not None:
                self.socket_last = udp_sockets().get(self.inode, {})
            if sock is not None:
                sock.close()
            for task in (locals().get('lifecycle'), locals().get('notices'), locals().get('monitor')):
                if task:
                    task.cancel()
            await asyncio.gather(*(task for task in (locals().get('lifecycle'), locals().get('notices'), locals().get('monitor')) if task),
                                 return_exceptions=True)
            if self.server:
                await self.server.close()
                if self.control_sender:
                    self.control_sender.close()
            elif self.transport:
                self.transport.close()
                await self.closed.wait()

    async def monitor(self):
        """Snapshot publicado por su loop: el supervisor nunca lee dicts DATA mutando."""
        while True:
            now, cpu = self.loop.time(), time.thread_time()
            await asyncio.sleep(.1)
            elapsed = self.loop.time()-now
            self.recent_cpu = (time.thread_time()-cpu)/elapsed
            lag=max(0,elapsed-.1)
            self.loop_lag_count+=1
            self.loop_lag_sum+=lag
            self.loop_lag_max=max(self.loop_lag_max,lag)
            transport=self.transport
            queue=transport.get_write_buffer_size() if hasattr(transport,'get_write_buffer_size') else 0
            self.transport_queue_max=max(self.transport_queue_max,queue)
            owner=self.server
            self.observation=dict(at=time.perf_counter(),worker=self.index,socket_inode=self.inode,lag_seconds=lag,cpu_fraction=self.recent_cpu,
                data_received=self.data_received,data_forwarded=self.data_forwarded,
                rx_by_type=dict(self.stats.rx_by_type),tx_by_type=dict(self.stats.tx_by_type),
                transport_queue_bytes=queue,timeouts=self.stats.timeouts,retries=self.stats.retransmissions,
                data_observed_flows=len(self.data_endpoints), data_physical_rx=self.data_wire_rx,
                control_physical_rx=self.control_wire_rx,
                data_batches_rx=self.batch_stats.batches_rx if self.batch_stats is not None else 0,
                cpu_stage_samples=dict(self.cpu_stages),
                dispatch_queue=self.work_inbox.report() if self.work_inbox else None,
                registered=len(owner.clients) if owner else None,
                confirmed=len(owner.registration_confirmations) if owner else None,
                expected=owner.num_clients if owner else None,
                registration_opened=owner.registration_opened_at if owner else None,
                registration_closed=owner.registered_at if owner else None,
                groups_finished=len(owner.finished_groups) if owner else None,
                first_start=owner.simulation_at if owner else None,
                started=len(owner.started_clients) if owner else None,
                metrics=len(owner.metrics) if owner else None,done_acks=len(owner.done_acks) if owner else None)

    def task_finished(self, task):
        if not task.cancelled() and task.exception() is not None:
            self.runtime.abort(f'coordinación: {task.exception()}')

    async def activate(self):
        await self.server.full_registry.wait()
        # Solo W0 ha podido recibir REGISTRO nuevos hasta este punto.
        snapshot = Routes.publish(self.server)
        self.routes = snapshot
        self.runtime.snapshot = snapshot
        self.runtime.published_at = time.perf_counter()
        self.runtime.published.set()  # sincronización explícita de publicación
        if self.runtime.architecture != 'reuseport':
            # Ambos descriptores se refieren al mismo socket del kernel.
            self.runtime.handoff_socket = self.transport.get_extra_info('socket').dup()
            egress = self.runtime.handoff_socket.dup()
            self.control_sender = ControlSender(self.loop, egress, self.control_send_failed)
            self.transport.close()
            await self.closed.wait()
            self.transport = self.control_sender
            if self.runtime.transport_wrapper:
                self.transport = self.runtime.transport_wrapper(self.index, self.transport)
            self.server.transport = self.transport
        for peer in self.runtime.workers:
            if peer is not self:
                peer.routes = snapshot
                self.runtime.start_worker(peer)
        while not all(worker.ready.is_set() for worker in self.runtime.workers):
            if self.runtime.stop_flag.is_set():
                return
            await asyncio.sleep(0.001)
        self.runtime.activated_at = time.perf_counter()
        self.runtime.activated.set()
        if self.runtime.lan:
            self.runtime.lan_event('workers_preparados', workers=len(self.runtime.workers))
        if self.runtime.trace_paths:
            self.runtime.path_started_at = time.perf_counter()
        started = time.thread_time_ns()
        for cid in range(1, snapshot.n + 1):
            self.server._schedule_control(MSG_START, cid)
        self.server.initial_start_queue_ns = time.thread_time_ns() - started

    def control_send_failed(self, exc):
        self.stats.socket_errors += 1
        self.runtime.abort(f'envío diferido de control: {exc}')

    def publish_start(self, cid, stamp):
        if self.index == 0:
            self.apply_grants({cid: stamp})
            return
        with self.grant_lock:
            self.grant_pending.setdefault(cid, stamp)
            wake = not self.grant_armed
            self.grant_armed = True
        if wake:
            try:
                self.loop.call_soon_threadsafe(self.flush_grants)
            except RuntimeError:
                if not self.runtime.stop_flag.is_set():
                    self.runtime.abort('loop receptor cerrado durante publicación de INICIO')

    def flush_grants(self):
        with self.grant_lock:
            batch = self.grant_pending
            self.grant_pending = {}
            self.grant_armed = False
        self.apply_grants(batch)

    def apply_grants(self, batch):
        for cid, stamp in batch.items():
            lag = time.perf_counter() - stamp
            self.grants_applied += 1
            self.grant_lag_sum += lag
            self.grant_lag_max = max(self.grant_lag_max, lag)
            self.grant_lag_over_rto += lag >= self.runtime.config['policy'].timeout
            self.local_starts.setdefault(cid, stamp)
            pending = self.deferred.pop(cid, ())
            self.deferred_count -= len(pending)
            for msg, data, addr, received in pending:
                try:
                    self.dispatch(msg, data, addr, received)
                except ProtocolError:
                    self.stats.protocol_errors += 1

    def _wire_send(self, addr, data):
        try:
            self.transport.sendto(data, addr)
            if self.path_trace is not None and self.runtime.path_started_at is not None:
                self.path_trace.activate(self.runtime.path_started_at)
                self.path_trace.wire('tx', data, addr)
        except OSError as exc:
            self.stats.socket_errors += 1
            self.runtime.abort(f'worker {self.index} sendto: {exc}')
            return False
        return True

    def send_raw(self, data, addr, kind, *, batchable=False):
        if self.batch_sender is not None:
            started = time.thread_time_ns() if self.sample_batch else None
            if batchable:
                self.batch_sender.offer(addr, data, kind=kind)
            else:
                self.batch_sender.direct(addr, data, kind=kind)
            if started is not None:
                self.cpu_stages['batch_and_send_data_sampled_ns'] += time.thread_time_ns() - started
        elif not self._wire_send(addr,data):
            return
        self.stats.sent(kind)
        if kind in (MSG_POSITION, MSG_ACK):
            self.data_forwarded += 1

    def emit_prepared_position(self, addr, data, batchable):
        self.send_raw(data, addr, MSG_POSITION, batchable=batchable)

    def position_helper_failed(self, error):
        self.runtime.abort(f'auxiliar de W0: {error}')

    def offload_position(self, msg, data, targets, cid):
        count = len(self.position_helpers)
        for offset in range(count):
            index = (self.next_helper + offset) % count
            if self.position_helpers[index].submit(msg, data, targets, cid, self.routes):
                self.next_helper = (index + 1) % count
                return True
        return False

    def send(self, msg, addr):
        msg['version'] = self.runtime.config['wire_version']
        self.send_raw(encode_message(msg), addr, msg['tipo'])
        if self.path_trace is not None and self.path_trace.full:
            self.path_trace.control("offer", msg)

    def receive(self, data, addr):
        if self.path_trace is not None and self.runtime.path_started_at is not None:
            self.path_trace.activate(self.runtime.path_started_at)
            self.path_trace.wire('rx', data, addr)
        if self.routes is None:
            if self.batch_stats is not None:
                self.batch_stats.physical_rx += 1
                self.batch_stats.physical_rx_bytes += len(data)
            if self.runtime.manifest:
                try:
                    msg = decode_message(data)
                    if msg['tipo'] in GENERATOR_REQUESTS:
                        self.stats.datagrams_received += 1
                        self.stats.received(msg['tipo'])
                        self.remote_request(msg, addr)
                        return
                except ProtocolError:
                    self.stats.protocol_errors += 1
                    return
            self.server.handle_datagram(data, addr)
            return
        # Un lote contiene solo DATA. La clasificación distingue mensajes y paquetes.
        sample = self.runtime.lan and (self.data_wire_rx + self.control_wire_rx) % 32 == 0
        begin = time.thread_time_ns() if sample else None
        try:
            messages = (self.batch_stats.receive(data, self.routes.session, self.runtime.batch_options)
                        if self.batch_stats is not None else (decode_message(data),))
        except ProtocolError:
            if self.batch_stats is None:
                self.stats.datagrams_received += 1
            self.stats.protocol_errors += 1
            return
        data_packet = messages[0]['tipo'] in (MSG_POSITION, MSG_ACK)
        if data_packet:
            self.data_wire_rx += 1
            self.data_endpoints.add(addr)
            if self.ack_batch_rx is not None:
                self.ack_batch_rx.received(addr, messages)
        else:
            self.control_wire_rx += 1
        if sample:
            stage = 'data' if data_packet else 'control'
            self.cpu_stages[f'{stage}_samples'] += 1
            self.cpu_stages[f'{stage}_decode_sampled_ns'] += time.thread_time_ns() - begin
            began_dispatch = time.thread_time_ns()
        if data_packet and self.work_inbox is not None:
            queued = self.assign_data(messages, data, addr)
            if sample:
                self.cpu_stages['data_assignment_sampled_ns'] += time.thread_time_ns() - began_dispatch
            if queued:
                return
        self.sample_batch = sample and data_packet and self.batch_sender is not None
        try:
            self.process_messages(messages, data, addr)
        finally:
            self.sample_batch = False
            if sample:
                self.cpu_stages[f'{stage}_dispatch_sampled_ns'] += time.thread_time_ns() - began_dispatch

    def assign_data(self, messages, data, addr):
        # POSICION pesa por sus reenvíos esperados, ACK por mensaje lógico.
        cost = sum(1 + (len(msg['datos']['pendientes']) if 'pendientes' in msg['datos']
                        else self.routes.v - 1) if msg['tipo'] == MSG_POSITION else 1
                   for msg in messages)
        peers = self.runtime.workers
        if len(peers) > 1:
            peer = peers[(self.index + 1 + self.dispatch_rotation % (len(peers)-1)) % len(peers)]
            self.dispatch_rotation += 1
        else:
            peer = self
        if self.runtime.architecture == 'assist':
            if (cost <= len(messages) or self.recent_cpu < .75 or
                    peer.recent_cpu + .1 >= self.recent_cpu or peer.work_inbox.cost() > cost*2):
                return False
            target = peer
        else:
            peer_cost = peer.work_inbox.cost()
            local_cost = self.work_inbox.cost()
            target = self
            if peer is not self and (peer_cost < local_cost or
                    (peer_cost == local_cost and peer.recent_cpu <= self.recent_cpu)):
                target = peer
        received = time.perf_counter()
        try:
            if target.work_inbox.put(messages, data, addr, cost, received, target is not self):
                self.dispatch_moves += target is not self
                return True
        except RuntimeError:
            if not self.runtime.stop_flag.is_set():
                self.runtime.abort('loop DATA cerrado al transferir un datagrama')
            return True
        self.dispatch_fallbacks += 1
        return False  # continuar por la ruta directa si la cola está llena

    def process_messages(self, messages, data, addr, received=None):
        capture = self.path_trace if self.path_trace is not None and self.path_trace.detailed else None
        packet = capture.datagram(len(messages), len(data)) if capture is not None else None
        for msg in messages:
            if capture is not None:
                capture.logical('decode', msg, datagram=packet)
            self.stats.datagrams_received += 1
            self.stats.received(msg['tipo'])
            if msg['tipo'] in (MSG_POSITION, MSG_ACK):
                self.data_received += 1
            try:
                self.dispatch(msg, data, addr, received)
            except ProtocolError:
                self.stats.protocol_errors += 1

    def dispatch(self, msg, data, addr, received=None):
        routes = self.routes
        if msg['sesion'] != routes.session or msg['version'] != routes.wire_version:
            raise ProtocolError('sesión o versión ajena')
        kind, body = msg['tipo'], msg['datos']
        if kind in GENERATOR_REQUESTS:
            self.remote_request(msg, addr)
            return
        if self.path_trace is not None and self.path_trace.full:
            self.path_trace.control("receive", msg)
        if kind == MSG_REGISTER:
            try:
                reply = routes.registration_reply(msg, addr)
            except ProtocolError:
                if (body['num_clientes'], body['num_vecinos'], body['total_iteraciones']) != (
                        routes.n, routes.v, routes.iterations):
                    self.send(message(MSG_ERROR, routes.session, token=body['token'],
                                      mensaje='N/V/I incompatibles con el servidor'), addr)
                raise
            self.stats.registration_duplicates += 1
            self.send(reply, addr)
            return
        route = routes.sender(msg, addr)
        cid = route.client_id
        self.clients_seen.add(cid)
        if kind != MSG_ACK:
            stamp = self.local_starts.get(cid)
            if stamp is None and self.runtime.start_publication == 'shared':
                if self is self.runtime.control_owner:
                    stamp = self.runtime.start_stamps.get(cid)
                else:
                    with self.runtime.start_lock:
                        stamp = self.runtime.start_stamps.get(cid)
                    self.start_shared_reads += 1
                if stamp is None:
                    raise ProtocolError('mensaje recibido antes del envío de INICIO')
                self.local_starts[cid] = stamp
            if stamp is None:
                if self.deferred_count >= self.runtime.defer_capacity:
                    self.deferred_drops += 1
                    return
                self.deferred.setdefault(cid, []).append((msg, data, addr,
                    received if received is not None else time.perf_counter()))
                self.deferred_count += 1
                self.deferred_max = max(self.deferred_max, self.deferred_count)
                return
            if received is not None and received < stamp:
                raise ProtocolError('mensaje recibido antes del envío de INICIO')
        if kind == MSG_POSITION:
            if not 1 <= body['iteracion'] <= routes.iterations:
                raise ProtocolError('iteración fuera de rango')
            targets = body.get('pendientes', routes.groups[route.group_id])
            if 'pendientes' in body and any(target == cid or target not in routes.groups[route.group_id]
                                           for target in targets):
                raise ProtocolError('vecinos pendientes inválidos')
            if self.path_trace is not None and self.path_trace.detailed:
                self.path_trace.logical('receive', msg)
            if (self.position_helpers and self.recent_cpu >= self.HELPER_UTILIZATION
                    and len(targets) >= self.MIN_FANOUT_FOR_HELPER
                    and self.offload_position(msg, data, targets, cid)):
                return
            prefix = (prepare_position_forward(msg)
                      if routes.wire_version == MULTIPLEXED_VERSION and routes.v > 1 else None)
            for target in targets:
                if target != cid:
                    destination = routes.clients[target]
                    payload = (data if prefix is None else
                               finish_position_forward(prefix, target, destination.token))
                    if self.path_trace is not None:
                        self.path_trace.logical('offer', msg, destination=target)
                    self.send_raw(payload, destination.addr, MSG_POSITION, batchable='pendientes' not in body)
        elif kind == MSG_ACK:
            target = body['destino']
            if (not 1 <= target <= routes.n or target == cid
                    or routes.clients[target].group_id != route.group_id
                    or not 1 <= body['iteracion'] <= routes.iterations):
                raise ProtocolError('ACK con origen/destino/grupo/iteración inválidos')
            destination = routes.clients[target]
            if self.path_trace is not None and self.path_trace.detailed:
                self.path_trace.logical('receive', msg)
            payload = forward_data(msg, data, target, destination.token)
            if self.path_trace is not None:
                self.path_trace.logical('offer', msg)
            self.send_raw(payload, destination.addr, MSG_ACK, batchable=True)
        elif kind in (MSG_START_ACK, MSG_GROUP_DONE_ACK, MSG_METRICS):
            notice = Notice(kind, cid, route.group_id,
                received if received is not None else time.perf_counter(), body.get('instancia', ''),
                body.get('latencia_media_ms'), body.get('total_iteraciones', 0), body.get('acks_unicos', 0),
                body.get('iteraciones_expiradas'))
            status, wake = self.inbox.put(notice)
            if status == 'conflict':
                raise ProtocolError('control duplicado contradictorio')
            if status == 'full':
                self.runtime.abort('buzón de control fuera del límite de identidades')
            if kind == MSG_METRICS:
                if status == 'duplicate':
                    self.stats.metrics_duplicates += 1
                elif (self.path_trace is not None and self.path_trace.detailed
                      and (status == 'new' or self.path_trace.full)):
                    self.path_trace.receive_metrics(msg, received)
            if wake:
                owner = self.runtime.control_owner
                try:
                    if self is owner:
                        owner.server.notice_event.set()
                    else:
                        owner.loop.call_soon_threadsafe(owner.server.notice_event.set)
                except RuntimeError:
                    if not self.runtime.stop_flag.is_set():
                        self.runtime.abort('coordinador cerrado con control pendiente')
        else:
            raise ProtocolError('tipo no admitido hacia el servidor')

    def remote_request(self, msg, addr):
        manifest = self.runtime.manifest
        if not manifest or (msg['sesion'], msg['version']) != (manifest.session, manifest.wire_version):
            raise ProtocolError('control remoto sin manifiesto, sesión o versión incompatible')
        body = msg['datos']
        if body['generador'] not in {s.id for s in manifest.generators}:
            raise ProtocolError('generador no autorizado')
        notice = RemoteNotice(msg['tipo'], body['generador'], tuple(body.items()), tuple(addr), time.perf_counter())
        owner = self.runtime.control_owner
        if self is owner:
            self.server.remote.handle(notice)
        else:
            self.generator_inbox.put(notice)
            owner.loop.call_soon_threadsafe(owner.server.notice_event.set)


def sys_platform_linux():
    import sys
    return sys.platform == 'linux'


class ParallelServer:
    def __init__(self, *, workers=1, host='0.0.0.0', port=8888, num_clients=100,
                 neighbors_per_group=25, total_iterations=5, session_id=None, policy=None,
                 deadline=120, control_rate=2000, receive_buffer=256*1024, send_buffer=256*1024,
                 result_path=None, ready_path=None, defer_capacity=1024,
                 enforce_runtime=True, transport_wrapper=None, manifest=None, terminal_linger=None,
                 minimum_vm_available_mib=0, live_path=None, demo=False, lan=False,
                 start_publication='shared', architecture='reuseport', observe_ack_batch=False, trace_udp=False,
                 w0_helpers=0, trace_paths=False, registration_timeout=None, trace_selection=None):
        from core.protocol import validate_configuration
        from core.runtime import DEFAULT_REGISTRATION_TIMEOUT, RetryPolicy, optional_registration_timeout, positive
        validate_configuration(num_clients, neighbors_per_group, total_iterations)
        if manifest and (num_clients, neighbors_per_group, total_iterations, session_id) != (
                manifest.n, manifest.v, manifest.i, manifest.session):
            raise ValueError('N/V/I/sesión no coinciden con el manifiesto')
        self.manifest = manifest
        self.batch_options = manifest.batch_options if manifest else None
        self.minimum_vm_available_bytes=minimum_vm_available_mib*1024*1024
        if minimum_vm_available_mib<0:
            raise ValueError('mínimo de RAM disponible no puede ser negativo')
        self.live_path=live_path
        self.demo = demo
        self.lan = lan
        if start_publication not in ('shared', 'broadcast'):
            raise ValueError('publicación de INICIO inválida')
        self.start_publication = start_publication
        if architecture not in ARCHITECTURES or (architecture != 'reuseport' and start_publication != 'shared'):
            raise ValueError('arquitectura inválida o incompatible con difusión de INICIO')
        self.architecture = architecture
        self.trace_paths = trace_paths
        self.trace_selection = trace_selection
        self.path_started_at = None
        self.trace_udp = trace_udp or trace_paths
        self.observe_ack_batch = observe_ack_batch or self.trace_udp
        if w0_helpers not in (0, 1, 2) or (w0_helpers and (architecture != 'reuseport'
                or workers != 6 or self.batch_options is None)):
            raise ValueError('auxiliares de W0 requieren reuseport, seis workers y multiplexed-batched')
        self.w0_helpers = w0_helpers
        self.worker_count = workers
        self.handoff_socket = None
        self.start_stamps = {}
        self.start_lock = threading.Lock()
        if workers not in WORKER_COUNTS:
            raise ValueError('workers debe ser 1, 2, 4, 6, 8 o 16')
        if not hasattr(socket, 'SO_REUSEPORT'):
            raise RuntimeError('SO_REUSEPORT no disponible')
        socket.inet_pton(socket.AF_INET, host)
        if not 0 <= port <= 65535 or min(receive_buffer, send_buffer) < 4096 or defer_capacity <= 0:
            raise ValueError('puerto, buffers o capacidad de transición inválidos')
        positive(deadline, 'deadline')
        if manifest:
            if registration_timeout is not None and registration_timeout != manifest.registration_timeout:
                raise ValueError('plazo de registro distinto del manifiesto')
            registration_timeout = manifest.registration_timeout
        elif registration_timeout is None:
            registration_timeout = DEFAULT_REGISTRATION_TIMEOUT
        optional_registration_timeout(registration_timeout)
        self.config = dict(registration_timeout=registration_timeout, host=host, port=port, num_clients=num_clients,
            neighbors_per_group=neighbors_per_group, total_iterations=total_iterations,
            session_id=identifier(session_id or uuid.uuid4().hex, 'sesion'), policy=policy or RetryPolicy(),
            deadline=deadline, control_rate=control_rate, receive_buffer=receive_buffer, send_buffer=send_buffer,
            wire_version=manifest.wire_version if manifest else VERSION,
            clients_per_socket=manifest.clients_per_socket if manifest else 1)
        retry_policy = self.config['policy']
        recovery = sum(min(retry_policy.max_timeout, retry_policy.timeout*2**j)
                       for j in range(retry_policy.max_attempts)) + retry_policy.max_timeout
        self.terminal_linger = recovery if terminal_linger is None else terminal_linger
        positive(self.terminal_linger, 'terminal_linger')
        self.enforce_runtime, self.transport_wrapper = enforce_runtime, transport_wrapper
        self.result_path, self.ready_path, self.defer_capacity = result_path, ready_path, defer_capacity
        self.stop_flag, self.bound, self.published, self.activated = (threading.Event() for _ in range(4))
        self.protocol_done = threading.Event()
        self.error_lock = threading.Lock()  # solo errores, fuera de la ruta de datos
        self.error = None
        self.started_lock = threading.Lock()  # solo ciclo de vida de los hilos
        self.started = []
        self.address = self.snapshot = self.activated_at = self.published_at = None
        self.workers = tuple(Worker(self, index) for index in range(workers))
        self.control_owner = self.workers[0] if architecture == 'reuseport' else Worker(self, workers)
        self.threads = self.workers if architecture == 'reuseport' else (*self.workers, self.control_owner)
        self.result = None
        self.initial_probe = None

    def take_handoff_socket(self):
        sock, self.handoff_socket = self.handoff_socket, None
        return sock

    def lan_event(self, event, **fields):
        print(json.dumps(dict(event=event, session=self.config['session_id'], **fields)), flush=True)

    def start_worker(self, worker):
        with self.started_lock:
            if self.stop_flag.is_set():
                return
            self.started.append(worker)
            worker.thread.start()

    def abort(self, reason):
        with self.error_lock:
            if self.error is None:
                self.error = reason
        self.request_stop()

    def request_stop(self):
        self.stop_flag.set()
        for worker in self.threads:
            if worker.loop_ready.is_set():
                try:
                    worker.loop.call_soon_threadsafe(worker.stop.set)
                except RuntimeError:
                    pass

    def run(self):
        self.initial_probe = runtime_probe()
        if self.enforce_runtime:
            require_runtime(self.initial_probe)
        sampler = LinuxSampler()
        udp_trace = UdpDropTrace() if self.trace_udp and sys_platform_linux() else None
        start = time.perf_counter()
        self.start_worker(self.control_owner)
        ready_written = False
        data_seen = False
        last_live = last_full_sample = 0.
        memory_low_since = None
        try:
            while not self.stop_flag.is_set():
                now = time.perf_counter()
                if self.enforce_runtime:
                    require_runtime()
                if self.bound.is_set() and not ready_written:
                    ready = {'event': 'ready', 'phase': 'registration', 'host': self.address[0],
                        'port': self.address[1], 'session': self.config['session_id'],
                        'instance': self.control_owner.server.instance_id, 'workers': len(self.workers),
                        'manifest_sha256': self.manifest.digest if self.manifest else None,
                        'active_receivers_at_ready': 1, 'runtime': self.initial_probe}
                    if self.ready_path:
                        write_json(self.ready_path, ready)
                    print(json.dumps(ready), flush=True)
                    ready_written = True
                if self.lan and not data_seen and self.activated.is_set() and any(w.data_forwarded for w in self.workers):
                    self.lan_event('data_iniciada')
                    data_seen = True
                sockets = udp_trace.sample(self.threads, self.activated.is_set()) if udp_trace is not None else None
                if udp_trace is None or now - last_full_sample >= .1:
                    sampler.sample(now, self.threads, sockets)
                    last_full_sample = now
                available=sampler.latest_vm.get('memavailable_bytes')
                if self.minimum_vm_available_bytes and available is not None and available<self.minimum_vm_available_bytes:
                    if memory_low_since is None:
                        memory_low_since=now
                    if now-memory_low_since>=.5:
                        self.abort('RAM disponible de la VM bajo el margen preventivo configurado')
                        break
                else:
                    memory_low_since=None
                if self.live_path and now-last_live>=1:
                    live = dict(at=now,vm=sampler.latest_vm,
                        workers=[w.observation for w in self.threads if w.observation],
                        sockets=sampler.socket_max)
                    if self.manifest:
                        live['session'] = self.manifest.session
                        live['manifest_sha256'] = self.manifest.digest
                        live['instance'] = self.control_owner.server.instance_id if ready_written else None
                        if sampler.samples:
                            sample = sampler.samples[-1]
                            live['rss_kib'] = sample['rss_kib']
                            live['cpu_percent'] = (sum(sample['thread_cpu_percent'].values())
                                                   if sample['thread_cpu_percent'] else None)
                    if self.demo:
                        sample = sampler.samples[-1]
                        live['demo'] = dict(rss_kib=sample['rss_kib'],
                            cpu_percent=sum(sample['thread_cpu_percent'].values())
                                if sample['thread_cpu_percent'] else None,
                            architecture=[dict(worker=w.index, pid=os.getpid(),
                                native_thread_id=w.native_id, loop_id=id(w.loop), socket_inode=w.inode,
                                reuseport_enabled=w.demo_reuseport, gil_enabled=w.probe['gil_enabled'])
                                for w in self.workers if w.ready.is_set()])
                    write_json(self.live_path, live)
                    last_live=now
                if self.protocol_done.is_set():
                    remote = self.control_owner.server.remote
                    if remote is None or (remote.all_released.is_set()
                            and now - remote.all_released_at >= self.terminal_linger):
                        self.request_stop()
                        break
                # El deadline administrativo acota DATA y cierre. REGISTRO no tiene plazo
                # global: el reloj empieza cuando todos los clientes han confirmado.
                server = self.control_owner.server
                registered = server.registered_at if server is not None else None
                if registered is not None and now - registered >= self.config['deadline']:
                    self.abort('deadline administrativo agotado')
                    break
                self.stop_flag.wait(udp_trace.INTERVAL if udp_trace is not None else .1)
        except BaseException as exc:
            self.abort(f'supervisor: {type(exc).__name__}: {exc}')
            raise
        finally:
            self.request_stop()
            with self.started_lock:
                started = tuple(self.started)
            for worker in started:
                worker.thread.join()
            if self.handoff_socket is not None:
                self.handoff_socket.close()
                self.handoff_socket = None
            end = time.perf_counter()
            server = self.control_owner.server
            data_started = [w for w in started if w in self.workers]
            base = server.report() if server else {}
            counters = Counters().report()
            total_data_rx = sum(w.data_received for w in started)
            duration = base.get('simulation_seconds') or (end - start)
            rows = []
            for worker in started:
                row = dict(worker.result)
                for key, value in row['counters'].items():
                    if isinstance(value, dict):
                        merged = Counter(counters[key]); merged.update(value); counters[key] = dict(merged)
                    else:
                        counters[key] += value
                row['data_rx_percent'] = 100 * row['data_received'] / total_data_rx if total_data_rx else 0
                row['data_rx_per_second'] = row['data_received'] / duration
                row['data_tx_per_second'] = row['data_forwarded'] / duration
                observed = dict(sampler.socket_max.get(worker.inode, {}))
                for key, value in worker.socket_last.items():
                    observed[key] = max(observed.get(key, 0), value)
                row['socket_observed'] = observed
                if worker in data_started:
                    rows.append(row)
            remote = server.remote if server else None
            success = (self.error is None and self.protocol_done.is_set() and len(data_started) == len(self.workers)
                       and (remote is None or len(remote.released) == len(self.manifest.generators)))
            tids = {str(w.native_id) for w in started}
            concurrent_cpu = max((sum(value for tid,value in sample['thread_cpu_percent'].items() if tid in tids)
                                  for sample in sampler.samples), default=0)
            self.result = dict(base, role='server', success=success, administrative_complete=success,
                simulation_complete=success and not base.get('expired_iterations', 0),
                error=self.error, counters=counters, total_seconds=end-start, workers=rows,
                administrative_deadline=dict(seconds=self.config['deadline'], starts='registro_completo',
                    registration_global_timeout_seconds=self.config['registration_timeout'],
                    registration_global_timeout_disabled=self.config['registration_timeout'] is None),
                simulation_clock=dict(start=server.simulation_at if server else None,
                    end=server.last_metrics_at if server else None),
                phase_clock=dict(created=start,first_registration=server.first_registration_at if server else None,
                    registered=server.registered_at if server else None,published=self.published_at,
                    first_start=min(server.start_sent_at.values()) if server and server.start_sent_at else None,
                    last_start=max(server.start_sent_at.values()) if server and server.start_sent_at else None,
                    last_metrics=server.last_metrics_at if server else None,data_done=server.data_done_at if server else None,
                    generators_done=remote.all_released_at if remote else None,finished=end),
                configured_workers=len(self.workers), server_process_pid=os.getpid(),
                runtime_initial=self.initial_probe, runtime_final=runtime_probe(),
                real_parallelism_eligible=self.enforce_runtime and success,
                routing_publication={'registered': len(server.clients) if server else 0,
                    'published_before_workers': self.published_at is not None and all(
                        self.published_at <= w.started_at for w in data_started if w is not self.control_owner),
                    'all_workers_ready_before_start': bool(server and server.start_sent_at) and all(
                        w.ready_at is not None and w.ready_at <= min(server.start_sent_at.values()) for w in data_started),
                    'activation_seconds': self.activated_at-start if self.activated_at else None},
                architecture=self.architecture, w0_helpers=self.w0_helpers,
                coordinator=(self.control_owner.result if self.architecture != 'reuseport' else None),
                control_owner_worker=self.control_owner.index, control_notice_max_delay_seconds=server.notice_delay_max if server else None,
                start_publication=self.start_publication,
                data_flows_seen_on_multiple_workers=sum(count > 1 for count in
                    Counter(addr for worker in started for addr in worker.data_endpoints).values()),
                control_cpu=dict(initial_start_queue_ns=server.initial_start_queue_ns,
                    sends_including_publication_ns=dict(server.control_send_cpu_ns),
                    inbox_including_control_sends_ns=server.notice_cpu_ns,
                    inbox_notices=server.notice_count) if server else None,
                start_authorization_publication=dict(count=server.grant_publish_count if server else 0,
                    total_seconds=server.grant_publish_seconds if server else 0,
                    cpu_seconds=server.grant_publish_cpu_seconds if server else 0,
                    maximum_seconds=server.grant_publish_max if server else 0,
                    start_spread_seconds=(max(server.start_sent_at.values())-min(server.start_sent_at.values()))
                        if server and server.start_sent_at else None),
                distributed=remote.report() if remote else None,
                terminal_linger_seconds=self.terminal_linger if remote else None,
                simultaneous_worker_cpu_peak_percent=concurrent_cpu,
                data_rx_per_second=total_data_rx/duration,
                data_tx_per_second=sum(w.data_forwarded for w in started)/duration,
                telemetry=sampler.report(end-start),
                udp_drop_trace=udp_trace.report() if udp_trace is not None else None)
            if self.lan:
                self.result['phase_clock'].update(listening=self.control_owner.ready_at,
                    all_workers_ready=self.activated_at)
            if self.lan and remote:
                statuses = self.result['distributed']
                states = {}
                for spec in self.manifest.generators:
                    count = statuses['registered_per_generator'][spec.id]
                    if spec.id in remote.released:
                        state = 'finalizado'
                    elif spec.id not in remote.generators:
                        state = 'ausente'
                    elif count < spec.clients:
                        state = 'registro_incompleto'
                    else:
                        state = 'cierre_pendiente'
                    states[spec.id] = dict(state=state, registered=count, expected=spec.clients)
                self.result['lan_generators'] = states
            if self.result_path:
                write_json(self.result_path, self.result)
                if self.result.get('success'):
                    export_metrics_csv(self.result, Path(self.result_path).parent / 'csv')
        return self.result


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description='Servidor experimental UDP Linux CPython free-threaded')
    add_common_arguments(parser)
    parser.set_defaults(host='0.0.0.0')
    parser.add_argument('--workers', type=int, default=1, choices=WORKER_COUNTS)
    parser.add_argument('--session')
    parser.add_argument('--ready-file')
    parser.add_argument('--registration-timeout', type=float,
                        help='solo pruebas: plazo global de REGISTRO; por defecto, desactivado')
    parser.add_argument('--control-rate', type=float, default=2000)
    parser.add_argument('--receive-buffer', type=int, default=256*1024)
    parser.add_argument('--send-buffer', type=int, default=256*1024)
    parser.add_argument('--defer-capacity', type=int, default=1024)
    parser.add_argument('--start-publication', choices=('shared', 'broadcast'), default='shared')
    parser.add_argument('--architecture', choices=ARCHITECTURES, default='reuseport')
    parser.add_argument('--observe-ack-batch', action='store_true')
    parser.add_argument('--trace-udp', action='store_true')
    parser.add_argument('--trace-paths', action='store_true')
    trace_options(parser)
    parser.add_argument('--w0-helpers', type=int, choices=(0, 1, 2), default=0)
    parser.add_argument('--check-runtime', action='store_true')
    parser.add_argument('--manifest', help='manifiesto global estático; habilita cierre remoto')
    parser.add_argument('--minimum-vm-available-mib',type=int,default=0)
    parser.add_argument('--live-file')
    parser.add_argument('--lan', action='store_true', help='eventos y diagnóstico del servidor LAN')
    parser.add_argument('--demo', action='store_true', help='exportar observación del supervisor')
    parser.set_defaults(clients=None, neighbors=None, iterations=None)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    instance = None
    try:
        if args.check_runtime:
            print(json.dumps(require_runtime()), flush=True)
            return 0
        manifest = RunManifest.read(args.manifest) if args.manifest else None
        session = identifier(args.session or (manifest.session if manifest else uuid.uuid4().hex), 'sesion')
        n, v, iterations = (args.clients if args.clients is not None else (manifest.n if manifest else 100),
            args.neighbors if args.neighbors is not None else (manifest.v if manifest else 25),
            args.iterations if args.iterations is not None else (manifest.i if manifest else 5))
        instance = ParallelServer(workers=args.workers, host=args.host, port=args.port,
            num_clients=n, neighbors_per_group=v,
            total_iterations=iterations, session_id=session, policy=policy_from(args), manifest=manifest,
            deadline=args.deadline, control_rate=args.control_rate,
            receive_buffer=args.receive_buffer, send_buffer=args.send_buffer,
            result_path=args.result or default_server_result(session), ready_path=args.ready_file,
            defer_capacity=args.defer_capacity,minimum_vm_available_mib=args.minimum_vm_available_mib,
            live_path=args.live_file, demo=args.demo, lan=args.lan, start_publication=args.start_publication,
            architecture=args.architecture, observe_ack_batch=args.observe_ack_batch, trace_udp=args.trace_udp,
            w0_helpers=args.w0_helpers, trace_paths=args.trace_paths, trace_selection=selected_trace_options(args),
            registration_timeout=args.registration_timeout)
        registration_trace = None
        if session.startswith('rac-regtr-'):
            from core.registration_trace import install_server
            registration_trace = install_server(instance, Worker, RegistrationServer,
                Path(instance.result_path).with_name('registro-app.jsonl'), session)
        previous = {}
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous[signum] = signal.signal(signum, lambda *_: instance.abort('señal de parada'))
        try:
            report = instance.run()
        finally:
            if registration_trace is not None:
                registration_trace.save()
            for signum, handler in previous.items():
                signal.signal(signum, handler)
        omitted = ('group_means_ms', 'telemetry')
        if args.lan:
            omitted += ('distributed', 'diagnostics')
        print(json.dumps({k:v for k,v in report.items() if k not in omitted}, ensure_ascii=False), flush=True)
        return 0 if report['success'] else 1
    except (ValueError, RuntimeError, OSError) as exc:
        error = {'success': False, 'error': str(exc), 'runtime': runtime_probe(), 'role': 'server'}
        if args.result and (instance is None or instance.result is None):
            write_json(args.result, error)
        print(json.dumps(error), flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
