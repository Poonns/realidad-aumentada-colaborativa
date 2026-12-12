"""Cliente virtual UDP: máquina de estados asyncio y ACK por vecino/iteración."""
from __future__ import annotations

import asyncio
import math
import random
from struct import Struct
import time
from typing import Optional
import uuid

from core.lan_runtime import adopt_udp_socket
from core.protocol import (ETHERNET_IPV4_UDP_PAYLOAD, MSG_ACK, MSG_ERROR, MSG_GROUP_DONE, MSG_GROUP_DONE_ACK,
    MSG_METRICS, MSG_METRICS_ACK, MSG_POSITION, MSG_REGISTER, MSG_REGISTER_ACK,
    MSG_START, MSG_START_ACK, MULTIPLEXED_VERSION, VERSION, ProtocolError, decode_message, encode_message,
    group_for, identifier, message, validate_configuration)
from core.runtime import Counters, RateLimiter, RetryExhausted, RetryPolicy, configure_socket, positive


class UDPClientProtocol(asyncio.DatagramProtocol):
    def __init__(self, client):
        self.client = client

    def connection_made(self, transport):
        self.client.transport = transport

    def datagram_received(self, data, addr):
        self.client.handle_datagram(data, addr)

    def error_received(self, exc):
        self.client.stats.socket_errors += 1
        self.client.fail(f"socket UDP: {exc}")

    def connection_lost(self, exc):
        self.client.closed_event.set()


_POSITION = Struct("=ddd")
_POSITION_SLOT_BYTES = 1 + _POSITION.size


class PositionHistory:
    """Primera posición por vecino e iteración, incluso después de enviar métricas."""

    __slots__ = ("width", "rows", "exact_coords")

    def __init__(self, width):
        self.width = width
        self.rows = {}
        self.exact_coords = None

    def record(self, iteration, neighbor_offset, coords):
        row = self.rows.get(iteration)
        if row is None:
            row = self.rows[iteration] = bytearray(_POSITION_SLOT_BYTES * self.width)
        offset = neighbor_offset * _POSITION_SLOT_BYTES
        if row[offset]:
            stored = _POSITION.unpack_from(row, offset + 1)
            if self.exact_coords is not None:
                stored = self.exact_coords.get((iteration, neighbor_offset), stored)
            if stored != tuple(coords):
                raise ProtocolError("POSICION duplicada con coordenadas contradictorias", reason="posicion_contradictoria")
            return True

        x, y, z = coords
        # JSON también admite enteros que no son representables en un double.
        if type(x) is int or type(y) is int or type(z) is int:
            exact = (x, y, z)
            if exact != (float(x), float(y), float(z)):
                if self.exact_coords is None:
                    self.exact_coords = {}
                self.exact_coords[iteration, neighbor_offset] = exact
        _POSITION.pack_into(row, offset + 1, x, y, z)
        row[offset] = 1
        return False


class Operation:
    __slots__ = ("iteration", "pending_acks", "complete", "sent_at", "last_ack_at", "record_offset")

    def __init__(self, iteration, pending_acks, *, sent_at=None):
        self.iteration = iteration
        self.pending_acks = pending_acks
        self.complete = asyncio.Event()
        self.sent_at = sent_at
        self.last_ack_at = None
        self.record_offset = None


class SimulationClient:
    POSITION_RTO = 2.5
    POSITION_DEADLINE = 5.0

    # Sin atributos por instancia ni exportador en el modo normal. La muestra
    # optativa rota tras REGISTRO_ACK y ante envíos POSITION ya admitidos.
    demo_candidate = None
    demo_observer = None
    path_trace = None
    position_meter = None
    rtt_observer = None

    def __init__(self, host: str, port: int, total_iterations: int = 5,
                 timeout: float = 60, *, num_clients: int = 100,
                 neighbors_per_group: int = 25, session_id: str,
                 generator_id: str = "generador-1", token: Optional[str] = None,
                 policy: Optional[RetryPolicy] = None, request_limiter=None,
                 retry_limiter=None, position_window=None, registration_window=None, registration_limiter=None,
                 local_host: str = "0.0.0.0", receive_buffer: int = 64 * 1024,
                 send_buffer: int = 64 * 1024, verbose: bool = False, wire_version=VERSION,
                 jitter_rng: Optional[random.Random] = None, position_expiry=False):
        validate_configuration(num_clients, neighbors_per_group, total_iterations)
        positive(timeout, "timeout")
        if not 1 <= port <= 65535 or min(receive_buffer, send_buffer) < 4096:
            raise ValueError("puerto o buffers UDP inválidos")
        self.host, self.port = host, port
        self.total_iterations, self.timeout = total_iterations, timeout
        self.num_clients, self.num_neighbors = num_clients, neighbors_per_group
        self.session_id = identifier(session_id, "sesion")
        self.generator_id = identifier(generator_id, "generador")
        self.token = identifier(token or uuid.uuid4().hex, "token")
        self.policy = policy or RetryPolicy()
        self.request_limiter = request_limiter or RateLimiter(2000)
        self.retry_limiter = retry_limiter or RateLimiter(100)
        self.registration_limiter = registration_limiter
        self.position_window = position_window or asyncio.Semaphore(64)
        self.registration_window = registration_window or asyncio.Semaphore(64)
        self.local_host = local_host
        self.wire_version = wire_version
        self.owns_transport = True
        self.receive_buffer, self.send_buffer = receive_buffer, send_buffer
        self.verbose = verbose
        self.client_id = self.group_id = 0
        self.instance_id = None
        self.group_members = range(0)
        self.position_recording = None
        self.initial_ack_mask = 0
        self.transport = None
        self.batch_ack = None
        self.first_events = None
        self.protocol_rejections = None
        self.peer = (host, port)
        self.registered_event = asyncio.Event()
        self.registration_confirmed = asyncio.Event()
        self.registration_deadline = None  # None: sin plazo global de REGISTRO
        # Evento compartido por los clientes de un generador: el primer INICIO aceptado
        # prueba que el servidor cerró REGISTRO para todos.
        self.start_gate = None
        # Activa la barrera de confirmación del protocolo al ejecutar el flujo de REGISTRO,
        # con o sin plazo global (antes dependía de que existiera el plazo).
        self.registration_barrier = False
        self.registration_first_send_at = self.registration_confirmed_at = None
        self.registration_attempts = self.registration_confirmation_attempts = 0
        self.registration_ack_duplicates = self.registration_ack_late = 0
        self.start_event = asyncio.Event()
        self.metrics_ack_event = asyncio.Event()
        self.metrics_ack_received = False
        self.group_done_event = asyncio.Event()
        self.closed_event = asyncio.Event()
        self.operation = None
        self.seen_positions = None
        self.pending_start = None
        self.pending_positions = {}
        self.latencies = []
        self.latency_sum_ms = 0.0
        self.mean_latency_ms = 0.0
        self.completed_iterations = 0
        self.position_expiry = position_expiry
        self.expired_positions = [] if position_expiry else None
        self.position_timeouts = self.position_retransmissions = 0

        self.stats = Counters()
        self.error = None
        self.success = False
        self.buffers = {}
        self.local_endpoint = None
        self.registration_sent = False
        self.metrics_sent = False
        self.registered_at = self.simulation_at = self.iterations_finished_at = None
        self.rng = jitter_rng if jitter_rng is not None else random.Random(self.token)

    @property
    def settled_iterations(self):
        return self.completed_iterations + len(self.expired_positions or ())

    def fail(self, reason):
        if self.error is None:
            self.error = reason
            if self.path_trace is not None and self.path_trace.full:
                self.path_trace.error(reason, self.client_id or None)
        for event in (self.registered_event, self.registration_confirmed, self.start_event,
                      self.metrics_ack_event, self.group_done_event):
            event.set()
        if self.operation is not None:
            self.operation.complete.set()

    def _check_failure(self):
        if self.error is not None:
            raise RuntimeError(self.error)

    def _send(self, msg, *, urgent=False, position_deadline=None):
        try:
            data = None
            if self.wire_version == MULTIPLEXED_VERSION:
                msg["version"] = self.wire_version
                body = msg["datos"]
                body["token"] = self.token
                if msg["tipo"] == MSG_POSITION and "pendientes" in body:
                    # Reuse the normal group-wide POSICION if the selective retry
                    # exceeds the IPv4 payload budget. Keep a single wire send.
                    pending = body.pop("pendientes")
                    full = encode_message(msg)
                    extra = len(b',"pendientes":[]') + sum(len(str(peer)) for peer in pending) + len(pending) - 1
                    if len(full) + extra <= ETHERNET_IPV4_UDP_PAYLOAD:
                        body["pendientes"] = pending
                    else:
                        data = full
            if self.path_trace is not None:
                self.path_trace.logical('generate', msg, urgent=urgent)
            if data is None:
                data = encode_message(msg)
            accepted = True
            if self.batch_ack is None:
                if position_deadline is not None and time.perf_counter() >= position_deadline:
                    return False
                self.transport.sendto(data, self.peer)
            elif msg["tipo"] == MSG_ACK and not urgent:
                self.batch_ack(data)
            elif position_deadline is not None:
                if not self.transport.sendto(data, kind=msg["tipo"], deadline=position_deadline):
                    return False
            else:
                accepted = self.transport.sendto(data, kind=msg["tipo"]) is not False
            if self.path_trace is not None and self.path_trace.causal and msg["tipo"] == MSG_METRICS and accepted:
                self.path_trace.send_metrics(msg)
            self.stats.sent(msg["tipo"])
            observer = self.demo_observer
            if observer is not None:
                if msg['tipo'] == MSG_POSITION:
                    observer.emit(self, 'posicion', iteration=msg['datos']['iteracion'],
                        pending=len(msg['datos']['pendientes']) if 'pendientes' in msg['datos']
                                else self.num_neighbors - 1)
                elif msg['tipo'] == MSG_METRICS:
                    observer.emit(self, 'metricas_envio')
                elif msg['tipo'] == MSG_GROUP_DONE_ACK:
                    observer.emit(self, 'grupo_confirmado')
            return True
        except OSError as exc:
            self.stats.socket_errors += 1
            self.fail(f"sendto: {exc}")
            return False

    def _server_control(self, msg):
        body = msg["datos"]
        if (msg["origen"] != 0 or msg["grupo"] != self.group_id
                or body["destino"] != self.client_id or body["token"] != self.token
                or body["instancia"] != self.instance_id):
            raise ProtocolError("control de otro cliente, grupo o instancia", reason="control_identidad")

    def _register_ack(self, msg):
        body = msg["datos"]
        cid, group = body["cliente_id"], body["grupo_id"]
        if (not self.registration_sent or body["token"] != self.token or msg["origen"] != 0
                or not 1 <= cid <= self.num_clients or group != msg["grupo"]
                or group_for(cid, self.num_neighbors) != group
                or (body["num_clientes"], body["num_vecinos"], body["total_iteraciones"]) != (
                    self.num_clients, self.num_neighbors, self.total_iterations)):
            raise ProtocolError("REGISTRO_ACK no corresponde a la solicitud", reason="registro_ack_no_corresponde")
        if self.client_id and (cid != self.client_id or group != self.group_id
                               or body["instancia"] != self.instance_id):
            raise ProtocolError("REGISTRO_ACK cambia una identidad ya asignada", reason="registro_ack_cambia_identidad")
        past_deadline = (self.registration_deadline is not None
                         and asyncio.get_running_loop().time() >= self.registration_deadline)
        if body.get("confirmado"):
            if not self.registration_confirmation_attempts:
                raise ProtocolError("REGISTRO_ACK de confirmación sin solicitud")
            self.registration_ack_late += past_deadline and self.registration_confirmed_at is None
            if self.registration_confirmed_at is None:
                self._confirm_registration()
            else:
                self.registration_ack_duplicates += 1
            return
        if self.registered_at is not None:
            self.registration_ack_duplicates += 1
            return
        if past_deadline:
            self.registration_ack_late += 1
            return
        if not self.client_id:
            self.client_id, self.group_id, self.instance_id = cid, group, body["instancia"]
            first = 1 + (group - 1) * self.num_neighbors
            self.group_members = range(first, first + self.num_neighbors)
            self.initial_ack_mask = ((1 << self.num_neighbors) - 1) ^ (1 << (cid - first))
        if self.demo_candidate is not None:
            self.demo_candidate.consider(self)
        if self.registered_at is None:
            self.registered_at = time.perf_counter()
            if self.demo_observer is not None:
                self.demo_observer.emit(self, 'registro')
            if self.verbose:
                print(f"[CLIENTE {cid}] Registrado en grupo {group}", flush=True)
        self.registered_event.set()
        if self.pending_start is not None:
            pending, self.pending_start = self.pending_start, None
            self._start(pending)
        pending, self.pending_positions = self.pending_positions, {}
        for position in pending.values():
            self._position(position)

    def _confirm_registration(self):
        if self.registration_confirmed_at is None:
            self.registration_confirmed_at = time.perf_counter()
            self.registration_confirmed.set()

    def _start(self, msg):
        body = msg["datos"]
        if not self.client_id:
            if (msg["origen"] != 0 or body["token"] != self.token
                    or not 1 <= body["destino"] <= self.num_clients
                    or group_for(body["destino"], self.num_neighbors) != msg["grupo"]):
                raise ProtocolError("INICIO anticipado inválido", reason="inicio_anticipado_invalido")
            self.pending_start = msg
            return  # No registrar ni confirmar hasta recibir REGISTRO_ACK.
        self._server_control(msg)
        if self.registration_barrier and not self.registration_confirmation_attempts:
            raise ProtocolError("INICIO anterior a la confirmación de registro", reason="inicio_sin_confirmar_registro")
        self._confirm_registration()  # INICIO también acredita la recepción global de las confirmaciones.
        self._send(message(MSG_START_ACK, self.session_id, self.client_id, self.group_id,
                           instancia=self.instance_id))
        if not self.start_event.is_set():
            self.simulation_at = time.perf_counter()
            if self.demo_observer is not None:
                self.demo_observer.emit(self, 'inicio')
            if self.verbose:
                print(f"[CLIENTE {self.client_id}] INICIO recibido", flush=True)
        self.start_event.set()
        if self.start_gate is not None:
            self.start_gate.set()

    def _position(self, msg):
        origin, body = msg["origen"], msg["datos"]
        iteration = body["iteracion"]
        if not (1 <= origin <= self.num_clients and 1 <= iteration <= self.total_iterations
                and group_for(origin, self.num_neighbors) == msg["grupo"]):
            raise ProtocolError("POSICION con identidad o iteración inválida", reason="posicion_origen_o_iteracion")
        if not self.client_id:
            key = (origin, iteration)
            if len(self.pending_positions) < (self.num_neighbors - 1) * self.total_iterations:
                self.pending_positions[key] = msg
            return
        if self.wire_version == MULTIPLEXED_VERSION and body["destino"] != self.client_id:
            raise ProtocolError("POSICION dirigida a otro cliente lógico", reason="posicion_otro_destino")
        if origin not in self.group_members or origin == self.client_id or msg["grupo"] != self.group_id:
            raise ProtocolError("POSICION de otro grupo o del propio cliente", reason="posicion_grupo_u_origen")
        if "pendientes" in body and self.client_id not in body["pendientes"]:
            raise ProtocolError("POSICION selectiva no dirigida a este cliente", reason="posicion_selectiva_otro_destino")
        if self.seen_positions is None:
            self.seen_positions = PositionHistory(self.num_neighbors)
        repeated = self.seen_positions.record(
            iteration, origin - self.group_members.start, body["coords"])
        if repeated:
            self.stats.position_duplicates += 1
        else:
            self.stats.positions_unique += 1
        if self.path_trace is not None and self.path_trace.detailed:
            self.path_trace.logical('receive', msg, destination=self.client_id)
        # Siempre ACKear duplicados, independientemente de la iteración propia.
        ack = message(MSG_ACK, self.session_id, self.client_id, self.group_id,
                      destino=origin, iteracion=iteration)
        if repeated and self.batch_ack is not None:
            self._send(ack, urgent=True)
        else:
            self._send(ack)
        if self.verbose:
            print(f"[CLIENTE {self.client_id}] POSICION de {origin}, iteración {iteration}: ACK", flush=True)

    def _ack(self, msg):
        body, source = msg["datos"], msg["origen"]
        iteration = body["iteracion"]
        if (not self.client_id or source not in self.group_members or source == self.client_id
                or msg["grupo"] != self.group_id or body["destino"] != self.client_id
                or not 1 <= iteration <= self.total_iterations):
            raise ProtocolError("ACK con origen/destino/grupo/iteración inválidos", reason="ack_identidad_o_iteracion")
        if iteration <= self.settled_iterations:
            self.stats.late_acks += 1
            if self.path_trace is not None and self.path_trace.detailed:
                self.path_trace.logical('late', msg)
            if not self.position_expiry:
                self.stats.ack_duplicates += 1
            return
        operation = self.operation
        if operation is None or iteration != operation.iteration or operation.sent_at is None:
            if operation is None:
                reason = "ack_sin_operacion_activa"
            elif iteration != operation.iteration:
                reason = "ack_otra_iteracion_activa"
            else:
                reason = "ack_antes_del_envio"
            raise ProtocolError("ACK sin operación enviada", reason=reason)
        now = time.perf_counter() if self.position_expiry else None
        if self.position_expiry and now >= operation.sent_at + self.POSITION_DEADLINE:
            self.stats.late_acks += 1
            if self.path_trace is not None and self.path_trace.detailed:
                self.path_trace.logical('late', msg)
            return
        peer_bit = 1 << (source - self.group_members.start)
        if not operation.pending_acks & peer_bit:
            if self.path_trace is not None and self.path_trace.detailed:
                self.path_trace.logical('duplicate', msg)
            self.stats.ack_duplicates += 1
            return
        if self.path_trace is not None:
            if self.path_trace.causal:
                stamp = time.perf_counter_ns() if now is None else round(now * 1e9)
                self.path_trace.logical('accept', msg, at_ns=stamp)
            else:
                self.path_trace.logical('accept', msg)
        operation.pending_acks ^= peer_bit
        self.stats.ack_unique += 1
        if not operation.pending_acks:
            operation.last_ack_at = now if now is not None else time.perf_counter()
            operation.complete.set()
        if self.demo_observer is not None:
            expected = self.num_neighbors - 1
            self.demo_observer.emit(self, 'ack', iteration=iteration,
                unique=expected - bin(operation.pending_acks).count("1"), expected=expected)

    def handle_datagram(self, data, addr=None, *, decoded=False):
        self.stats.datagrams_received += 1
        msg = None
        try:
            if addr is not None and addr != self.peer:
                raise ProtocolError("datagrama de un endpoint diferente del servidor", reason="endpoint_servidor")
            msg = data if decoded else decode_message(data)
            self.stats.received(msg["tipo"])
            if (msg["sesion"], msg["version"]) != (self.session_id, self.wire_version):
                raise ProtocolError("sesión o versión ajena", reason="sesion_version")
            kind = msg["tipo"]
            if (self.wire_version == MULTIPLEXED_VERSION and kind in (MSG_POSITION, MSG_ACK)
                    and msg["datos"].get("token_destino") != self.token):
                raise ProtocolError("destino de datos distinto del cliente lógico", reason="datos_otro_token")
            if self.path_trace is not None and self.path_trace.full:
                self.path_trace.control("receive", msg, client=self.client_id or None)
            if kind == MSG_REGISTER_ACK:
                self._register_ack(msg)
            elif kind == MSG_START:
                self._start(msg)
            elif kind == MSG_POSITION:
                self._position(msg)
            elif kind == MSG_ACK:
                self._ack(msg)
            elif kind in (MSG_METRICS_ACK, MSG_GROUP_DONE):
                self._server_control(msg)
                if not self.metrics_sent or self.settled_iterations != self.total_iterations:
                    raise ProtocolError("finalización anterior a completar y enviar métricas", reason="fin_prematuro")
                if kind == MSG_METRICS_ACK:
                    if not self.metrics_ack_received and self.demo_observer is not None:
                        self.demo_observer.emit(self, 'metricas_confirmadas')
                    self.metrics_ack_received = True
                    self.metrics_ack_event.set()
                if kind == MSG_GROUP_DONE:
                    if not self.group_done_event.is_set() and self.demo_observer is not None:
                        self.demo_observer.emit(self, 'grupo_fin_recibido')
                    self.group_done_event.set()
                # Si GRUPO_FIN adelanta a METRICAS_ACK, retener la confirmación
                # de cierre: S debe seguir disponible para recuperar ese ACK.
                if self.metrics_ack_received and self.group_done_event.is_set():
                    self._send(message(MSG_GROUP_DONE_ACK, self.session_id,
                                       self.client_id, self.group_id, instancia=self.instance_id))
            elif kind == MSG_ERROR:
                if msg["origen"] != 0 or msg["datos"]["token"] != self.token:
                    raise ProtocolError("ERROR no dirigido al cliente", reason="error_otro_destino")
                self.fail(msg["datos"]["mensaje"])
            else:
                raise ProtocolError("tipo no admitido hacia el cliente", reason="tipo_no_admitido")
        except ProtocolError as exc:
            self.stats.protocol_errors += 1
            if self.protocol_rejections is not None:
                self.protocol_rejections.record('cliente', msg, exc.reason, self)
            if self.verbose:
                print(f"[CLIENTE {self.client_id}] Datagrama rechazado: {exc}", flush=True)

    async def _retry_permit(self, limiter, event, deadline, phase, *, expiry_ok=False):
        """Un ACK tardío cancela también la espera de tokens, no solo el send."""
        permit = asyncio.create_task(limiter.acquire())
        response = asyncio.create_task(event.wait())
        try:
            remaining = None if deadline is None else max(0, deadline - asyncio.get_running_loop().time())
            done, _ = await asyncio.wait((permit, response), timeout=remaining,
                                         return_when=asyncio.FIRST_COMPLETED)
            if not done:
                if expiry_ok:
                    return False
                self.stats.timeouts += 1
                raise RetryExhausted(f"{phase}: timeout en admisión de retry")
            self._check_failure()
            if event.is_set():
                return False
            await permit
            return True
        finally:
            for task in (permit, response):
                if not task.done():
                    task.cancel()
            await asyncio.gather(permit, response, return_exceptions=True)

    def _first_arq_event(self, name, phase, attempt, rto=None):
        events = self.first_events
        if events is not None:
            channel = 'position' if phase.startswith('posición ') else phase
            key = channel + '_' + name
            if key not in events:
                row = dict(at=time.perf_counter(), client=self.client_id, phase=phase, attempt=attempt)
                operation = self.operation if channel == 'position' else None
                if operation is not None:
                    row.update(iteration=operation.iteration, first_sent=operation.sent_at,
                        pending=[peer for offset, peer in enumerate(self.group_members)
                                 if operation.pending_acks & (1 << offset)], rto=rto)
                events[key] = row

    async def _exchange(self, make_message, event, phase, first_send=None):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.timeout
        for attempt in range(1, self.policy.max_attempts + 1):
            self._check_failure()
            if event.is_set():
                return
            limiters = ([self.retry_limiter] if attempt > 1 else [])
            limiters.append(self.request_limiter)
            for limiter in limiters:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    self.stats.timeouts += 1
                    raise RetryExhausted(f"{phase}: timeout de fase en admisión")
                if attempt > 1:
                    if not await self._retry_permit(limiter, event, deadline, phase):
                        return
                else:
                    try:
                        await asyncio.wait_for(limiter.acquire(), remaining)
                    except asyncio.TimeoutError as exc:
                        self.stats.timeouts += 1
                        raise RetryExhausted(f"{phase}: timeout de fase en admisión") from exc
            self._check_failure()
            if event.is_set():
                return  # Un ACK tardío puede cancelar una retransmisión esperando tokens.
            if attempt == 1 and first_send is not None:
                first_send()
            if attempt > 1:
                self.stats.retransmissions += 1
                if self.first_events is not None:
                    self._first_arq_event('retry', phase, attempt)
                if self.demo_observer is not None:
                    self.demo_observer.emit(self, 'reintento', phase=phase, attempt=attempt)
            self._send(make_message())
            self._check_failure()
            remaining = deadline - loop.time()
            if remaining <= 0:
                self.stats.timeouts += 1
                raise RetryExhausted(f"{phase}: timeout de fase")
            rto = min(self.policy.delay(attempt, self.rng), remaining)
            try:
                await asyncio.wait_for(event.wait(), rto)
                self._check_failure()
                return
            except asyncio.TimeoutError:
                self.stats.timeouts += 1
                if self.first_events is not None:
                    self._first_arq_event('timeout', phase, attempt, rto)
                if self.demo_observer is not None:
                    self.demo_observer.emit(self, 'timeout', phase=phase, attempt=attempt)
        raise RetryExhausted(f"{phase}: agotados {self.policy.max_attempts} envíos")

    async def _register_phase(self, event, *, confirm=False):
        loop = asyncio.get_running_loop()
        body = dict(token=self.token, generador=self.generator_id, num_clientes=self.num_clients,
                    num_vecinos=self.num_neighbors, total_iteraciones=self.total_iterations)
        if confirm:
            body['confirmacion'] = dict(cliente_id=self.client_id, instancia=self.instance_id)
        msg = message(MSG_REGISTER, self.session_id, **body)
        phase = 'registro_confirmacion' if confirm else 'registro'
        delay = self.policy.timeout
        limiters = tuple(limiter for limiter in (self.registration_limiter, self.request_limiter)
                         if limiter is not None)
        attempt = 0
        while not event.is_set():
            self._check_failure()
            if attempt:
                for limiter in (self.retry_limiter, *limiters):
                    if not await self._retry_permit(limiter, event, self.registration_deadline,
                                                    phase, expiry_ok=True):
                        return
            else:
                for limiter in limiters:
                    await limiter.acquire()
            self._check_failure()
            if event.is_set() or (self.registration_deadline is not None
                                   and loop.time() >= self.registration_deadline):
                return
            attempt += 1
            self.registration_sent = True
            if self.registration_first_send_at is None:
                self.registration_first_send_at = time.perf_counter()
            if confirm:
                self.registration_confirmation_attempts += 1
            else:
                self.registration_attempts += 1
            if attempt > 1:
                self.stats.retransmissions += 1
                self._first_arq_event('retry', phase, attempt)
                if self.demo_observer is not None:
                    self.demo_observer.emit(self, 'reintento', phase=phase, attempt=attempt)
            self._send(msg)
            self._check_failure()
            rto = delay * self.rng.uniform(1 - self.policy.jitter, 1)
            delay = min(self.policy.max_timeout, 2 * delay)
            try:
                await asyncio.wait_for(event.wait(), rto)
            except asyncio.TimeoutError:
                self.stats.timeouts += 1
                self._first_arq_event('timeout', phase, attempt, rto)
                if self.demo_observer is not None:
                    self.demo_observer.emit(self, 'timeout', phase=phase, attempt=attempt)

    async def _register_with_window(self):
        async with self.registration_window:
            await self._register_phase(self.registered_event)
            self._check_failure()
            if self.registered_at is not None:
                await self._register_phase(self.registration_confirmed, confirm=True)

    async def _register_client(self):
        loop = asyncio.get_running_loop()
        self.registration_barrier = True
        if self.registration_deadline is None:
            # Sin plazo global: cada intento conserva su RTO con backoff y las tasas
            # compartidas del generador; solo un error real o la cancelación detienen REGISTRO.
            await self._register_with_window()
        else:
            try:
                await asyncio.wait_for(self._register_with_window(),
                                       max(0, self.registration_deadline - loop.time()))
            except asyncio.TimeoutError:
                pass  # El plazo incluye cola, pacing y espera de respuesta.
        self._check_failure()
        if self.registered_at is None:
            reason = 'sin REGISTRO_ACK válido' if self.registration_sent else 'sin permiso para el primer REGISTRO'
            raise RetryExhausted(f'plazo global de registro agotado: {reason}')
        if not self.registration_confirmation_attempts:
            raise RetryExhausted('plazo global de registro agotado: confirmación sin enviar')
        # Si se perdió el último recibo, INICIO acredita que S sí recibió la confirmación.

    async def _position_until(self, operation, deadline):
        while not operation.complete.is_set():
            delay = deadline - time.perf_counter()
            if delay <= 0:
                break
            try:
                await asyncio.wait_for(operation.complete.wait(), delay)
            except asyncio.TimeoutError:
                continue
        self._check_failure()

    async def _exchange_expiring_position(self, operation, make_message):
        """Reloj absoluto del primer envío. Solo POSICION usa esta política."""
        await asyncio.wait_for(self.request_limiter.acquire(), self.timeout)
        self._check_failure()
        initial = make_message()
        operation.sent_at = time.perf_counter()
        if self.position_meter is not None:
            self.position_meter.start(operation.sent_at)
        accepted = self._send(initial)
        if accepted and self.position_recording is not None:
            self.position_recording.mark(operation.record_offset, "sent_ns", round(operation.sent_at * 1e9))
        self._check_failure()
        if not operation.pending_acks:
            return True
        retry_at = operation.sent_at + self.POSITION_RTO
        deadline = operation.sent_at + self.POSITION_DEADLINE
        phase = f"posición {operation.iteration}"
        await self._position_until(operation, retry_at)
        if operation.last_ack_at is not None and operation.last_ack_at < retry_at:
            return True
        self.position_timeouts += 1
        self.stats.timeouts += 1
        self._first_arq_event('timeout', phase, 1, self.POSITION_RTO)
        if self.position_recording is not None:
            self.position_recording.mark(operation.record_offset, "timeout_ns", time.perf_counter_ns())
        if operation.pending_acks and time.perf_counter() < deadline:
            loop = asyncio.get_running_loop()
            permit_deadline = loop.time() + (deadline - time.perf_counter())
            for limiter in (self.retry_limiter, self.request_limiter):
                if time.perf_counter() >= deadline or not await self._retry_permit(
                        limiter, operation.complete, permit_deadline, phase, expiry_ok=True):
                    break
            else:
                self._check_failure()
                if operation.pending_acks and time.perf_counter() < deadline:
                    retry = make_message()
                    sent = self._send(retry, position_deadline=deadline)
                    self._check_failure()
                    if sent:
                        self.position_retransmissions += 1
                        self.stats.retransmissions += 1
                        self._first_arq_event('retry', phase, 2)
                        if self.position_recording is not None:
                            self.position_recording.mark(operation.record_offset, "retry_ns", time.perf_counter_ns())
        await self._position_until(operation, deadline)
        return not operation.pending_acks

    async def _wait(self, event, phase):
        try:
            await asyncio.wait_for(event.wait(), self.timeout)
            self._check_failure()
        except asyncio.TimeoutError as exc:
            self.stats.timeouts += 1
            raise RetryExhausted(f"{phase}: timeout de fase") from exc

    async def _wait_start(self):
        """Esperar INICIO forma parte de REGISTRO mientras otros clientes sigan registrándose.

        Con un generador, el plazo de fase empieza cuando el servidor ha cerrado REGISTRO
        (primer INICIO observado por cualquier cliente local); antes no hay límite temporal.
        """
        gate = self.start_gate
        if gate is not None and not self.start_event.is_set() and not gate.is_set():
            own, shared = (asyncio.create_task(self.start_event.wait()),
                           asyncio.create_task(gate.wait()))
            try:
                await asyncio.wait((own, shared), return_when=asyncio.FIRST_COMPLETED)
            finally:
                for task in (own, shared):
                    task.cancel()
                await asyncio.gather(own, shared, return_exceptions=True)
            self._check_failure()
        await self._wait(self.start_event, "inicio")

    async def before_position(self, iteration):
        """Hook sin espera en producción; permite probar clientes deliberadamente lentos."""

    async def run(self, keep_open=False, *, reserved_sockets=None, shared_transport=None):
        try:
            loop = asyncio.get_running_loop()
            if shared_transport is not None:
                self.owns_transport = False
                transport = shared_transport
            elif reserved_sockets is None:
                transport, _ = await loop.create_datagram_endpoint(lambda: UDPClientProtocol(self),
                    local_addr=(self.local_host, 0), remote_addr=(self.host, self.port))
            else:
                transport, _ = await adopt_udp_socket(loop, lambda: UDPClientProtocol(self),
                                                       reserved_sockets.popleft())
            self.transport = transport
            self.batch_ack = getattr(transport,'send_batchable',None)
            self.peer = transport.get_extra_info("peername")
            self.local_endpoint = transport.get_extra_info('sockname')
            if self.owns_transport:
                self.buffers = configure_socket(transport, self.receive_buffer, self.send_buffer)
            await self._register_client()
            await self._wait_start()
            path = self.path_trace if self.path_trace is not None and self.path_trace.causal else None
            for iteration in range(1, self.total_iterations + 1):
                await self.before_position(iteration)
                async with self.position_window:
                    operation = self.operation = Operation(iteration, self.initial_ack_mask)
                    coords = [10.0 * iteration, 20.0 * iteration, 0.0]
                    recording = self.position_recording
                    if recording is not None:
                        operation.record_offset = recording.generate(self.client_id, self.group_id, iteration, coords)
                    def initial_send():
                        operation.sent_at = time.perf_counter()
                    def position():
                        if self.demo_candidate is not None:
                            self.demo_candidate.consider(self)
                        body = {"iteracion": iteration, "coords": coords}
                        pending = operation.pending_acks
                        if pending and pending != self.initial_ack_mask:
                            body["pendientes"] = [peer for offset, peer in enumerate(self.group_members)
                                                   if pending & (1 << offset)]
                        return message(MSG_POSITION, self.session_id, self.client_id, self.group_id, **body)
                    # V=1: no vecinos; se completa después del envío inicial, nunca antes.
                    if self.position_expiry:
                        completed = None
                        try:
                            completed = await self._exchange_expiring_position(operation, position)
                        finally:
                            if self.position_meter is not None and operation.sent_at is not None:
                                self.position_meter.settle(completed)
                        if not completed:
                            self.expired_positions.append((iteration, operation.pending_acks))
                            if recording is not None or path is not None:
                                stamp = time.perf_counter_ns()
                                if recording is not None:
                                    recording.finish(operation.record_offset, True, stamp, mask=operation.pending_acks)
                                if path is not None and operation.sent_at is not None:
                                    path.settle(self.client_id, self.group_id, iteration, stamp, operation.sent_at,
                                                operation.pending_acks, expired=True)
                            self.operation = None
                            del initial_send, position, operation
                            continue
                    elif not self.initial_ack_mask:
                        await asyncio.wait_for(self.request_limiter.acquire(), self.timeout)
                        initial_send()
                        self._send(position())
                        self._check_failure()
                    else:
                        await self._exchange(position, operation.complete, f"posición {iteration}", initial_send)
                    end = operation.last_ack_at if self.initial_ack_mask else time.perf_counter()
                    self.latencies.append((end - operation.sent_at) * 1000)
                    if recording is not None:
                        recording.finish(operation.record_offset, False, round(end * 1e9), rtt=self.latencies[-1])
                    if path is not None:
                        path.settle(self.client_id, self.group_id, iteration, round(end * 1e9),
                                    operation.sent_at, 0, expired=False)
                    self.completed_iterations += 1
                    self.operation = None
                    del initial_send, position, operation
                    if self.rtt_observer is not None:
                        self.rtt_observer(self.latencies[-1])
                    self.latency_sum_ms += self.latencies[-1]
                    self.mean_latency_ms = self.latency_sum_ms / self.completed_iterations
                    if self.demo_observer is not None:
                        self.demo_observer.emit(self, 'iteracion_fin', iteration=iteration,
                            rtt_ms=self.latencies[-1])
                    if self.verbose:
                        print(f"[CLIENTE {self.client_id}] Iteración {iteration}/{self.total_iterations}: "
                              f"RTT {self.latencies[-1]:.3f} ms", flush=True)
            self.iterations_finished_at = time.perf_counter()
            if self.demo_observer is not None:
                self.demo_observer.emit(self, 'simulacion_fin')
            mean_latency = math.fsum(self.latencies) / len(self.latencies) if self.latencies else 0.0
            self.mean_latency_ms = mean_latency
            metrics = message(MSG_METRICS, self.session_id, self.client_id, self.group_id,
                latencia_media_ms=mean_latency, total_iteraciones=self.completed_iterations,
                acks_unicos=self.stats.ack_unique)
            if self.position_expiry:
                metrics["datos"]["iteraciones_expiradas"] = len(self.expired_positions)
            def metrics_send():
                self.metrics_sent = True
            await self._exchange(lambda: metrics, self.metrics_ack_event, "métricas", metrics_send)
            if self.position_expiry:
                # El plazo global del generador acota el cierre incluso si otros
                # miembros del grupo quedan pendientes de la ventana de posiciones.
                await self.group_done_event.wait()
                self._check_failure()
            else:
                await self._wait(self.group_done_event, "fin de grupo")
            self.success = True
            return True
        except asyncio.CancelledError:
            self.fail("cliente cancelado")
            self.stats.failures += 1
            raise
        except (OSError, RuntimeError, ValueError, asyncio.TimeoutError) as exc:
            self.fail(str(exc))
            self.stats.failures += 1
            return False
        finally:
            if self.position_recording is not None and self.operation is not None:
                self.position_recording.abandon(self.operation.record_offset)
            self.operation = None
            # El generador conserva todos los endpoints hasta el certificado S.
            if not keep_open:
                await self.close()

    async def close(self):
        if self.transport is not None and self.owns_transport:
            self.transport.close()
            await self.closed_event.wait()
