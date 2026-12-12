"""Lotes UDP v2 opcionales, con propiedad exclusiva del event loop."""
from __future__ import annotations

from collections import Counter, OrderedDict
from dataclasses import dataclass, field
import time

from core.protocol import (MSG_ACK, MSG_POSITION, MULTIPLEXED_VERSION, ProtocolError,
                           decode_json, identifier, validate_message)

DATA_TYPES = frozenset((MSG_POSITION, MSG_ACK))
MAX_PENDING_ENDPOINTS = 256


@dataclass(frozen=True)
class BatchOptions:
    max_messages: int = 8
    max_bytes: int = 1200
    delay_us: int = 500

    def __post_init__(self):
        for name, value, low, high in (
                ('max_messages', self.max_messages, 2, 64),
                ('max_bytes', self.max_bytes, 256, 1400),
                ('delay_us', self.delay_us, 1, 5000)):
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f'batching {name}: se requiere entero entre {low} y {high}')

    @classmethod
    def parse(cls, doc):
        if not isinstance(doc, dict) or set(doc) - {'max_messages', 'max_bytes', 'delay_us'}:
            raise ValueError('opciones de batching inválidas')
        return cls(**doc)


def add_batch_arguments(parser):
    for name in ('max_messages', 'max_bytes', 'delay_us'):
        parser.add_argument('--batch-' + name.replace('_','-'), type=int)


def batch_arguments(args):
    values = {}
    for name in ('max_messages', 'max_bytes', 'delay_us'):
        value = getattr(args, 'batch_' + name, None)
        if value is not None:
            values[name] = value
    return values or None


def decode_datagram(data, session, options):
    """Un lote malformado se rechaza antes de entregar cualquiera de sus mensajes."""
    root = decode_json(data)
    if not isinstance(root, dict) or 'lote' not in root:
        return (validate_message(root),)
    if len(data) > options.max_bytes or set(root) != {'version', 'sesion', 'lote'}:
        raise ProtocolError('envoltura UDP de lote inválida', reason='lote_envoltura')
    if (type(root['version']) is not int or root['version'] != MULTIPLEXED_VERSION
            or root['sesion'] != session):
        raise ProtocolError('lote de otra sesión o versión', reason='lote_sesion_version')
    rows = root['lote']
    if not isinstance(rows, list) or not 2 <= len(rows) <= options.max_messages:
        raise ProtocolError('cantidad de mensajes del lote inválida', reason='lote_cantidad')
    for row in rows:
        validate_message(row)
        if (row['sesion'], row['version']) != (session, MULTIPLEXED_VERSION) or row['tipo'] not in DATA_TYPES:
            raise ProtocolError('mensaje del lote de otro tipo, sesión o versión', reason='lote_miembro')
    return rows


@dataclass
class DatagramStats:
    physical_tx: int = 0
    physical_rx: int = 0
    physical_tx_bytes: int = 0
    physical_rx_bytes: int = 0
    batches_tx: int = 0
    batches_rx: int = 0
    batched_messages_tx: int = 0
    batched_messages_rx: int = 0
    batch_rx_decode_ns: int = 0
    oversize_single_tx: int = 0
    pending_endpoints_peak: int = 0
    timer_calls: int = 0
    timer_cpu_ns: int = 0

    def receive(self, data, session, options):
        self.physical_rx += 1
        self.physical_rx_bytes += len(data)
        start = time.thread_time_ns()
        messages = decode_datagram(data, session, options)
        if len(messages) > 1:
            self.batches_rx += 1
            self.batched_messages_rx += len(messages)
            self.batch_rx_decode_ns += time.thread_time_ns() - start
        return messages


@dataclass
class AckSendFlow:
    offered: int = 0
    last_offer: float | None = None
    gaps_within_delay: int = 0
    ack_logical: int = 0
    ack_single: int = 0
    ack_datagrams: int = 0
    single_reasons: Counter = field(default_factory=Counter)


class AckSendObservation:
    """Observa emisiones y oportunidades de agrupar sin examinar JSON en TX."""

    def __init__(self, *, per_socket=False, first_events=None):
        self.by_reason = {}
        self.per_socket = per_socket
        self.first_events = first_events
        self.flows = {}

    def _flow(self, endpoint):
        row = self.flows.get(endpoint)
        if row is None:
            row = self.flows[endpoint] = AckSendFlow()
        return row

    def offered(self, endpoint, now, delay):
        if self.per_socket:
            flow = self._flow(endpoint)
            flow.offered += 1
            if flow.last_offer is not None and now - flow.last_offer <= delay:
                flow.gaps_within_delay += 1
            flow.last_offer = now

    def sent(self, endpoint, acks, count, reason):
        if reason not in self.by_reason:
            self.by_reason[reason] = Counter()
        single = count == 1
        row = self.by_reason[reason]
        row['ack_logical'] += acks
        row['datagrams'] += 1
        row['ack_single'] += single
        row['messages'] += count
        if self.first_events is not None:
            key = 'urgent_ack_sent' if reason == 'urgent_ack' else 'normal_ack_sent'
            if key not in self.first_events:
                self.first_events[key] = time.perf_counter()
        if self.per_socket:
            flow = self._flow(endpoint)
            flow.ack_logical += acks
            flow.ack_single += single
            flow.ack_datagrams += 1
            if single:
                flow.single_reasons[reason] += 1

    def report(self):
        rows = [dict(endpoint=endpoint.local_endpoint, offered=flow.offered,
                     gaps_within_delay=flow.gaps_within_delay, ack_logical=flow.ack_logical,
                     ack_single=flow.ack_single, ack_datagrams=flow.ack_datagrams,
                     single_reasons=dict(flow.single_reasons))
                for endpoint, flow in self.flows.items()]
        return dict(by_reason={key: dict(value) for key, value in self.by_reason.items()},
                    flows=sorted(rows, key=lambda row: row['endpoint']))


@dataclass
class AckReceiveFlow:
    data_datagrams: int = 0
    ack_logical: int = 0
    ack_datagrams: int = 0
    ack_single: int = 0
    position_logical: int = 0


class AckReceiveObservation:
    """Cuenta ACK al recibir el datagrama, antes de asignar cómputo al worker."""

    def __init__(self):
        self.flows = {}

    def received(self, endpoint, messages):
        flow = self.flows.get(endpoint)
        if flow is None:
            flow = self.flows[endpoint] = AckReceiveFlow()
        acks = sum(message['tipo'] == MSG_ACK for message in messages)
        flow.data_datagrams += 1
        flow.ack_logical += acks
        flow.ack_datagrams += acks > 0
        flow.ack_single += acks == 1 and len(messages) == 1
        flow.position_logical += len(messages) - acks

    def report(self):
        return [dict(endpoint=endpoint, **vars(flow)) for endpoint, flow in sorted(self.flows.items())]


@dataclass
class PendingBatch:
    due: float
    size: int
    messages: list = field(default_factory=list)
    acks: int = 0


class BatchSender:
    """Agrupa por destino (o socket conectado) con un solo temporizador por loop."""

    def __init__(self, loop, session, options, wire_send, stats, *, ack_observation=None):
        self.loop = loop
        self.options = options
        self.wire_send = wire_send
        self.stats = stats
        self.ack_observation = ack_observation
        session = identifier(session, 'sesión')
        self.prefix = b'{"version":2,"sesion":"' + session.encode('ascii') + b'","lote":['
        self.overhead = len(self.prefix)+2
        self.delay = options.delay_us / 1_000_000
        self.pending = OrderedDict()
        self.timer = None

    def _emit(self, endpoint, data, count=1, acks=0, reason=None):
        if self.wire_send(endpoint, data):
            self.stats.physical_tx += 1
            self.stats.physical_tx_bytes += len(data)
            if count > 1:
                self.stats.batches_tx += 1
                self.stats.batched_messages_tx += count
            if acks and self.ack_observation is not None:
                self.ack_observation.sent(endpoint, acks, count, reason)
            return True
        return False

    def _emit_pending(self, endpoint, reason):
        batch = self.pending.pop(endpoint, None)
        if batch is None:
            return
        count = len(batch.messages)
        if count == 1:
            data = batch.messages[0]
        else:
            data = self.prefix + b','.join(batch.messages) + b']}'
        self._emit(endpoint, data, count, batch.acks, reason)

    def direct(self, endpoint, data, *, kind=None, deadline=None):
        observation = self.ack_observation
        urgent_ack = kind == MSG_ACK
        if urgent_ack:
            if observation is not None:
                observation.offered(endpoint, self.loop.time(), self.delay)
            reason = 'urgent_ack'
        else:
            reason = 'direct_position' if kind == MSG_POSITION else 'direct_control'
        self._emit_pending(endpoint, 'before_' + reason if observation else None)
        if deadline is not None and time.perf_counter() >= deadline:
            return False
        return self._emit(endpoint, data, acks=urgent_ack, reason=reason)

    def offer(self, endpoint, data, *, kind=None):
        size = len(data)
        now = self.loop.time()
        is_ack = self.ack_observation is not None and kind == MSG_ACK
        if is_ack:
            self.ack_observation.offered(endpoint, now, self.delay)
        if size + self.overhead > self.options.max_bytes:
            self.stats.oversize_single_tx += 1
            self._emit_pending(endpoint, 'before_oversize')
            self._emit(endpoint, data, acks=int(is_ack), reason='oversize')
            return
        batch = self.pending.get(endpoint)
        if batch is not None:
            reason = None
            if batch.due <= now:
                reason = 'expired_on_offer'
            elif batch.size + size + 1 > self.options.max_bytes:
                reason = 'byte_limit'
            if reason is not None:
                self._emit_pending(endpoint, reason)
                batch = None
        if batch is None:
            if len(self.pending) >= MAX_PENDING_ENDPOINTS:
                self._emit_pending(next(iter(self.pending)), 'endpoint_limit')
            batch = self.pending[endpoint] = PendingBatch(now + self.delay, self.overhead)
            self.stats.pending_endpoints_peak = max(self.stats.pending_endpoints_peak, len(self.pending))
        batch.size += size + bool(batch.messages)
        batch.messages.append(data)
        if is_ack:
            batch.acks += 1
        if len(batch.messages) == self.options.max_messages:
            self._emit_pending(endpoint, 'message_limit')
        self._arm()

    def _arm(self):
        if self.timer is None and self.pending:
            self.timer = self.loop.call_at(next(iter(self.pending.values())).due, self._flush_due)

    def _flush_due(self):
        began = time.thread_time_ns()
        self.timer = None
        now = self.loop.time()
        while self.pending and next(iter(self.pending.values())).due <= now:
            self._emit_pending(next(iter(self.pending)), 'timer')
        self._arm()
        self.stats.timer_calls += 1
        self.stats.timer_cpu_ns += time.thread_time_ns() - began

    def close(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        while self.pending:
            self._emit_pending(next(iter(self.pending)), 'close')
