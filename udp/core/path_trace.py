"""Trazas optativas de operaciones DATA y recepción de métricas, con una ventana y un límite por event loop."""
from hashlib import blake2s
from pathlib import Path
from uuid import uuid4
import time

from core.position_recording import clock_domain, clock_reference
from core.protocol import (MSG_ACK, MSG_ERROR, MSG_GROUP_DONE, MSG_GROUP_DONE_ACK, MSG_METRICS,
                           MSG_METRICS_ACK, MSG_POSITION, MSG_REGISTER, MSG_REGISTER_ACK, MSG_START, MSG_START_ACK)
from core.runtime import write_json


def fingerprint(data):
    return blake2s(data, digest_size=10).hexdigest()


class PathTrace:
    detailed = False
    causal = False
    full = False
    sample_only = False
    WINDOW = 1.35
    MAX_WIRE = 24_000
    MAX_LOGICAL = 48_000

    def __init__(self):
        self.start = None
        self.wire_rows = []
        self.messages = []
        self.wire_cap = self.logical_cap = 0
        self.clock = None

    def activate(self, now=None):
        if self.start is None:
            self.start = time.perf_counter() if now is None else now
            lo = time.perf_counter_ns()
            epoch = time.time_ns()
            hi = time.perf_counter_ns()
            self.clock = dict(epoch_ns=epoch, monotonic_ns=(lo+hi)//2, bracket_ns=hi-lo)

    def wire(self, direction, data, endpoint):
        if self.start is None:
            return
        now = time.perf_counter()
        if now > self.start + self.WINDOW:
            return
        if len(self.wire_rows) >= self.MAX_WIRE:
            self.wire_cap += 1
            return
        self.wire_rows.append((direction, now, fingerprint(data), len(data), endpoint[1]))

    def logical(self, phase, msg, *, destination=None, urgent=False):
        kind = msg['tipo']
        if kind not in (MSG_POSITION, MSG_ACK):
            return
        if self.start is None:
            if phase != 'generate' or kind != MSG_POSITION:
                return
            self.activate()
        now = time.perf_counter()
        if now > self.start + self.WINDOW:
            return
        if len(self.messages) >= self.MAX_LOGICAL:
            self.logical_cap += 1
            return
        body = msg['datos']
        self.messages.append((phase, now, kind, msg['origen'],
            body.get('destino') if destination is None else destination,
            body['iteracion'], urgent or 'pendientes' in body))

    def save(self, path, session, owner):
        write_json(Path(path), dict(session=session, owner=owner, start=self.start, clock=self.clock,
            clock_domain=clock_domain(), window=self.WINDOW, wire_cap=self.wire_cap, logical_cap=self.logical_cap,
            wire=self.wire_rows, messages=self.messages))


class SelectedPathTrace(PathTrace):
    """Observaciones de aplicación filtradas por la operación original."""

    detailed = True
    MAX_METRICS = 512

    def __init__(self, groups, clients, limit, seconds):
        super().__init__()
        self.groups = frozenset(groups)
        self.clients = frozenset(clients)
        self.limit = limit
        self.window = seconds
        self.domain = clock_domain()
        self.producer_id = uuid4().hex
        self.clock = clock_reference()
        self.outside_window = self.datagram_sequence = 0
        self.first_omitted = self.last_omitted = None
        self.metrics = []
        self.metrics_cap = 0

    def activate(self, now=None):
        if self.start is None:
            self.start = time.perf_counter_ns() if now is None else round(now * 1e9)

    def wire(self, direction, data, endpoint):
        pass  # huellas físicas fuera de la captura de aplicación

    def datagram(self, members, size):
        self.datagram_sequence += 1
        return self.datagram_sequence, members, size

    def logical(self, phase, msg, *, destination=None, urgent=False, datagram=None):
        kind = msg["tipo"]
        if kind not in (MSG_POSITION, MSG_ACK):
            return
        body = msg["datos"]
        origin = msg["origen"]
        group = msg["grupo"]
        operation = origin if kind == MSG_POSITION else body.get("destino")
        if group not in self.groups and operation not in self.clients:
            return
        self.activate()
        now = time.perf_counter_ns()
        if now - self.start > self.window * 1e9:
            self.outside_window += 1
            return
        if len(self.messages) == self.limit:
            self.logical_cap += 1
            if self.first_omitted is None:
                self.first_omitted = now
            self.last_omitted = now
            return
        target = body.get("destino") if destination is None else destination
        self.messages.append((phase, now, kind, origin, target, body["iteracion"],
                              urgent or "pendientes" in body, group, datagram))

    def receive_metrics(self, msg, received):
        client, group = msg["origen"], msg["grupo"]
        if group not in self.groups and client not in self.clients:
            return
        self.activate(received)
        at = time.perf_counter_ns() if received is None else round(received * 1e9)
        if at - self.start > self.window * 1e9:
            self.outside_window += 1
        elif len(self.metrics) == min(self.limit, self.MAX_METRICS):
            self.metrics_cap += 1
        else:
            self.metrics.append(("receive", at, MSG_METRICS, client, None, 0, False, group))

    def report(self, session, owner):
        return dict(format="rac-path-v2", session=session, owner=owner,
            producer_id=self.producer_id, start_ns=self.start, stop_ns=time.perf_counter_ns(), window=self.window,
            clock=self.clock, clock_end=clock_reference(), clock_domain=self.domain,
            groups=sorted(self.groups), clients=sorted(self.clients), limit=self.limit,
            logical_cap=self.logical_cap, outside_window=self.outside_window,
            first_omitted_ns=self.first_omitted, last_omitted_ns=self.last_omitted, messages=self.messages,
            metrics=self.metrics, metrics_cap=self.metrics_cap)

    def save(self, path, session, owner):
        write_json(path, self.report(session, owner))


class CausalPathTrace(SelectedPathTrace):
    """Same operation plan everywhere. Each hop and each operation own part of the limit."""

    causal = True
    DIAGNOSTIC_PHASES = ("duplicate", "late")

    def __init__(self, *, n, v, i, groups, clients, limit, seconds, sample_only=False):
        super().__init__(groups, clients, limit, seconds)
        self.sample_only = sample_only
        self.window = None
        self.peers = v - 1
        self.rows_per_operation = 1 + 3 * self.peers + len(self.DIAGNOSTIC_PHASES)
        members = min(v, 8)
        origins = sorted({client for client in clients if 1 <= client <= n}
                         | {(group - 1) * v + 1 + j * v // members
                            for group in groups if not sample_only and 1 <= group <= n // v for j in range(members)})
        # Reserve across iterations first, then spread each quota over the selected IDs.
        # Generator ownership is assigned during registration and measured at capture.
        operations = set()
        if sample_only:
            for origin in origins:
                operations.update((origin, iteration) for iteration in range(1, i + 1))
        else:
            count = min(len(origins) * i, max(1, limit // self.rows_per_operation))
            iterations = min(count, i)
            for index in range(iterations):
                iteration = i if iterations == 1 else 1 + index * (i - 1) // (iterations - 1)
                quota = count // iterations + int(index >= iterations - count % iterations)
                for slot in range(quota):
                    pick = (slot * len(origins) // quota + index) % len(origins)
                    operations.add((origins[pick], iteration))
        self.operations = frozenset(operations)
        self.metric_origins = frozenset(client for client, iteration in self.operations if iteration == i)
        self.stages = {}
        self.settlements = {}
        self.metric_seen = set()

    def logical(self, phase, msg, *, destination=None, urgent=False, datagram=None, at_ns=None):
        kind = msg["tipo"]
        if kind == MSG_POSITION:
            if phase not in ("generate", "receive", "offer"):
                return
            body = msg["datos"]
            client = msg["origen"]
        elif kind == MSG_ACK:
            if phase not in ("generate", "receive", "offer", "accept", "duplicate", "late"):
                return
            body = msg["datos"]
            client = body["destino"]
        else:
            return

        operation = client, body["iteracion"]
        if operation not in self.operations:
            return
        origin = msg["origen"]
        target = body.get("destino") if destination is None else destination
        peer = target if kind == MSG_POSITION else origin
        stage = operation, kind, phase, peer is None
        seen = self.stages.setdefault(stage, set())
        if peer in seen:
            return
        stamp = time.perf_counter_ns() if at_ns is None else at_ns
        if phase in self.DIAGNOSTIC_PHASES and seen:
            return  # una evidencia de cada condición por operación
        if len(seen) >= (1 if peer is None else self.peers) or len(self.messages) == self.limit:
            self.logical_cap += 1
            if self.first_omitted is None:
                self.first_omitted = stamp
            self.last_omitted = stamp
            return
        seen.add(peer)
        if self.start is None:
            self.start = stamp
        self.messages.append((phase, stamp, kind, origin, target, operation[1],
                              urgent or "pendientes" in body, msg["grupo"], datagram))

    def settle(self, client, group, iteration, at_ns, sent_at, pending, expired):
        key = client, iteration
        if key in self.operations and key not in self.settlements:
            self.settlements[key] = (client, group, iteration, at_ns, round(sent_at * 1e9),
                                     "expirada" if expired else "completa", hex(pending))

    def _metrics(self, phase, msg, stamp):
        client = msg["origen"]
        key = phase, client
        if client not in self.metric_origins or key in self.metric_seen:
            return
        self.metric_seen.add(key)
        self.metrics.append((phase, stamp, MSG_METRICS, client, None, 0, False, msg["grupo"]))

    def send_metrics(self, msg):
        if msg["origen"] in self.metric_origins:
            self._metrics("send", msg, time.perf_counter_ns())

    def receive_metrics(self, msg, received):
        if msg["origen"] in self.metric_origins:
            stamp = time.perf_counter_ns() if received is None else round(received * 1e9)
            self._metrics("receive", msg, stamp)

    def report(self, session, owner):
        return dict(super().report(session, owner), sampling="causal-v2", operations=sorted(self.operations),
                    settlements=sorted(self.settlements.values()), rows_per_operation=self.rows_per_operation)


class FullPathTrace(CausalPathTrace):
    """Captura acotada de una ejecución pequeña, incluidos controles y repeticiones."""

    full = True
    CONTROL = frozenset((MSG_REGISTER, MSG_REGISTER_ACK, MSG_START, MSG_START_ACK, MSG_METRICS_ACK,
                         MSG_GROUP_DONE, MSG_GROUP_DONE_ACK, MSG_ERROR))

    def __init__(self, *, n, v, i, groups, clients, limit, seconds):
        if n * (i * (2 + 5 * (v - 1)) + 24) > limit:
            raise ValueError("La captura completa supera el límite de observaciones por productor")
        super().__init__(n=n, v=v, i=i, groups=[], clients=[], limit=limit, seconds=seconds)
        self.operations = frozenset((client, iteration) for client in range(1, n + 1)
                                    for iteration in range(1, i + 1))
        self.control_events = []
        self.rows_kept = 0

    def append(self, target, row, stamp):
        self.activate(stamp / 1e9)
        if self.rows_kept >= self.limit:
            self.logical_cap += 1
            if self.first_omitted is None:
                self.first_omitted = stamp
            self.last_omitted = stamp
            return
        target.append(row)
        self.rows_kept += 1

    def logical(self, phase, msg, *, destination=None, urgent=False, datagram=None, at_ns=None):
        kind = msg["tipo"]
        if kind in self.CONTROL and phase == "generate":
            self.control(phase, msg)
            return
        if not (kind == MSG_POSITION and phase in ("generate", "receive", "offer")
                or kind == MSG_ACK and phase in ("generate", "receive", "offer", "accept", "duplicate", "late")):
            return
        body = msg["datos"]
        stamp = time.perf_counter_ns() if at_ns is None else at_ns
        target = body.get("destino") if destination is None else destination
        self.append(self.messages, (phase, stamp, kind, msg["origen"], target, body["iteracion"],
                                    urgent or "pendientes" in body, msg["grupo"], datagram), stamp)

    def control(self, phase, msg, *, client=None):
        if msg["tipo"] not in self.CONTROL:
            return
        body = msg["datos"]
        token = body.get("token")
        cid = client or msg["origen"] or body.get("cliente_id") or body.get("destino")
        if not cid and isinstance(body.get("confirmacion"), dict):
            cid = body["confirmacion"].get("cliente_id")
        stamp = time.perf_counter_ns()
        self.append(self.control_events, dict(phase=phase, kind=msg["tipo"], at_ns=stamp, client=cid,
                    group=msg["grupo"] or body.get("grupo_id"), confirmed=bool(body.get("confirmado") or body.get("confirmacion")),
                    identity=fingerprint(token.encode()) if isinstance(token, str) else None), stamp)

    def error(self, reason, client=None):
        stamp = time.perf_counter_ns()
        self.append(self.control_events, dict(phase="error", kind=MSG_ERROR, at_ns=stamp,
                                              client=client, reason=str(reason)[:180]), stamp)

    def _metrics(self, phase, msg, stamp):
        self.append(self.metrics, (phase, stamp, MSG_METRICS, msg["origen"], None, 0, False, msg["grupo"]), stamp)

    def send_metrics(self, msg):
        self._metrics("send", msg, time.perf_counter_ns())

    def receive_metrics(self, msg, received):
        stamp = time.perf_counter_ns() if received is None else round(received * 1e9)
        self._metrics("receive", msg, stamp)

    def report(self, session, owner):
        return dict(super().report(session, owner), capture_mode="full", control_events=self.control_events)


def make_path_trace(selection, trace_paths, *, n, v, i):
    if selection is None:
        return PathTrace() if trace_paths else None
    options = dict(selection)
    full = options.pop("full", False)
    causal = options.pop("causal", False)
    if full:
        return FullPathTrace(n=n, v=v, i=i, **options)
    if causal:
        return CausalPathTrace(n=n, v=v, i=i, **options)
    return SelectedPathTrace(**options)


def trace_options(parser):
    parser.add_argument("--trace-causal", action="store_true")
    parser.add_argument("--trace-full", action="store_true")
    parser.add_argument("--trace-sample-only", action="store_true")
    parser.add_argument("--trace-group", type=int, action="append", default=[])
    parser.add_argument("--trace-client", type=int, action="append", default=[])
    parser.add_argument("--trace-events", type=int, default=20_000)
    parser.add_argument("--trace-seconds", type=float, default=600)


def selected_trace_options(args):
    causal = getattr(args, "trace_causal", False)
    full = getattr(args, "trace_full", False)
    sample = getattr(args, "trace_sample_only", False)
    if full and (not causal or sample or args.trace_client or args.trace_group):
        raise ValueError("--trace-full exige traza causal sin selección")
    if sample and (not causal or not args.trace_client):
        raise ValueError("--trace-sample-only exige clientes de la muestra")
    if causal and not (full or args.trace_group or args.trace_client):
        raise ValueError("--trace-causal requiere grupos o clientes seleccionados")
    if not full and not args.trace_group and not args.trace_client:
        return None
    if not args.trace_paths:
        raise ValueError("La selección requiere --trace-paths")
    if not (1 <= args.trace_events <= 100_000 and 0 < args.trace_seconds <= 3600
            and all(group >= 1 for group in args.trace_group) and all(client >= 1 for client in args.trace_client)):
        raise ValueError("Selección de traza fuera de rango")
    return dict(groups=args.trace_group, clients=args.trace_client, limit=args.trace_events,
                seconds=args.trace_seconds, causal=causal, **({"full": True} if full else {}),
                **({"sample_only": True} if sample else {}))
