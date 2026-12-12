"""Estado de registro y control usado por el worker coordinador; sin receptor propio."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import heapq
import math
import random
import time
from typing import Optional
import uuid

from core.protocol import (MSG_ACK, MSG_ERROR, MSG_GROUP_DONE, MSG_GROUP_DONE_ACK,
    MSG_METRICS, MSG_METRICS_ACK, MSG_POSITION, MSG_REGISTER, MSG_REGISTER_ACK,
    MSG_START, MSG_START_ACK, MULTIPLEXED_VERSION, VERSION, ProtocolError, decode_message,
    encode_message, forward_data, group_for, identifier, members, message, validate_configuration, validate_registration_confirmation)
from core.runtime import (DEFAULT_REGISTRATION_TIMEOUT, Counters, RateLimiter, RetryPolicy,
    optional_registration_timeout, positive)


@dataclass
class Control:
    kind: str
    client_id: int
    due: float
    attempts: int = 0



class RegistrationState:

    def __init__(self, host: str, port: int, num_clients: int,
                 neighbors_per_group: int, total_iterations: int = 5, *,
                 session_id: Optional[str] = None, policy: Optional[RetryPolicy] = None,
                 deadline: float = 120, control_rate: float = 2000,
                 receive_buffer: int = 256 * 1024, send_buffer: int = 256 * 1024,
                 result_path=None, ready_path=None, benchmark=False, verbose=False,
                 wire_version=VERSION, clients_per_socket=1,
                 registration_timeout=DEFAULT_REGISTRATION_TIMEOUT):
        validate_configuration(num_clients, neighbors_per_group, total_iterations)
        positive(deadline, "deadline")
        if not 0 <= port <= 65535:
            raise ValueError("puerto fuera de rango")
        if min(receive_buffer, send_buffer) < 4096:
            raise ValueError("buffers UDP: mínimo 4096 bytes")
        self.host, self.port = host, port
        self.num_clients, self.neighbors_per_group = num_clients, neighbors_per_group
        self.total_iterations = total_iterations
        self.num_groups = num_clients // neighbors_per_group
        self.session_id = identifier(session_id or uuid.uuid4().hex, "sesion")
        self.instance_id = uuid.uuid4().hex
        self.policy = policy or RetryPolicy()
        self.deadline = deadline
        # None (por defecto): REGISTRO termina solo cuando confirman todos los clientes.
        self.registration_timeout = optional_registration_timeout(registration_timeout)
        self.registration_opened_at = self.registration_deadline = self.registration_timer = None
        self.registration_expired_at = None
        self.registration_confirmations = set()
        self.control_limiter = RateLimiter(control_rate)
        self.receive_buffer, self.send_buffer = receive_buffer, send_buffer
        self.result_path, self.ready_path = result_path, ready_path
        self.benchmark, self.verbose = benchmark, verbose and not benchmark
        self.clients = {}
        self.wire_version, self.clients_per_socket = wire_version, clients_per_socket
        self.addr_to_id = {}
        self.socket_clients = {}
        self.registration_keys = {}
        self.groups = {group: [] for group in range(1, self.num_groups + 1)}
        self.metrics = {}
        self.started_clients = set()
        self.finished_groups = set()
        self.done_acks = set()
        self.pending_controls = {}
        self.control_heap = []
        self.control_serial = 0
        self.control_changed = asyncio.Event()
        self.all_metrics_event = asyncio.Event()
        self.complete_event = asyncio.Event()
        self.closed_event = asyncio.Event()
        self.ready_event = asyncio.Event()
        self.transport = None
        self.control_task = None
        self.stats = Counters()
        self.buffers = {}
        self.error = None
        self.success = False
        self.created_at = time.perf_counter()
        self.first_registration_at = None
        self.registered_at = None
        self.simulation_at = None
        self.last_metrics_at = None
        self.finished_at = None
        self.result = None

    def fail(self, reason):
        if self.error is None:
            self.error = reason
            self.stats.failures += 1
        self.complete_event.set()
        self.control_changed.set()

    def _send(self, msg, addr):
        msg["version"] = self.wire_version
        self._send_raw(encode_message(msg), addr, msg["tipo"])

    def _control_message(self, kind, cid):
        info = self.clients[cid]
        return message(kind, self.session_id, group=info["group_id"],
                       destino=cid, token=info["token"], instancia=self.instance_id)

    def _schedule_control(self, kind, cid):
        key = (kind, cid)
        if key in self.pending_controls:
            return
        control = Control(kind, cid, asyncio.get_running_loop().time())
        self.pending_controls[key] = control
        self._push_control(control)

    def _push_control(self, control):
        self.control_serial += 1
        heapq.heappush(self.control_heap, (control.due, self.control_serial, control))
        self.control_changed.set()

    async def _control_loop(self):
        rng = random.Random(42)
        loop = asyncio.get_running_loop()
        while not self.complete_event.is_set():
            while self.control_heap and self.control_heap[0][0] <= loop.time():
                due, _, control = heapq.heappop(self.control_heap)
                key = (control.kind, control.client_id)
                if self.pending_controls.get(key) is not control or control.due != due:
                    continue
                if control.attempts:
                    self.stats.timeouts += 1
                if control.attempts >= self.policy.max_attempts:
                    self.fail(f"{control.kind} sin confirmar para cliente {control.client_id}")
                    return
                await self.control_limiter.acquire()
                if self.pending_controls.get(key) is not control:
                    continue  # ACK recibido durante pacing: no enviar trabajo obsoleto.
                if control.attempts:
                    self.stats.retransmissions += 1
                if control.kind == MSG_START:
                    self.clients[control.client_id]["start_sent"] = True
                    if self.simulation_at is None:
                        self.simulation_at = time.perf_counter()
                self._send(self._control_message(control.kind, control.client_id),
                           self.clients[control.client_id]["addr"])
                control.attempts += 1
                control.due = loop.time() + self.policy.delay(control.attempts, rng)
                self._push_control(control)
            self.control_changed.clear()
            if self.complete_event.is_set():
                return
            if self.control_heap:
                delay = max(0, self.control_heap[0][0] - loop.time())
                try:
                    await asyncio.wait_for(self.control_changed.wait(), delay)
                except asyncio.TimeoutError:
                    pass
            else:
                await self.control_changed.wait()

    def open_registration(self):
        loop = asyncio.get_running_loop()
        self.registration_opened_at = time.perf_counter()
        if self.registration_timeout is None:
            return  # Sin temporizador global: los errores reales siguen cerrando la sesión.
        self.registration_deadline = loop.time() + self.registration_timeout
        self.registration_timer = loop.call_at(self.registration_deadline, self._expire_registration)

    def _expire_registration(self):
        if self.registered_at is None and self.registration_expired_at is None:
            self.registration_expired_at = time.perf_counter()
            pending = self.num_clients - len(self.registration_confirmations)
            unknown = self.num_clients - len(self.clients)
            self.fail(f"plazo global de registro agotado: {pending}/{self.num_clients} pendientes "
                      f"({unknown} sin asignar, {pending - unknown} sin confirmar REGISTRO_ACK)")

    def _registry_ready(self):
        for target in self.clients:
            self._schedule_control(MSG_START, target)

    def registration_report(self, end):
        assigned = len(self.clients)
        confirmed = len(self.registration_confirmations)
        stop = self.registered_at or self.registration_expired_at or end
        return dict(timeout_seconds=self.registration_timeout,
                    global_timeout_disabled=self.registration_timeout is None,
                    duration_seconds=stop - self.registration_opened_at
                        if self.registration_opened_at is not None else None,
                    assigned_clients=assigned, confirmed_clients=confirmed,
                    pending_clients=self.num_clients - confirmed,
                    unassigned_clients=self.num_clients - assigned,
                    assigned_unconfirmed_clients=assigned - confirmed,
                    deadline_expired=self.registration_expired_at is not None)

    def _register(self, msg, addr):
        if self.registered_at is None and self.registration_deadline is not None:
            if asyncio.get_running_loop().time() >= self.registration_deadline:
                self._expire_registration()
                return
        body = msg["datos"]
        if msg["origen"] != 0 or msg["grupo"] != 0:
            raise ProtocolError("REGISTRO debe solicitar identidad con origen/grupo cero")
        if (body["num_clientes"], body["num_vecinos"], body["total_iteraciones"]) != (
                self.num_clients, self.neighbors_per_group, self.total_iterations):
            self._send(message(MSG_ERROR, self.session_id, token=body["token"],
                               mensaje="N/V/I incompatibles con el servidor"), addr)
            raise ProtocolError("N/V/I incompatibles")
        key = (body["generador"], body["token"])
        confirmation = body.get("confirmacion")
        if key in self.registration_keys:
            cid = self.registration_keys[key]
            if self.clients[cid]["addr"] != addr:
                raise ProtocolError("registro intenta cambiar el endpoint")
            if confirmation is not None:
                validate_registration_confirmation(confirmation, cid, self.instance_id)
            self.stats.registration_duplicates += confirmation is None or cid in self.registration_confirmations
        else:
            if confirmation is not None:
                raise ProtocolError("confirmación sin REGISTRO previo")
            if len(self.clients) >= self.num_clients:
                raise ProtocolError("cupo de registro completo")
            if self.wire_version == MULTIPLEXED_VERSION:
                owner, count = self.socket_clients.get(addr, (key[0], 0))
                if owner != key[0] or count >= self.clients_per_socket:
                    raise ProtocolError("socket de otro generador o cupo de socket completo")
                self.socket_clients[addr] = (owner, count + 1)
            elif addr in self.addr_to_id:
                raise ProtocolError("endpoint ocupado")
            cid = len(self.clients) + 1
            group = group_for(cid, self.neighbors_per_group)
            self.clients[cid] = {"addr": addr, "group_id": group,
                                 "token": body["token"], "generator": body["generador"],
                                 "start_sent": False}
            if self.wire_version == VERSION:
                self.addr_to_id[addr] = cid
            self.registration_keys[key] = cid
            self.groups[group].append(cid)
            if self.first_registration_at is None:
                self.first_registration_at = time.perf_counter()
        if confirmation is not None:
            self.registration_confirmations.add(cid)
        group = self.clients[cid]["group_id"]
        extra = {"confirmado": True} if confirmation is not None else {}
        self._send(message(MSG_REGISTER_ACK, self.session_id, group=group,
                   cliente_id=cid, grupo_id=group, num_vecinos=self.neighbors_per_group,
                   num_clientes=self.num_clients, total_iteraciones=self.total_iterations,
                   token=body["token"], instancia=self.instance_id, **extra), addr)
        if len(self.registration_confirmations) == self.num_clients and self.registered_at is None:
            self.registered_at = time.perf_counter()
            if self.registration_timer is not None:
                self.registration_timer.cancel()
            self._registry_ready()

    def _sender(self, msg, addr):
        cid = msg["origen"]
        info = self.clients.get(cid)
        if info is None or info["addr"] != addr or info["group_id"] != msg["grupo"]:
            raise ProtocolError("origen, grupo o endpoint no registrados")
        if self.wire_version == MULTIPLEXED_VERSION and msg["datos"].get("token") != info["token"]:
            raise ProtocolError("token no corresponde al origen lógico")
        return cid, info

    def _maybe_finish_group(self, group):
        if group in self.finished_groups:
            return
        ids = self.groups[group]
        if len(ids) == self.neighbors_per_group and all(
                cid in self.metrics and cid in self.started_clients for cid in ids):
            self.finished_groups.add(group)
            for cid in ids:
                self._schedule_control(MSG_GROUP_DONE, cid)

    def handle_datagram(self, data, addr):
        self.stats.datagrams_received += 1
        try:
            msg = decode_message(data)
            self.stats.received(msg["tipo"])
            if msg["sesion"] != self.session_id or msg["version"] != self.wire_version:
                raise ProtocolError("sesión o versión ajena")
            kind, body = msg["tipo"], msg["datos"]
            if kind == MSG_REGISTER:
                self._register(msg, addr)
                return
            cid, info = self._sender(msg, addr)
            group = info["group_id"]
            if self.registered_at is None or (kind != MSG_ACK and not info["start_sent"]):
                raise ProtocolError("mensaje anterior a INICIO")
            if kind in (MSG_START_ACK, MSG_GROUP_DONE_ACK):
                if body["instancia"] != self.instance_id:
                    raise ProtocolError("confirmación de otra instancia del servidor")
                if kind == MSG_START_ACK:
                    self.started_clients.add(cid)
                    self.pending_controls.pop((MSG_START, cid), None)
                    self._maybe_finish_group(group)
                else:
                    if group not in self.finished_groups:
                        raise ProtocolError("GRUPO_FIN_ACK prematuro")
                    self.done_acks.add(cid)
                    self.pending_controls.pop((MSG_GROUP_DONE, cid), None)
                    if (len(self.done_acks) == self.num_clients
                            and len(self.metrics) == self.num_clients
                            and len(self.started_clients) == self.num_clients):
                        self.complete_event.set()
                self.control_changed.set()
            elif kind == MSG_POSITION:
                if not 1 <= body["iteracion"] <= self.total_iterations:
                    raise ProtocolError("iteración fuera de rango")
                neighbors = members(group, self.neighbors_per_group) - {cid}
                targets = set(body.get("pendientes", neighbors))
                if not targets <= neighbors:
                    raise ProtocolError("destinos fuera del grupo o incluyen al propio cliente")
                # Routing sin guardar POSICION ni ejecutar iteraciones del cliente.
                for target in sorted(targets):
                    route = self.clients[target]
                    self._send_raw(forward_data(msg, data, target, route["token"]), route["addr"], MSG_POSITION)
            elif kind == MSG_ACK:
                target = body["destino"]
                if (target == cid or target not in self.clients
                        or self.clients[target]["group_id"] != group
                        or not 1 <= body["iteracion"] <= self.total_iterations):
                    raise ProtocolError("ACK con destino, grupo o iteración inválidos")
                route = self.clients[target]
                self._send_raw(forward_data(msg, data, target, route["token"]), route["addr"], MSG_ACK)
            elif kind == MSG_METRICS:
                if (body["total_iteraciones"] != self.total_iterations
                        or body["acks_unicos"] != self.total_iterations * (self.neighbors_per_group - 1)):
                    raise ProtocolError("métricas de una simulación incompleta")
                metric = body["latencia_media_ms"]
                if cid in self.metrics:
                    if self.metrics[cid] != metric:
                        raise ProtocolError("métricas duplicadas contradictorias")
                    self.stats.metrics_duplicates += 1
                else:
                    self.metrics[cid] = metric
                    if len(self.metrics) == self.num_clients:
                        self.last_metrics_at = time.perf_counter()
                        self.all_metrics_event.set()
                self._send(self._control_message(MSG_METRICS_ACK, cid), info["addr"])
                self._maybe_finish_group(group)
            else:
                raise ProtocolError("tipo no admitido hacia el servidor")
        except ProtocolError as exc:
            self.stats.protocol_errors += 1
            if self.verbose:
                print(f"[SERVIDOR] Datagrama rechazado: {exc}", flush=True)

    async def close(self):
        if self.registration_timer is not None:
            self.registration_timer.cancel()
        if self.control_task is not None:
            self.control_task.cancel()
            await asyncio.gather(self.control_task, return_exceptions=True)
        if self.transport is not None:
            self.transport.close()
            await self.closed_event.wait()

    def report(self):
        end = self.finished_at or time.perf_counter()
        group_means = {str(group): math.fsum(self.metrics[cid] for cid in ids) / len(ids)
                       for group, ids in self.groups.items()
                       if ids and all(cid in self.metrics for cid in ids)}
        return {"role": "server", "session": self.session_id, "instance": self.instance_id,
                "n": self.num_clients, "v": self.neighbors_per_group, "i": self.total_iterations,
                "success": self.success, "simulation_complete": self.success,
                "error": self.error, "registered_clients": len(self.clients),
                "registration": self.registration_report(end),
                "started_clients": len(self.started_clients), "completed_clients": len(self.metrics),
                "completed_iterations": len(self.metrics) * self.total_iterations,
                "group_done_acks": len(self.done_acks), "groups_finished": len(self.finished_groups),
                "registration_seconds": (self.registered_at - self.first_registration_at)
                    if self.registered_at is not None else None,
                "simulation_seconds": (self.last_metrics_at - self.simulation_at)
                    if self.last_metrics_at is not None and self.simulation_at is not None else None,
                "total_seconds": end - self.created_at,
                "latency_mean_ms": math.fsum(self.metrics.values()) / len(self.metrics) if self.metrics else None,
                "group_means_ms": group_means, "counters": self.stats.report(), "buffers": self.buffers,
                "diagnostics": {
                    "unregistered_clients": self.num_clients-len(self.clients),
                    "missing_metrics_client_ids": sorted(set(self.clients)-self.metrics.keys()),
                    "missing_start_ack_client_ids": sorted(set(self.clients)-self.started_clients),
                    "missing_group_done_ack_client_ids": sorted(set(self.clients)-self.done_acks),
                    "metrics_expected": self.num_clients, "metrics_received": len(self.metrics)}}
