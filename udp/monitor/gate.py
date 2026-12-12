"""Admisión por equipo y barrera de preparación de una sesión."""
from dataclasses import dataclass
from hashlib import sha256
import hmac
import re
import threading
import time
import uuid

from monitor.plan import GLOBAL_LOAD, make_plan, topology

HEARTBEAT_SECONDS = 2
LEASE_SECONDS = 45


@dataclass
class Participant:
    token: str
    clients: int
    processes: int
    seen: float
    prepared: bool = False


class CampaignGate:
    def __init__(self, session, n, v, iterations, count, workers, udp_port, registration_timeout, *, managed=None):
        self.session, self.n, self.v, self.iterations = session, n, v, iterations
        self.pcs = tuple(f'PC{i+1}' for i in range(count))
        self.workers, self.udp_port, self.registration_timeout = workers, udp_port, registration_timeout
        self.managed = managed
        self.phase = 'esperando'
        self.error = None
        self.members = {}
        self.manifest = None
        self.lock = threading.Lock()

    def _remove(self, pc):
        del self.members[pc]
        self.manifest = None
        for _, member in self.members.values():
            member.prepared = False

    def _expire(self, now):
        if self.phase == 'esperando':
            for pc, (_, member) in tuple(self.members.items()):
                if now - member.seen >= LEASE_SECONDS:
                    self._remove(pc)

    def _snapshot(self):
        return dict(phase=self.phase, participants=self.pcs, connected=list(self.members),
                    prepared=[pc for pc, (_, member) in self.members.items() if member.prepared],
                    teams={pc: dict(address=address, clients=member.clients, processes=member.processes)
                           for pc, (address, member) in self.members.items()},
                    workers=self.workers, udp_port=self.udp_port, error=self.error)

    def status(self):
        with self.lock:
            self._expire(time.monotonic())
            return self._snapshot()

    def _identify(self, address, token):
        if not token.isascii():
            return None
        return next((pc for pc, (ip, member) in self.members.items()
                     if ip == address and hmac.compare_digest(member.token, token)), None)

    def identify(self, address, token):
        with self.lock:
            self._expire(time.monotonic())
            return self._identify(address, token)

    def join(self, address, token, data):
        if not re.fullmatch(r'[A-Za-z0-9_-]{43}', token):
            raise ValueError('identificador de arranque inválido')
        clients, processes = data.get('clients'), data.get('processes')
        if ((clients is not None and (type(clients) is not int or clients < 1))
                or type(processes) is not int or processes < 1):
            raise ValueError('clientes y procesos deben ser enteros positivos')
        with self.lock:
            now = time.monotonic()
            self._expire(now)
            pc = self._identify(address, token)
            slot = data.get('slot')
            if self.managed:
                expected = self.managed['admission'].get(slot)
                if (not expected or not hmac.compare_digest(expected, sha256(token.encode()).hexdigest())
                        or (clients, processes) != tuple(self.managed['allocations'][slot])
                        or pc not in (None, slot)):
                    raise ValueError('equipo, credencial o cuota distintos del plan Studio')
                if pc is None and slot in self.members:
                    raise ValueError('ese equipo Studio ya está conectado')
            if pc is None:
                if any(ip == address or hmac.compare_digest(member.token, token)
                       for ip, member in self.members.values()):
                    raise ValueError('ya hay un generador para esa IP o identificador')
                if self.phase != 'esperando' or len(self.members) == len(self.pcs):
                    raise ValueError('la sesión ya tiene todos los equipos asignados')
                free = len(self.pcs) - len(self.members)
                remaining = self.n - sum(member.clients for _, member in self.members.values())
                clients = (remaining + free - 1)//free if clients is None else clients
                if clients > remaining - (free - 1) or (free == 1 and clients != remaining):
                    raise ValueError(f'quedan {remaining} clientes para {free} equipos')
                used = sum(member.processes for _, member in self.members.values())
                if processes > clients or used + processes + free - 1 > GLOBAL_LOAD['position_window']:
                    raise ValueError('procesos incompatibles con los clientes o la ventana global')
                pc = slot if self.managed else next(name for name in self.pcs if name not in self.members)
                self.members[pc] = address, Participant(token, clients, processes, now)
            member = self.members[pc][1]
            if processes != member.processes or clients not in (None, member.clients):
                raise ValueError('la cuota o los procesos cambian durante el arranque')
            member.seen = now
            if self.manifest is None and len(self.members) == len(self.pcs):
                self.manifest = make_plan(self.n, self.v, self.iterations,
                    self.session if self.managed else f'{self.session}-{uuid.uuid4().hex[:8]}',
                    {name: (entry.clients, entry.processes) for name, (_, entry) in self.members.items()},
                    self.registration_timeout)
                if self.managed and self.manifest.digest != self.managed['digest']:
                    self.manifest = None
                    raise ValueError('el manifiesto de arranque difiere del plan Studio')
            if self.phase == 'esperando' and self.manifest and data.get('digest') == self.manifest.digest:
                member.prepared = True
            reply = dict(self._snapshot(), pc=pc, clients=member.clients)
            if self.manifest is not None:
                reply['manifest'] = self.manifest.document
                reply['digest'] = self.manifest.digest
            return reply

    def leave(self, address, token):
        with self.lock:
            pc = self._identify(address, token)
            if pc and self.phase == 'esperando':
                self._remove(pc)

    def claim_start(self):
        with self.lock:
            self._expire(time.monotonic())
            if self.phase != 'esperando' or not self.manifest or not all(
                    member.prepared for _, member in self.members.values()):
                return None
            self.phase = 'arrancando'
            return self.manifest

    def set_phase(self, phase, error=None):
        with self.lock:
            self.phase = phase
            self.error = error
