"""Plazo de REGISTRO opcional (solo pruebas dirigidas): cubre clientes sobre el mismo endpoint y bloquea INICIO."""
import asyncio
from contextlib import contextmanager
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import Mock
import threading
import unittest

from core.client import SimulationClient
from core.distributed_config import RunManifest, make_manifest
from core.parallel_runtime import Routes, runtime_probe
from core.protocol import MSG_REGISTER, MSG_REGISTER_ACK, MSG_START, ProtocolError, decode_json, message
from core.registration import RegistrationState
from core.runtime import RetryPolicy
from run_clients import ClientGenerator
from server_parallel import ParallelServer


class RegistrationUnitTest(unittest.IsolatedAsyncioTestCase):
    async def test_valid_but_late_first_ack_leaves_client_unregistered(self):
        c = SimulationClient('127.0.0.1', 8888, session_id='late', token='client')
        c.registration_sent = True
        c.registration_deadline = asyncio.get_running_loop().time() - 1
        c.handle_datagram(message(MSG_REGISTER_ACK, 'late', group=1, cliente_id=1, grupo_id=1,
            num_clientes=100, num_vecinos=25, total_iteraciones=5, token='client', instancia='server'),
            c.peer, decoded=True)
        self.assertEqual(c.registration_ack_late, 1)
        self.assertIsNone(c.registered_at)
        self.assertEqual(c.client_id, 0)
        self.assertFalse(c.registered_event.is_set())

    async def test_confirmation_cannot_create_or_move_a_route(self):
        state = RegistrationState('127.0.0.1', 0, 2, 2, session_id='route',
                                  wire_version=2, clients_per_socket=2)
        state._send_raw = lambda *_: None
        addr = ('127.0.0.1', 4444)
        request = message(MSG_REGISTER, 'route', version=2, generador='g1', token='original',
                          num_clientes=2, num_vecinos=2, total_iteraciones=5)
        confirmation = request['datos'].copy()
        confirmation['confirmacion'] = dict(cliente_id=1, instancia=state.instance_id)
        confirm = dict(request, datos=confirmation)
        with self.assertRaises(ProtocolError):
            state._register(confirm, addr)
        state._register(request, addr)
        with self.assertRaises(ProtocolError):
            state._register(confirm, ('127.0.0.1', 4445))
        confirmation['confirmacion']['cliente_id'] = 2
        with self.assertRaises(ProtocolError):
            state._register(confirm, addr)
        confirmation['confirmacion']['cliente_id'] = 1
        confirmation['confirmacion']['instancia'] = 'other-instance'
        with self.assertRaises(ProtocolError):
            state._register(confirm, addr)
        confirmation['confirmacion']['instancia'] = state.instance_id
        state._register(confirm, addr)
        state._register(confirm, addr)
        self.assertEqual(state.registration_confirmations, {1})
        self.assertEqual(len(state.clients), 1)
        self.assertEqual(state.stats.registration_duplicates, 1)
        self.assertEqual(state.clients[1]['addr'], addr)
        self.assertEqual(state.socket_clients[addr], ('g1', 1))
        with self.assertRaises(ProtocolError):
            Routes.publish(state)

    async def test_deadline_includes_wait_for_registration_window(self):
        c = SimulationClient('127.0.0.1', 8888, session_id='queued', token='client')
        c.registration_window = asyncio.Semaphore(0)
        c.registration_deadline = asyncio.get_running_loop().time() + .02
        with self.assertRaisesRegex(RuntimeError, 'sin permiso para el primer REGISTRO'):
            await c._register_client()
        self.assertEqual(c.registration_attempts, 0)

    async def test_late_ack_before_global_deadline_cancels_retry_admission(self):
        loop = asyncio.get_running_loop()
        c = SimulationClient('127.0.0.1', 8888, session_id='recover', token='client',
                             policy=RetryPolicy(.01, .01, 8, 0))
        c.registration_deadline = loop.time() + 1
        c.retry_limiter.next_at = loop.time() + 5
        ack = message(MSG_REGISTER_ACK, 'recover', group=1, cliente_id=1, grupo_id=1,
            num_clientes=100, num_vecinos=25, total_iteraciones=5, token='client', instancia='server')
        def send(_data, _addr):
            loop.call_later(.05, lambda: c.handle_datagram(ack, c.peer, decoded=True))
        c.transport = Mock()
        c.transport.sendto.side_effect = send
        await asyncio.wait_for(c._register_phase(c.registered_event), 1)
        self.assertEqual(c.registration_attempts, 1)
        self.assertEqual(c.client_id, 1)
        self.assertEqual(c.stats.timeouts, 1)
        self.assertFalse(c.retry_limiter.lock.locked())

    def test_manifest_timeout_is_optional_and_positive(self):
        # Solo pruebas dirigidas fijan un plazo; por defecto REGISTRO no tiene plazo global.
        m = make_manifest(5, 1, neighbors=5, registration_timeout=10)
        self.assertEqual(RunManifest.parse(m.document).registration_timeout, 10)
        self.assertIsNone(make_manifest(5, 1, neighbors=5).registration_timeout)
        with self.assertRaises(ValueError):
            make_manifest(5, 1, neighbors=5, registration_timeout=0)


class RegistrationFaults:
    """En el loop de W0, pierde respuestas de identidades concretas sobre el mismo socket."""
    def __init__(self, underlying, faults):
        self.underlying, self.faults = underlying, faults

    def sendto(self, data, addr=None):
        msg = decode_json(data)
        kind = msg.get('tipo')
        body = msg.get('datos', {})
        if kind == MSG_REGISTER_ACK:
            cid = body['cliente_id']
            target = 'confirm' if body.get('confirmado') else 'initial'
            self.faults['ips'].add(addr)
            key = cid, target
            remaining = self.faults['drops'].get(key, 0)
            if remaining:
                self.faults['drops'][key] -= 1
                return
            self.faults['acked'].add(key)
            if target == 'initial' and cid not in self.faults['duplicates']:
                self.faults['duplicates'].add(cid)
                self.underlying.sendto(data, addr)
        elif kind == MSG_START and self.faults['before_start'] is None:
            self.faults['before_start'] = set(self.faults['acked'])
        self.underlying.sendto(data, addr)

    def __getattr__(self, name):
        return getattr(self.underlying, name)


@unittest.skipUnless(sys.platform == 'linux' and not runtime_probe()['gil_enabled'],
                     'requiere runtime Linux sin GIL')
class RegistrationIntegrationTest(unittest.IsolatedAsyncioTestCase):
    @contextmanager
    def run_pair(self, deadline, drops):
        m = make_manifest(5, 1, f'registration-{int(deadline * 100)}', neighbors=5,
                          client_mode='multiplexed-batched', clients_per_socket=5,
                          registration_timeout=deadline, position_expiry=True)
        policy = RetryPolicy(.025, .06, 8, .1)
        faults = dict(drops=drops, ips=set(), acked=set(), duplicates=set(), before_start=None)
        with TemporaryDirectory() as tmp:
            server = ParallelServer(workers=6, host='127.0.0.1', port=0, manifest=m,
                num_clients=m.n, neighbors_per_group=m.v, session_id=m.session,
                policy=policy, deadline=4, terminal_linger=.2,
                result_path=Path(tmp)/'server.json',
                transport_wrapper=lambda index, underlying: RegistrationFaults(underlying, faults))
            thread = threading.Thread(target=server.run)
            thread.start()
            try:
                self.assertTrue(server.bound.wait(2))
                g = ClientGenerator('127.0.0.1', server.address[1], m.n, m.v, m.i,
                    session_id=m.session, generator_id='g1', manifest=m,
                    policy=policy, deadline=3, timeout=1, **m.generator('g1').load())
                yield server, g, faults, thread
            finally:
                if thread.is_alive():
                    server.request_stop()
                    thread.join(4)
                self.assertFalse(thread.is_alive())

    async def test_ninth_lost_ack_does_not_block_the_five_clients_on_one_socket(self):
        with self.run_pair(2, {(1, 'initial'): 9, (2, 'confirm'): 2}) as (s, g, faults, thread):
            self.assertTrue(await g.run(), g.error)
            await asyncio.to_thread(thread.join, 3)
            self.assertFalse(thread.is_alive())
            self.assertEqual(len(faults['ips']), 1)
            self.assertEqual(len({c.client_id for c in g.clients}), 5)
            self.assertEqual({cid for cid, phase in faults['before_start'] if phase == 'initial'}, set(range(1, 6)))
            slow = next(c for c in g.clients if c.client_id == 1)
            self.assertEqual(slow.registration_attempts, 10)
            self.assertTrue(slow.registration_ack_duplicates)
            self.assertEqual(s.result['registration']['confirmed_clients'], 5)
            self.assertEqual(g.result['registration']['pending_clients'], 0)
            self.assertEqual(g.result['completed_iterations'], 25)
            self.assertEqual(g.result['counters']['ack_unique'], 100)
            self.assertEqual(s.result['group_done_acks'], 5)
            self.assertTrue(s.result['simulation_complete'])

    async def test_server_expires_with_exact_pending_clients_and_never_enables_data(self):
        with self.run_pair(.7, {(1, 'initial'): 1000}) as (s, g, faults, thread):
            self.assertFalse(await g.run())
            await asyncio.to_thread(thread.join, 3)
            self.assertFalse(thread.is_alive())
            self.assertIsNone(faults['before_start'])
            self.assertIsNone(s.snapshot)
            self.assertEqual(s.result['started_clients'], 0)
            self.assertFalse(s.result['simulation_complete'])
            self.assertTrue(s.result['registration']['deadline_expired'])
            self.assertEqual(s.result['registration']['unassigned_clients'], 0)
            self.assertEqual(s.result['registration']['pending_clients'], 1)
            self.assertEqual(g.result['registration']['pending_by_reason']['sin_registro_ack'], 1)
