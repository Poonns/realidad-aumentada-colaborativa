"""REGISTRO sin plazo global: supera los antiguos 360 s, conserva RTO y errores reales.

Las pruebas de protocolo corren en un event loop de reloj virtual: el tiempo avanza al
siguiente temporizador en cuanto no hay trabajo, así que 400 s de REGISTRO tardan
milisegundos y siguen ejercitando los mismos RTO, limitadores y ventanas del código real.
"""
import asyncio
from pathlib import Path
import selectors
import sys
import tempfile
import threading
import time
import unittest

from core.client import SimulationClient
from core.distributed_config import RunManifest, make_manifest
from core.parallel_runtime import runtime_probe
from core.protocol import MSG_REGISTER, MSG_REGISTER_ACK, decode_json
from core.registration import RegistrationState
from core.remote_control import GeneratorControl
from core.runtime import RateLimiter, RetryPolicy
from monitor.registration_progress import RegistrationProgress, reading_from_live
from run_clients import ClientGenerator

OLD_GLOBAL_LIMIT = 360
OUTAGE_SECONDS = OLD_GLOBAL_LIMIT + 40  # 400 s de REGISTRO, más que el antiguo plazo
SERVER = ('10.0.0.1', 8888)


class _VirtualSelector(selectors.DefaultSelector):
    loop = None

    def select(self, timeout=None):
        events = super().select(0)
        if events or timeout == 0:
            return events
        if timeout is None:
            raise RuntimeError('bloqueo: ningún temporizador ni E/S pendientes')
        self.loop.now += timeout
        return events


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        self.now = 0.0
        selector = _VirtualSelector()
        super().__init__(selector)
        selector.loop = self

    def time(self):
        return self.now


def run_virtual(coro):
    loop = VirtualTimeLoop()
    try:
        return loop.run_until_complete(coro), loop.now
    finally:
        loop.close()


class Network:
    """UDP en memoria entre un RegistrationState y varios SimulationClient."""

    def __init__(self, server, clients, *, drop_ack_until=0.0, drop_all=False):
        self.server, self.clients = server, {}
        self.drop_ack_until, self.drop_all = drop_ack_until, drop_all
        self.register_sends = []  # (tiempo virtual, token)
        self.acks_dropped = 0
        server._send_raw = self.server_send
        for index, client in enumerate(clients):
            addr = ('10.0.1.%d' % (index + 1), 40000 + index)
            self.clients[addr] = client
            client.peer = SERVER
            client.transport = self.ClientTransport(self, addr)

    class ClientTransport:
        def __init__(self, network, addr):
            self.network, self.addr = network, addr

        def sendto(self, data, _peer=None):
            loop = asyncio.get_running_loop()
            msg = decode_json(data)
            if msg.get('tipo') == MSG_REGISTER:
                self.network.register_sends.append((loop.time(), msg['datos']['token']))
            if not self.network.drop_all:
                loop.call_soon(self.network.server.handle_datagram, data, self.addr)

        def is_closing(self):
            return False

    def server_send(self, data, addr, kind):
        loop = asyncio.get_running_loop()
        if self.drop_all or (kind == MSG_REGISTER_ACK and loop.time() < self.drop_ack_until):
            self.acks_dropped += kind == MSG_REGISTER_ACK
            return
        client = self.clients[addr]
        loop.call_soon(client.handle_datagram, data, SERVER)


def make_clients(n, v, *, session='sin-plazo', iterations=1, timeout=30, **extra):
    shared = dict(request_limiter=RateLimiter(2000), retry_limiter=RateLimiter(100),
                  registration_limiter=RateLimiter(2000), registration_window=asyncio.Semaphore(64))
    gate = asyncio.Event()
    clients = []
    for j in range(n):
        client = SimulationClient(*SERVER, iterations, timeout, num_clients=n, neighbors_per_group=v,
                                  session_id=session, token=f'token{j}', **shared, **extra)
        client.start_gate = gate  # como en ClientGenerator
        clients.append(client)
    return clients, gate


async def register_and_wait_start(client):
    await client._register_client()
    await client._wait_start()


class UnboundedRegistrationTest(unittest.TestCase):
    def test_registration_lasts_beyond_old_360_s_limit_and_reaches_start(self):
        async def scenario():
            n, v = 10, 5
            server = RegistrationState('0.0.0.0', 8888, n, v, 1, session_id='sin-plazo')
            clients, _ = make_clients(n, v)
            # Corte de red: ningún REGISTRO_ACK llega durante 400 s virtuales.
            net = Network(server, clients, drop_ack_until=OUTAGE_SECONDS)
            server.open_registration()
            server.control_task = asyncio.create_task(server._control_loop())
            try:
                await asyncio.gather(*(register_and_wait_start(c) for c in clients))
                return server, clients, net
            finally:
                server.complete_event.set()
                server.control_task.cancel()
                await asyncio.gather(server.control_task, return_exceptions=True)

        (server, clients, net), elapsed = run_virtual(scenario())
        self.assertGreater(elapsed, OLD_GLOBAL_LIMIT)
        self.assertIsNone(server.registration_timer)
        self.assertIsNone(server.error)
        self.assertIsNotNone(server.registered_at)
        report = server.registration_report(time.perf_counter())
        self.assertIsNone(report['timeout_seconds'])
        self.assertTrue(report['global_timeout_disabled'])
        self.assertFalse(report['deadline_expired'])
        self.assertEqual(report['pending_clients'], 0)
        self.assertTrue(all(c.start_event.is_set() and c.error is None for c in clients))
        self.assertEqual(sorted(c.client_id for c in clients), list(range(1, 11)))
        # Las retransmisiones siguen funcionando: hubo reintentos durante el corte...
        self.assertGreater(net.acks_dropped, 0)
        self.assertTrue(all(c.registration_attempts > 10 for c in clients))
        # ...y respetan el RTO máximo con backoff (2 s, jitter de hasta -20 %): sin avalancha.
        policy = RetryPolicy()
        bound = OUTAGE_SECONDS / (policy.max_timeout * (1 - policy.jitter)) + 12
        for client in clients:
            sends = [t for t, token in net.register_sends if token == client.token]
            self.assertLessEqual(len(sends), bound)
            late = [b - a for a, b in zip(sends, sends[1:]) if a > 30 and b < OUTAGE_SECONDS]
            self.assertGreaterEqual(min(late), policy.max_timeout * (1 - policy.jitter) - 1e-9)

    def test_real_errors_still_stop_registration_without_a_global_limit(self):
        async def scenario():
            server = RegistrationState('0.0.0.0', 8888, 10, 5, 1, session_id='sin-plazo')
            # N/V/I incompatibles: el servidor contesta ERROR y el cliente falla de inmediato.
            client = SimulationClient(*SERVER, 1, 30, num_clients=20, neighbors_per_group=5,
                                      session_id='sin-plazo', token='erroneo')
            Network(server, [client])
            server.open_registration()
            with self.assertRaisesRegex(RuntimeError, 'N/V/I incompatibles'):
                await client._register_client()
            return client

        client, elapsed = run_virtual(scenario())
        self.assertLess(elapsed, 5)
        self.assertEqual(client.registration_attempts, 1)

    def test_network_failure_keeps_retrying_visibly_until_cancelled(self):
        async def scenario():
            server = RegistrationState('0.0.0.0', 8888, 10, 5, 1, session_id='sin-plazo')
            clients, _ = make_clients(10, 5)
            net = Network(server, clients, drop_all=True)
            server.open_registration()
            tasks = [asyncio.create_task(register_and_wait_start(c)) for c in clients]
            await asyncio.sleep(OUTAGE_SECONDS)
            running = [not t.done() for t in tasks]
            attempts = [c.registration_attempts for c in clients]
            for t in tasks:
                t.cancel()
            outcome = await asyncio.gather(*tasks, return_exceptions=True)
            return clients, net, running, attempts, outcome

        (clients, net, running, attempts, outcome), elapsed = run_virtual(scenario())
        # No se oculta como éxito ni termina por tiempo: sigue reintentando hasta la cancelación.
        self.assertTrue(all(running))
        self.assertTrue(all(a > 100 for a in attempts))
        self.assertTrue(all(c.registered_at is None and c.client_id == 0 for c in clients))
        self.assertTrue(all(isinstance(r, asyncio.CancelledError) for r in outcome))
        self.assertGreaterEqual(elapsed, OUTAGE_SECONDS)

    def test_start_wait_has_no_limit_until_the_server_closes_registration(self):
        async def scenario():
            clients, gate = make_clients(10, 5, timeout=5)
            early = clients[0]
            early.registration_barrier = True
            waiting = asyncio.create_task(early._wait_start())
            await asyncio.sleep(OUTAGE_SECONDS)  # otro cliente sigue registrándose
            still_waiting = not waiting.done()
            gate.set()  # primer INICIO del generador: REGISTRO cerrado en el servidor
            with self.assertRaisesRegex(RuntimeError, 'inicio: timeout de fase'):
                await waiting  # ahora sí vale el plazo de fase de 5 s para su INICIO
            return still_waiting

        still_waiting, elapsed = run_virtual(scenario())
        self.assertTrue(still_waiting)
        self.assertGreaterEqual(elapsed, OUTAGE_SECONDS + 5)



class GeneratorDeadlineTest(unittest.TestCase):
    def generator(self, tmp, deadline=120):
        return ClientGenerator('127.0.0.1', 8888, 10, 5, 1, session_id='sin-plazo',
                               server_result=Path(tmp) / 'server.json', deadline=deadline)

    def test_generator_deadline_starts_after_registration(self):
        with tempfile.TemporaryDirectory() as tmp:
            g = self.generator(tmp)
            self.assertIsNone(g.registration_timeout)

            async def fake_generate():
                await asyncio.sleep(OUTAGE_SECONDS + 100)  # REGISTRO de 500 s
                g.registration_closed.set()
                await asyncio.sleep(60)  # DATA y cierre dentro del deadline de 120 s
                g.success = True
            g._generate = fake_generate
            ok, elapsed = run_virtual(g.run())
        self.assertTrue(ok, g.error)
        self.assertGreater(elapsed, OUTAGE_SECONDS + 100)
        self.assertTrue(g.result['registration']['global_timeout_disabled'])
        self.assertIsNone(g.result['registration']['timeout_seconds'])
        self.assertEqual(g.result['deadline']['starts'], 'registro_completo')

    def test_generator_deadline_still_bounds_data_after_registration(self):
        with tempfile.TemporaryDirectory() as tmp:
            g = self.generator(tmp, deadline=120)

            async def fake_generate():
                await asyncio.sleep(500)
                g.registration_closed.set()
                await asyncio.sleep(10_000)  # DATA colgada
            g._generate = fake_generate
            ok, elapsed = run_virtual(g.run())
        self.assertFalse(ok)
        self.assertEqual(g.error, 'deadline del generador agotado')
        self.assertAlmostEqual(elapsed, 620, delta=1)

    def test_cancellation_during_registration_stops_the_generator(self):
        with tempfile.TemporaryDirectory() as tmp:
            g = self.generator(tmp)
            stopped = []

            async def fake_generate():
                try:
                    await asyncio.sleep(10_000)
                except asyncio.CancelledError:
                    stopped.append(True)
                    raise

            async def scenario():
                g._generate = fake_generate
                task = asyncio.create_task(g.run())
                await asyncio.sleep(OUTAGE_SECONDS)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            run_virtual(scenario())
        self.assertEqual(stopped, [True])
        self.assertEqual(g.error, 'generador cancelado')
        self.assertIsNotNone(g.result)


class ManifestAndControlTest(unittest.TestCase):
    def test_manifest_has_no_global_limit_by_default_and_keeps_digest(self):
        m = make_manifest(10, 2, 'sin-plazo', neighbors=5)
        self.assertIsNone(m.registration_timeout)
        self.assertNotIn('registration_timeout', m.document)
        doc = dict(m.document, registration_timeout=None)
        self.assertEqual(RunManifest.parse(doc).digest, m.digest)
        with self.assertRaises(ValueError):
            make_manifest(10, 2, neighbors=5, registration_timeout=0)

    def test_hello_without_remaining_time_means_unlimited_registration(self):
        m = make_manifest(10, 1, 'sin-plazo', neighbors=5)
        control = GeneratorControl(m, m.generator('g1'), RetryPolicy())

        async def scenario():
            async def exchange(_kind):
                return dict(instancia='servidor', endpoint_observado=['10.0.0.2', 4000])
            control.exchange = exchange
            await control.hello()
            return control.registration_deadline
        deadline, _ = run_virtual(scenario())
        self.assertIsNone(deadline)


class ProgressTest(unittest.TestCase):
    def test_progress_rate_percent_and_stall_notice_without_cancelling(self):
        now = [0.]
        progress = RegistrationProgress(clock=lambda: now[0])
        reading = dict(expected=1000, confirmed=0, assigned=0, elapsed_s=0., complete=False,
                       global_timeout_seconds=None, global_timeout_disabled=True)
        for step in range(1, 11):
            now[0] = step
            row = progress.update(dict(reading, confirmed=50 * step, assigned=60 * step, elapsed_s=float(step)))
        self.assertEqual(row['pending'], 500)
        self.assertEqual(row['percent'], 50)
        self.assertAlmostEqual(row['rate_per_s'], 50)
        self.assertIsNone(row['notice'])
        self.assertTrue(row['global_timeout_disabled'])
        now[0] = 10 + 45
        row = progress.update(dict(reading, confirmed=500, assigned=600, elapsed_s=55.))
        self.assertTrue(row['stalled'])
        self.assertIn('sin progreso desde hace 45 s', row['notice'])
        self.assertIn('400 sin asignar, 100 asignados sin confirmar', row['notice'])
        self.assertIn('no se cancelará', row['notice'])
        now[0] = 60
        row = progress.update(dict(reading, confirmed=1000, assigned=1000, elapsed_s=59., complete=True))
        self.assertTrue(row['complete'])
        self.assertFalse(row['stalled'])
        self.assertIsNone(row['notice'])

    def test_stale_server_telemetry_is_reported(self):
        progress = RegistrationProgress(clock=lambda: 0.)
        row = progress.update(dict(expected=10, confirmed=3, assigned=3, complete=False),
                              stale=True, stale_seconds=25)
        self.assertTrue(row['stalled'])
        self.assertIn('no se actualiza desde hace 25 s', row['notice'])

    def test_reading_from_server_live_file(self):
        live = dict(at=1500., workers=[dict(worker=0, confirmed=40, registered=55, expected=100,
                                            registration_opened=1000., registration_closed=None),
                                       dict(worker=1, confirmed=None)])
        reading = reading_from_live(live, 100)
        self.assertEqual((reading['confirmed'], reading['assigned'], reading['elapsed_s']), (40, 55, 500.))
        self.assertFalse(reading['complete'])
        self.assertTrue(reading['global_timeout_disabled'])
        self.assertIsNone(reading_from_live({}, 100))


@unittest.skipUnless(sys.platform == 'linux' and not runtime_probe()['gil_enabled'],
                     'requiere runtime Linux sin GIL')
class ParallelServerDeadlineTest(unittest.TestCase):
    """Servidor real de 6 workers: su deadline administrativo empieza tras REGISTRO."""

    def test_short_server_and_generator_deadlines_do_not_cut_a_long_registration(self):
        from server_parallel import ParallelServer
        m = make_manifest(5, 1, 'registro-largo', neighbors=5, client_mode='multiplexed-batched',
                          clients_per_socket=5, position_expiry=True)
        policy = RetryPolicy(.025, .06, 8, .1)
        until = []

        class SlowAcks:
            def __init__(self, underlying):
                self.underlying = underlying

            def sendto(self, data, addr=None):
                msg = decode_json(data)
                if (msg.get('tipo') == MSG_REGISTER_ACK and msg['datos']['cliente_id'] == 1
                        and time.monotonic() < until[0]):
                    return  # el cliente 1 tarda 3 s en registrarse; los demás esperan INICIO
                self.underlying.sendto(data, addr)

            def __getattr__(self, name):
                return getattr(self.underlying, name)

        with tempfile.TemporaryDirectory() as tmp:
            server = ParallelServer(workers=6, host='127.0.0.1', port=0, manifest=m,
                num_clients=m.n, neighbors_per_group=m.v, session_id=m.session, policy=policy,
                deadline=2, terminal_linger=.2, result_path=Path(tmp) / 'server.json',
                transport_wrapper=lambda index, underlying: SlowAcks(underlying))
            thread = threading.Thread(target=server.run)
            until.append(time.monotonic() + 3)
            thread.start()
            try:
                self.assertTrue(server.bound.wait(2))
                g = ClientGenerator('127.0.0.1', server.address[1], m.n, m.v, m.i,
                    session_id=m.session, generator_id='g1', manifest=m, policy=policy,
                    deadline=2, timeout=1, **m.generator('g1').load())
                ok = asyncio.run(g.run())
                thread.join(5)
            finally:
                if thread.is_alive():
                    server.request_stop()
                    thread.join(5)
        self.assertTrue(ok, g.error)
        self.assertFalse(thread.is_alive())
        self.assertTrue(server.result['success'], server.result['error'])
        self.assertGreater(server.result['registration']['duration_seconds'], 2.5)
        self.assertTrue(server.result['registration']['global_timeout_disabled'])
        self.assertEqual(server.result['administrative_deadline']['starts'], 'registro_completo')
        self.assertEqual(g.result['registration']['pending_clients'], 0)
        slow = next(c for c in g.clients if c.client_id == 1)
        self.assertGreater(slow.registration_attempts, 5)


if __name__ == '__main__':
    unittest.main()
