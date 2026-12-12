from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import Mock

from core.client import Operation, SimulationClient
from core.distributed_config import make_manifest
from core.parallel_runtime import Route, Routes
from core.protocol import MSG_ACK, MSG_POSITION, ProtocolError, message
from core.protocol_rejections import ProtocolRejections
from core.runtime import Counters
from server_parallel import ParallelServer


class StartPublicationTest(TestCase):
    def test_shared_grant_is_required_and_cached_without_broadcast(self):
        m = make_manifest(2, 1, 'test', neighbors=2, client_mode='multiplexed', clients_per_socket=1)
        runtime = ParallelServer(workers=2, num_clients=2, neighbors_per_group=2,
                                 session_id=m.session, manifest=m, enforce_runtime=False)
        worker = runtime.workers[1]
        source = Route(1, 1, ('127.0.0.1', 4444), 'token1', 'g1')
        target = Route(2, 1, ('127.0.0.1', 4445), 'token2', 'g1')
        worker.routes = Routes(m.session, 'instance', 2, 2, 5, (None, source, target),
                               ((), (1, 2)), {}, 2)
        worker.stats = Counters()
        worker.send_raw = Mock()
        msg = message(MSG_POSITION, m.session, 1, 1, version=2,
                      coords=[1., 2., 3.], iteracion=1, token='token1')
        with self.assertRaisesRegex(ProtocolError, 'antes del envío de INICIO'):
            worker.dispatch(msg, b'', source.addr)
        worker.send_raw.assert_not_called()
        self.assertEqual(worker.deferred_count, 0)
        with runtime.start_lock:
            runtime.start_stamps[1] = 10.0
        worker.dispatch(msg, b'', source.addr)
        worker.dispatch(msg, b'', source.addr)
        self.assertEqual(worker.start_shared_reads, 2)
        self.assertEqual(worker.send_raw.call_count, 2)
        # El vecino puede responder antes de recibir su propio INICIO.
        reply = message(MSG_ACK, m.session, 2, 1, version=2,
                        destino=1, iteracion=1, token='token2')
        worker.dispatch(reply, b'', target.addr)
        self.assertEqual(worker.send_raw.call_count, 3)


class ProtocolRejectionsTest(IsolatedAsyncioTestCase):
    async def test_ack_failures_during_close_and_before_send_remain_distinct(self):
        collector = ProtocolRejections(5)
        c = SimulationClient('127.0.0.1', 8888, num_clients=2, neighbors_per_group=2,
                             session_id='test', token='private_token', wire_version=2)
        c.protocol_rejections = collector
        c.client_id, c.group_id, c.group_members = 1, 1, range(1, 3)
        incoming = message(MSG_ACK, 'test', 2, 1, version=2, destino=1, iteracion=1,
                           token_destino='private_token')
        c.operation = Operation(1, 2)
        c.handle_datagram(incoming, c.peer, decoded=True)
        collector.closing = True
        c.operation = None
        for _ in range(40):
            c.handle_datagram(incoming, c.peer, decoded=True)
        report = collector.report()
        self.assertEqual(report['total'], c.stats.protocol_errors)
        self.assertEqual(report['total'], 41)
        self.assertEqual(len(report['examples']), 3)
        self.assertEqual(report['counts'][0]['causa'], 'ack_sin_operacion_activa')
        self.assertEqual(report['counts'][0]['fase'], 'cierre_local')
        self.assertEqual(report['counts'][1]['causa'], 'ack_antes_del_envio')
        self.assertNotIn('private_token', str(report))
        self.assertNotIn('127.0.0.1', str(report))


class MultiplexedKeepaliveTest(IsolatedAsyncioTestCase):
    async def test_one_renewal_per_idle_physical_flow(self):
        import asyncio
        from types import SimpleNamespace
        from core.lan_runtime import keep_client_endpoints

        clients = [SimulationClient('127.0.0.1', 8888, num_clients=5,
                                    neighbors_per_group=5, session_id='test') for _ in range(5)]
        renewed = asyncio.Event()
        for cid, client in enumerate(clients, 1):
            client.client_id = cid
            client._send = Mock(side_effect=lambda msg: renewed.set())
        socket = SimpleNamespace(clients={c.token: c for c in clients})
        observations = dict(physical_flows=0, renewals_sent=0)
        task = asyncio.create_task(keep_client_endpoints(clients, .1, clients[0].request_limiter,
                          shared_sockets=[socket], observations=observations))
        try:
            await asyncio.wait_for(renewed.wait(), 1)
            self.assertEqual(sum(c._send.call_count for c in clients), 1)
            self.assertEqual(observations, dict(physical_flows=1, renewals_sent=1))
            # Una actividad de cualquier identidad mantiene vivo el mismo flujo.
            clients[-1].stats.datagrams_sent += 1
            await asyncio.sleep(.15)
            self.assertEqual(observations['renewals_sent'], 1)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
