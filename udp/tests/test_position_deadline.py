import asyncio
import time
import unittest
from unittest.mock import Mock, patch

from core.client import Operation, SimulationClient
from core.protocol import ETHERNET_IPV4_UDP_PAYLOAD, MSG_ACK, MSG_POSITION, MULTIPLEXED_VERSION, decode_message, message
from core.udp_batch import BatchOptions, BatchSender, DatagramStats


class FastClient(SimulationClient):
    POSITION_RTO = .025
    POSITION_DEADLINE = .060

    def __init__(self):
        super().__init__('localhost', 8888, 2, num_clients=3, neighbors_per_group=3,
                         session_id='deadline-test', position_expiry=True)
        self.client_id = self.group_id = 1
        self.group_members = range(1, 4)
        self.operation = Operation(1, 0b110)
        self.sent = []
    def _send(self, msg, *, position_deadline=None):
        now = time.perf_counter()
        if position_deadline is not None and now >= position_deadline:
            return False
        self.sent.append(now)
        return True

    def position(self):
        return message(MSG_POSITION, self.session_id, 1, 1, iteracion=1, coords=[0,0,0])

    def ack(self, source=2, iteration=1):
        self._ack(message(MSG_ACK, self.session_id, source, 1, destino=1, iteracion=iteration))


class NoPermit:
    def __init__(self):
        self.pending = 0

    async def acquire(self):
        self.pending += 1
        try:
            await asyncio.Event().wait()
        finally:
            self.pending -= 1


class DeadlineTest(unittest.IsolatedAsyncioTestCase):
    async def test_wire_handoff_respects_deadline_after_flushing_acks(self):
        sent = []
        def send(endpoint, data):
            sent.append((endpoint, data))
            return True

        loop = asyncio.get_running_loop()
        sender = BatchSender(loop, 'deadline-test', BatchOptions(), send, DatagramStats())
        sender.offer('peer', b'ack', kind=MSG_ACK)
        try:
            with patch('core.udp_batch.time.perf_counter', return_value=5):
                self.assertFalse(sender.direct('peer', b'retry', kind=MSG_POSITION, deadline=5))
            self.assertEqual(sent, [('peer', b'ack')])
            self.assertEqual(sender.stats.physical_tx, 1)
        finally:
            if sender.timer is not None:
                sender.timer.cancel()

    async def test_full_ack_before_rto(self):
        c = FastClient()
        loop = asyncio.get_running_loop()
        a = loop.call_later(.005,c.ack)
        b = loop.call_later(.008,c.ack,3)
        try:
            self.assertTrue(await c._exchange_expiring_position(c.operation,c.position))
        finally:
            a.cancel()
            b.cancel()
        self.assertEqual((len(c.sent),c.position_timeouts,c.stats.ack_unique),(1,0,2))

    async def test_partial_ack_one_retry_and_absolute_expiry(self):
        c=FastClient()
        a=asyncio.get_running_loop().call_later(.005,c.ack)
        try:
            self.assertFalse(await c._exchange_expiring_position(c.operation,c.position))
        finally:
            a.cancel()
        self.assertEqual((len(c.sent),c.position_timeouts,c.position_retransmissions),(2,1,1))
        self.assertGreaterEqual(c.sent[1]-c.sent[0],c.POSITION_RTO)
        self.assertLess(c.sent[1]-c.sent[0],c.POSITION_DEADLINE)
        self.assertEqual(c.operation.pending_acks,0b100)
        c.ack(3)
        self.assertEqual((c.stats.ack_unique,c.stats.late_acks),(1,1))
        c.expired_positions.append((1,c.operation.pending_acks))
        c.operation=Operation(2,0b110,sent_at=time.perf_counter())
        c.ack(3,1)
        c.ack(3,2)
        self.assertEqual((c.stats.ack_unique,c.stats.late_acks),(2,2))
        self.assertEqual(c.operation.pending_acks,0b010)

    async def test_oversize_selective_retry_resends_once_and_counts_unique_acks(self):
        client = SimulationClient('127.0.0.1', 8888, 1, num_clients=72_000, neighbors_per_group=300,
                                  session_id='large-retry', wire_version=MULTIPLEXED_VERSION, position_expiry=True)
        client.POSITION_RTO, client.POSITION_DEADLINE = .025, .250
        client.client_id, client.group_id = 71_701, 240
        client.group_members = range(71_701, 72_001)
        original_mask = ((1 << 300) - 1) ^ 1
        client.operation = operation = Operation(1, original_mask)
        sent = []

        def send(data, _):
            msg = decode_message(data)
            sent.append(data)
            targets = msg["datos"].get("pendientes", range(71_702, 72_001))
            # The first exchange delivers one ACK. On retry the original
            # server behavior forwards to every neighbor if the list is absent.
            for peer in (71_702,) if len(sent) == 1 else targets:
                client._ack(message(MSG_ACK, client.session_id, peer, client.group_id, destino=client.client_id, iteracion=1))

        def position():
            body = dict(iteracion=1, coords=[10., 20., 0.])
            if operation.pending_acks != original_mask:
                body["pendientes"] = [peer for offset, peer in enumerate(client.group_members)
                                      if operation.pending_acks & (1 << offset)]
            return message(MSG_POSITION, client.session_id, client.client_id, client.group_id, **body)

        client.transport = Mock(sendto=send)
        self.assertTrue(await client._exchange_expiring_position(operation, position))
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[0], sent[1])
        self.assertLessEqual(len(sent[1]), ETHERNET_IPV4_UDP_PAYLOAD)
        self.assertEqual(client.position_timeouts, 1)
        self.assertEqual(client.position_retransmissions, 1)
        self.assertEqual((client.stats.ack_unique, client.stats.ack_duplicates), (299, 1))

    async def test_selective_retry_that_fits_preserves_the_pending_list(self):
        client = SimulationClient('127.0.0.1', 8888, 1, num_clients=72_000, neighbors_per_group=300,
                                  session_id='large-retry', wire_version=MULTIPLEXED_VERSION)
        client.transport = Mock()
        pending = [71_999, 72_000]
        self.assertTrue(client._send(message(MSG_POSITION, client.session_id, 71_701, 240,
                                            iteracion=1, coords=[10., 20., 0.], pendientes=pending)))
        self.assertEqual(client.transport.sendto.call_count, 1)
        data = client.transport.sendto.call_args.args[0]
        self.assertEqual(decode_message(data)["datos"]["pendientes"], pending)

    async def test_timeout_cancels_a_retry_waiting_for_tokens(self):
        c=FastClient()
        c.retry_limiter=NoPermit()
        self.assertFalse(await c._exchange_expiring_position(c.operation,c.position))
        self.assertEqual((len(c.sent),c.position_timeouts,c.retry_limiter.pending),(1,1,0))

    async def test_ack_cancels_a_retry_waiting_for_tokens(self):
        c=FastClient()
        c.POSITION_DEADLINE=.250
        c.retry_limiter=NoPermit()
        a=asyncio.get_running_loop().call_later(.040,c.ack)
        b=asyncio.get_running_loop().call_later(.045,c.ack,3)
        try:
            self.assertTrue(await c._exchange_expiring_position(c.operation,c.position))
        finally:
            a.cancel()
            b.cancel()
        self.assertEqual((len(c.sent),c.position_timeouts,c.retry_limiter.pending),(1,1,0))
