import asyncio
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from core.protocol import MSG_POSITION, decode_message, encode_message, message
from core.w0_fanout import PositionHelper, prepare_position
from core.parallel_runtime import UdpDropTrace


class W0FanoutTest(unittest.IsolatedAsyncioTestCase):
    async def test_bounded_admission_and_only_owner_emits(self):
        loop = asyncio.get_running_loop()
        sent = []
        done = asyncio.Event()
        gate = threading.Event()
        errors = []

        def emit(endpoint, data, batchable):
            sent.append((endpoint, decode_message(data), batchable, threading.get_native_id()))
            if len(sent) == PositionHelper.CAPACITY * 2:
                done.set()

        helper = PositionHelper(0, loop, emit, errors.append)
        try:
            def delayed(job):
                if not gate.wait(2):
                    raise RuntimeError('test no liberó la puerta')
                return prepare_position(job)

            msg = message(MSG_POSITION, 'w0-test', 1, 1, version=2, token='c1',
                          iteracion=1, coords=[1, 2, 3])
            routes = SimpleNamespace(clients=tuple(SimpleNamespace(addr=('127.0.0.1', 28000 + i),
                token=f'c{i}') for i in range(4)))
            with patch('core.w0_fanout.prepare_position', side_effect=delayed):
                for _ in range(helper.CAPACITY):
                    self.assertTrue(helper.submit(msg, encode_message(msg), (1, 2, 3), 1, routes))
                self.assertFalse(helper.submit(msg, encode_message(msg), (1, 2, 3), 1, routes))
                gate.set()
                await asyncio.wait_for(done.wait(), 2)
        finally:
            gate.set()
            helper.close()
        self.assertEqual(errors, [])
        self.assertEqual({row[3] for row in sent}, {threading.get_native_id()})
        self.assertNotEqual(helper.kernel_tid, threading.get_native_id())
        self.assertEqual([row[1]['datos']['destino'] for row in sent], [2, 3] * helper.CAPACITY)
        self.assertTrue(all(row[2] for row in sent))
        result = helper.report()
        self.assertEqual(result['peak'], helper.CAPACITY)
        self.assertEqual(result['full'], 1)
        self.assertEqual(result['unsent'], 0)

    async def test_first_drop_is_bounded_by_two_polls(self):
        trace = UdpDropTrace()
        worker = SimpleNamespace(index=0, inode=555, observation=None)
        rows = [{555: {'drops': n, 'rx_queue_bytes': n * 1024, 'tx_queue_bytes': 0}}
                for n in (0, 4, 7)]
        with patch('core.parallel_runtime.udp_sockets', side_effect=rows), \
                patch('core.parallel_runtime.time.perf_counter', side_effect=(1., 1.01, 1.1, 1.11, 1.2, 1.21)):
            trace.sample([worker], False)
            trace.sample([worker], True)
            trace.sample([worker], True)
        first, = trace.report()['first_by_socket']
        self.assertEqual((first['worker'], first['drops']), (0, 4))
        self.assertEqual((first['previous_poll_began'], first['observed_at']), (1., 1.11))
        self.assertEqual(len(trace.report()['early']), 2)
