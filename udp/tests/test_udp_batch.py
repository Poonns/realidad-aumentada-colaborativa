import asyncio
from dataclasses import asdict
from copy import deepcopy
import json
import unittest

from core.client import Operation, SimulationClient
from core.client_mux import ClientSocket
from core.distributed_config import RunManifest, make_manifest
from core.protocol import (MSG_ACK, MSG_POSITION, MSG_REGISTER, MULTIPLEXED_VERSION,
                           ProtocolError, encode_message, message)
from core.udp_batch import (MAX_PENDING_ENDPOINTS, AckSendObservation, BatchOptions, BatchSender,
                            DatagramStats, decode_datagram)


SESSION = 'batch-test'


def ack(origin=3, target=1, iteration=1, token='c1'):
    return wire_message(MSG_ACK, origin, destino=target, iteracion=iteration, token_destino=token)


def wire_message(kind, origin, **body):
    return message(kind, SESSION, origin, 1, version=MULTIPLEXED_VERSION, **body)


def envelope(*rows):
    return json.dumps({'version': 2, 'sesion': SESSION, 'lote': rows}, separators=(',', ':')).encode()


class BatchCodecTest(unittest.TestCase):
    def test_single_and_ordered_batch(self):
        position = wire_message(MSG_POSITION, 2, destino=1, token_destino='c1',
                                iteracion=2, coords=[1, 2, 3])
        self.assertEqual(decode_datagram(encode_message(position), SESSION, BatchOptions()), (position,))
        rows = [position, ack(iteration=1), ack(iteration=2)]
        self.assertEqual(decode_datagram(envelope(*rows), SESSION, BatchOptions()), rows)

    def test_batch_shape_and_all_messages_are_checked_before_delivery(self):
        row = ack()
        wrong_body = deepcopy(row)
        wrong_body['datos']['token_destino'] = ''
        invalid_id = deepcopy(row)
        invalid_id['datos']['destino'] = 0
        initial_control = message(MSG_REGISTER, SESSION, version=2, generador='g1', token='t1',
                                  num_clientes=50, num_vecinos=50, total_iteraciones=5)
        options = BatchOptions()
        invalid = [envelope(), envelope(row), envelope(*[row]*9),
                   envelope(row, row)[:-1], envelope(row, None), envelope(row, wrong_body),
                   envelope(row, invalid_id), envelope(row, dict(row, version=1)),
                   envelope(row, dict(row, sesion='otra-sesion')), envelope(row, initial_control),
                   envelope(row, row).replace(b'"version":2', b'"version":1', 1),
                   envelope(row, row)+b' '*1200]
        for data in invalid:
            with self.subTest(data=data[:180]), self.assertRaises(ProtocolError):
                decode_datagram(data, SESSION, options)
        with self.assertRaises(ProtocolError):
            decode_datagram(envelope(row, row), 'otra-sesion', options)

    def test_manifest_negotiates_options(self):
        manifest = make_manifest(100, 2, SESSION, neighbors=50, clients_per_socket=5,
                                 client_mode='multiplexed-batched', batch={'max_messages': 4})
        self.assertEqual(manifest.document['batch'], asdict(BatchOptions(max_messages=4)))
        self.assertEqual(RunManifest.parse(manifest.document).digest, manifest.digest)
        other = make_manifest(100, 2, SESSION, neighbors=50, clients_per_socket=5,
                              client_mode='multiplexed-batched')
        self.assertNotEqual(other.digest, manifest.digest)
        with self.assertRaises(ValueError):
            make_manifest(100, 2, SESSION, neighbors=50, batch={'max_messages': 4})
        for invalid in (dict(max_messages=True), dict(max_bytes=1500), dict(delay_us=0)):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                BatchOptions.parse(invalid)


class BatchSenderTest(unittest.IsolatedAsyncioTestCase):
    async def test_count_urgency_and_elapsed_flush_keep_destinations_separate(self):
        sent = []
        opts = BatchOptions(max_messages=2, delay_us=5000)
        stats = DatagramStats()
        sender = BatchSender(asyncio.get_running_loop(), SESSION, opts,
                             lambda dest, data: not sent.append((dest, data)), stats)
        self.addCleanup(sender.close)
        first = encode_message(ack())
        second = encode_message(ack(4))
        sender.offer('a', first)
        sender.offer('b', second)
        sender.offer('a', second)
        self.assertEqual(decode_datagram(sent[0][1], SESSION, opts), [ack(), ack(4)])
        sender.direct('b', first)
        self.assertEqual(sent[1:], [('b', second), ('b', first)])
        sender.offer('c', first)
        await asyncio.sleep(.02)
        self.assertEqual(sent[3:], [('c', first)])
        self.assertEqual((stats.physical_tx, stats.batches_tx, stats.batched_messages_tx), (4, 1, 2))

    async def test_observation_distinguishes_urgent_and_timed_ack(self):
        sent = []
        opts = BatchOptions(delay_us=5000)
        observation = AckSendObservation()
        sender = BatchSender(asyncio.get_running_loop(), SESSION, opts,
            lambda dest, data: not sent.append((dest, data)), DatagramStats(),
            ack_observation=observation)
        raw = encode_message(ack())
        urgent = encode_message(ack(4))
        sender.offer('a', raw, kind=MSG_ACK)
        sender.offer('b', raw, kind=MSG_ACK)
        sender.direct('a', urgent, kind=MSG_ACK)
        self.assertEqual(sent, [('a', raw), ('a', urgent)])
        await asyncio.sleep(.015)
        self.assertEqual(sent[-1], ('b', raw))
        counts = observation.report()['by_reason']
        self.assertEqual({key: row['ack_single'] for key, row in counts.items()},
                         {'before_urgent_ack': 1, 'urgent_ack': 1, 'timer': 1})
        sender.close()

    async def test_pending_endpoint_cap_and_oversize_single(self):
        sent = []
        stats = DatagramStats()
        opts = BatchOptions(max_bytes=256)
        sender = BatchSender(asyncio.get_running_loop(), SESSION, opts,
                             lambda dest, data: not sent.append((dest, data)), stats)
        self.addCleanup(sender.close)
        raw = encode_message(ack())
        for endpoint in range(MAX_PENDING_ENDPOINTS + 1):
            sender.offer(endpoint, raw)
        self.assertEqual(sent, [(0, raw)])
        self.assertEqual(stats.pending_endpoints_peak, MAX_PENDING_ENDPOINTS)
        large = encode_message(ack(token='x'*64)) + b' '*150
        sender.offer(1, large)
        self.assertEqual(sent[1:], [(1, raw), (1, large)])
        self.assertEqual(stats.oversize_single_tx, 1)
        sender.close()
        self.assertEqual(stats.physical_tx, MAX_PENDING_ENDPOINTS + 2)
        self.assertFalse(sender.pending)

    async def test_byte_cap_flushes_before_count(self):
        sent = []
        opts = BatchOptions(max_messages=8, max_bytes=380, delay_us=5000)
        raw = encode_message(ack())
        sender = BatchSender(asyncio.get_running_loop(), SESSION, opts,
                             lambda _, data: not sent.append(data), DatagramStats())
        self.addCleanup(sender.close)
        for _ in range(3):
            sender.offer('a', raw)
        self.assertEqual(decode_datagram(sent[0], SESSION, opts), [ack(), ack()])
        self.assertLessEqual(len(sent[0]), opts.max_bytes)
        sender.close()
        self.assertEqual(sent[1:], [raw])


class BatchedDemultiplexTest(unittest.IsolatedAsyncioTestCase):
    async def test_out_of_order_ack_and_invalid_middle_message(self):
        address = ('127.0.0.1', 52525)
        clients = []
        for client_id in (1, 2):
            client = SimulationClient(*address, num_clients=50, neighbors_per_group=50,
                                      session_id=SESSION, token=f'c{client_id}', wire_version=2)
            client.client_id, client.group_id, client.peer = client_id, 1, address
            client.group_members = range(1, 51)
            client.completed_iterations = 1 if client_id == 1 else 0
            client.operation = Operation(client.completed_iterations + 1,
                                         ((1 << 50) - 1) ^ (1 << (client_id - 1)), sent_at=1.)
            clients.append(client)
        batch = BatchSender(asyncio.get_running_loop(), SESSION, BatchOptions(),
                            lambda *_: True, DatagramStats())
        socket = ClientSocket(clients, SESSION, batch)
        socket.peer = address
        socket.datagram_received(envelope(ack(), ack(target=0)), address)
        self.assertEqual([c.stats.ack_unique for c in clients], [0, 0])
        socket.datagram_received(envelope(ack(iteration=2), ack(target=2, token='c2'),
                                          ack(), ack(iteration=2)), address)
        self.assertEqual([c.stats.ack_unique for c in clients], [1, 1])
        self.assertEqual([c.stats.ack_duplicates for c in clients], [2, 0])
        self.assertEqual([c.stats.late_acks for c in clients], [1, 0])
        socket.datagram_received(envelope(ack(4, iteration=3), ack(4, target=2, token='c1'),
                                          ack(4, target=2, token='c2')), address)
        self.assertEqual([c.stats.ack_unique for c in clients], [1, 2])
        self.assertEqual(sum(c.stats.protocol_errors for c in clients), 2)
        self.assertEqual(socket.stats.protocol_errors, 1)

    async def test_clients_in_different_groups_can_share_one_socket(self):
        address = ('127.0.0.1', 52525)
        clients = []
        for client_id, group in ((1, 1), (51, 2)):
            client = SimulationClient(*address, num_clients=100, neighbors_per_group=50,
                                      session_id=SESSION, token=f'c{client_id}', wire_version=2)
            client.client_id, client.group_id, client.peer = client_id, group, address
            client.group_members = range(client_id, client_id + 50)
            client.operation = Operation(1, (1 << 50) - 2, sent_at=1.)
            clients.append(client)
        batch = BatchSender(asyncio.get_running_loop(), SESSION, BatchOptions(),
                            lambda *_: True, DatagramStats())
        socket = ClientSocket(clients, SESSION, batch)
        socket.peer = address
        second = dict(ack(53, target=51, token='c51'), grupo=2)
        incorrect = dict(second, grupo=1)
        socket.datagram_received(envelope(ack(), incorrect, second), address)
        self.assertEqual([c.stats.ack_unique for c in clients], [1, 1])
        self.assertEqual([c.stats.protocol_errors for c in clients], [0, 1])
