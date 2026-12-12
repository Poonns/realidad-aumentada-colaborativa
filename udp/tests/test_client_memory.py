import unittest
from unittest.mock import Mock

from core.client import PositionHistory, SimulationClient
from core.protocol import MSG_POSITION, ProtocolError, encode_message, message


class PositionHistoryTest(unittest.IsolatedAsyncioTestCase):
    def test_exact_coordinates_and_per_recipient_history(self):
        history = PositionHistory(100)
        integer = (1 << 53) + 1
        coords = [integer, -0.0, 1.25]
        self.assertFalse(history.record(5, 99, coords))
        self.assertTrue(history.record(5, 99, [integer, 0, 1.25]))
        with self.assertRaisesRegex(ProtocolError, "contradictorias"):
            history.record(5, 99, [float(integer), 0, 1.25])
        self.assertTrue(history.record(5, 99, coords))
        self.assertFalse(history.record(4, 99, [float(integer), 0, 1.25]))
        self.assertFalse(history.record(5, 0, [0, 0, 0]))
        other_client = PositionHistory(100)
        self.assertFalse(other_client.record(5, 99, [float(integer), 0, 1.25]))

    async def test_conflicting_position_after_iterations_does_not_send_ack(self):
        client = SimulationClient('127.0.0.1', 8888, num_clients=100,
                                  neighbors_per_group=100, session_id='test')
        client.client_id, client.group_id = 1, 1
        client.group_members = range(1, 101)
        client.transport = Mock()
        client.completed_iterations = client.total_iterations

        def receive(coords):
            client.handle_datagram(encode_message(message(
                MSG_POSITION, 'test', 100, 1, iteracion=5, coords=coords)))

        receive([3.5, 0.0, 1])
        receive([3.5, 0, 1.0])
        receive([3.5, 0, 2])
        self.assertEqual(client.transport.sendto.call_count, 2)
        self.assertEqual(client.stats.positions_unique, 1)
        self.assertEqual(client.stats.position_duplicates, 1)
        self.assertEqual(client.stats.protocol_errors, 1)
