import math
import unittest

from core.protocol import (
    MAX_DATAGRAM_SIZE, MSG_POSITION, MULTIPLEXED_VERSION, ProtocolError, decode_message,
    encode_message, finish_position_forward, forward_data, message, prepare_position_forward,
)


class ExactForwardTest(unittest.TestCase):
    def test_bytes_for_normal_and_selective_positions(self):
        for iteration, coords in enumerate(((0, 1, -2), (-0.0, 5e-324, 1e308),
                                             (7.7, math.pi, 2**40)), 1):
            for extras in ({}, {'pendientes':[2,7]}, {'pendientes':[2], 'extra':'é\"🧪'}):
                source = message(MSG_POSITION, 'session-1', 1, 1, version=MULTIPLEXED_VERSION,
                                 iteracion=iteration, coords=list(coords), token='origen', **extras)
                raw = encode_message(source)
                prefix = prepare_position_forward(source)
                for cid in (2, 7, 160000):
                    for token in ('x', 'Route_123-'+('z'*54)):
                        with self.subTest(cid=cid, token=token, extras=extras):
                            sent = finish_position_forward(prefix, cid, token)
                            self.assertEqual(sent, forward_data(source, raw, cid, token))
                            self.assertEqual(decode_message(sent)['datos']['destino'], cid)

    def test_untrusted_destination_and_udp_limit(self):
        prefix = b'{' + b'x' * MAX_DATAGRAM_SIZE
        with self.assertRaises(ProtocolError):
            finish_position_forward(prefix, 1, 'x')
        for target, token in ((False, 'x'), (1, 'x\"')):
            with self.assertRaises(ProtocolError):
                finish_position_forward(b'', target, token)
