"""Contrato de identidad y selección de destinatario con endpoints compartidos."""
import unittest
from unittest.mock import Mock

from core.client import Operation, SimulationClient
from core.client_mux import ClientSocket
from core.distributed_config import RunManifest, make_manifest
from core.parallel_runtime import Routes
from core.protocol import (MSG_ACK, MSG_POSITION, MSG_REGISTER, MSG_REGISTER_ACK, MSG_START,
    MSG_START_ACK, MULTIPLEXED_VERSION, VERSION, ProtocolError, decode_message, encode_message,
    forward_data, message)
from core.registration import RegistrationState


SESSION = 'multiplex'
ADDRESS = ('127.0.0.1', 23456)


def registration(token, generator='g1', *, version=MULTIPLEXED_VERSION):
    return message(MSG_REGISTER, SESSION, version=version, generador=generator, token=token,
                   num_clientes=50, num_vecinos=50, total_iteraciones=5)


def registry(version, capacity):
    state = RegistrationState('127.0.0.1', 0, 50, 50, 5, session_id=SESSION,
                              wire_version=version, clients_per_socket=capacity)
    state._send_raw = Mock()
    state._schedule_control = Mock()
    return state


class WireTest(unittest.TestCase):
    def test_old_manifest_digest_and_wire_version_are_preserved(self):
        text = '{"generators":[{"clients":25,"id":"g1","limits":{"position_window":64,"registration_rate":2000.0,"registration_window":64,"request_rate":2000.0,"retry_rate":100.0}}],"i":5,"load":{"position_window":64,"registration_rate":2000,"registration_window":64,"request_rate":2000,"retry_rate":100},"n":25,"session":"historico","v":25}'
        import hashlib
        import json
        expected = hashlib.sha256(text.encode()).hexdigest()
        base = make_manifest(25, 1, 'historico')
        self.assertEqual(base.digest, expected)
        self.assertEqual(RunManifest.parse(json.loads(text)).digest, expected)
        self.assertEqual(base.wire_version, VERSION)
        mux = make_manifest(50, 1, SESSION, neighbors=50, client_mode='multiplexed',
                            clients_per_socket=17)
        self.assertEqual(mux.socket_count(50), 3)
        self.assertEqual(mux.wire_version, MULTIPLEXED_VERSION)
        self.assertNotEqual(mux.digest, make_manifest(50, 1, SESSION, neighbors=50).digest)

    def test_legacy_data_stays_unchanged_and_v2_does_not_forward_origin_token(self):
        original = message(MSG_POSITION, SESSION, 1, 1, iteracion=2, coords=[1, 2, 3], pendientes=[2])
        data = encode_message(original)
        self.assertEqual(forward_data(original, data, 2, 'dest-token'), data)
        v2 = dict(original, version=MULTIPLEXED_VERSION)
        with self.assertRaises(ProtocolError):
            encode_message(v2)
        v2['datos']['token'] = 'origin-token'
        data = encode_message(v2)
        forwarded = decode_message(forward_data(v2, data, 2, 'dest-token'))
        self.assertEqual(forwarded['datos'], dict(iteracion=2, coords=[1, 2, 3],
                                                  destino=2, token_destino='dest-token'))
        self.assertEqual(forwarded['origen'], 1)
        with self.assertRaises(ProtocolError):
            encode_message(message(MSG_START_ACK, SESSION, 1, 1, version=MULTIPLEXED_VERSION,
                                   instancia='instance'))


class RegistrationAndRoutesTest(unittest.IsolatedAsyncioTestCase):
    async def test_mode_and_socket_ownership_and_capacity(self):
        legacy = registry(VERSION, 1)
        legacy._register(registration('alpha', version=VERSION), ADDRESS)
        with self.assertRaises(ProtocolError):
            legacy._register(registration('beta', version=VERSION), ADDRESS)
        legacy.handle_datagram(encode_message(registration('gamma')), ADDRESS)
        self.assertEqual(legacy.stats.protocol_errors, 1)

        state = registry(MULTIPLEXED_VERSION, 2)
        state._register(registration('alpha'), ADDRESS)
        state._register(registration('alpha'), ADDRESS)
        with self.assertRaises(ProtocolError):
            state._register(registration('alpha'), (ADDRESS[0], ADDRESS[1]+1))
        with self.assertRaises(ProtocolError):
            state._register(registration('beta', 'g2'), ADDRESS)
        state._register(registration('beta'), ADDRESS)
        with self.assertRaises(ProtocolError):
            state._register(registration('gamma'), ADDRESS)
        self.assertEqual(len(state.clients), 2)
        self.assertEqual(state.stats.registration_duplicates, 1)

    async def test_frozen_routes_distinguish_origins_on_same_endpoint(self):
        state = registry(MULTIPLEXED_VERSION, 2)
        for cid in range(1, 51):
            address = (ADDRESS[0], ADDRESS[1] + (cid-1)//2)
            request = registration(f'c{cid}')
            state._register(request, address)
            request['datos']['confirmacion'] = dict(cliente_id=cid, instancia=state.instance_id)
            state._register(request, address)
        routes = Routes.publish(state)
        self.assertEqual(routes.clients[1].addr, routes.clients[2].addr)
        self.assertEqual(len(routes.groups[1]), 50)
        with self.assertRaises(TypeError):
            routes.registrations[('g1', 'missing')] = routes.clients[1]
        forged = message(MSG_ACK, SESSION, 2, 1, version=MULTIPLEXED_VERSION,
                         token='c1', destino=3, iteracion=1)
        with self.assertRaises(ProtocolError):
            routes.sender(forged, ADDRESS)
        forged['datos']['token'] = 'c2'
        self.assertEqual(routes.sender(forged, ADDRESS).client_id, 2)
        self.assertEqual(routes.registration_reply(registration('c1'), ADDRESS)['version'],
                         MULTIPLEXED_VERSION)


class DemultiplexTest(unittest.IsolatedAsyncioTestCase):
    async def test_ack_duplicates_do_not_cross_logical_clients(self):
        clients = []
        for client_id in (1, 2):
            client = SimulationClient(*ADDRESS, num_clients=50, neighbors_per_group=50,
                                      session_id=SESSION, token=f'c{client_id}',
                                      wire_version=MULTIPLEXED_VERSION)
            client.client_id, client.group_id = client_id, 1
            client.peer = ADDRESS
            client.group_members = range(1, 51)
            client.operation = Operation(1, ((1 << 50) - 1) ^ (1 << (client_id - 1)), sent_at=1.)
            clients.append(client)
        socket = ClientSocket(clients, SESSION)
        socket.peer = ADDRESS

        def send_ack(target, token):
            msg = message(MSG_ACK, SESSION, 3, 1, version=MULTIPLEXED_VERSION,
                          destino=target, token_destino=token, iteracion=1)
            socket.datagram_received(encode_message(msg), ADDRESS)

        send_ack(1, 'c1')
        send_ack(1, 'c1')
        send_ack(2, 'c2')
        send_ack(2, 'unknown')
        send_ack(2, 'c1')
        self.assertEqual([c.stats.ack_unique for c in clients], [1, 1])
        self.assertEqual([c.stats.ack_duplicates for c in clients], [1, 0])
        self.assertEqual([c.stats.protocol_errors for c in clients], [1, 0])
        self.assertEqual(socket.stats.protocol_errors, 1)

    async def test_early_position_and_start_wait_for_registration(self):
        client = SimulationClient(*ADDRESS, num_clients=50, neighbors_per_group=50,
                                  session_id=SESSION, token='receiver', wire_version=MULTIPLEXED_VERSION)
        client.registration_sent = True
        client.peer = ADDRESS
        client.transport = Mock()
        socket = ClientSocket([client], SESSION)
        socket.peer = ADDRESS

        def deliver(kind, origin, **body):
            msg = message(kind, SESSION, origin, 1, version=MULTIPLEXED_VERSION, **body)
            socket.datagram_received(encode_message(msg), ADDRESS)

        deliver(MSG_POSITION, 2, iteracion=1, coords=[1, 2, 3], destino=1, token_destino='receiver')
        deliver(MSG_START, 0, destino=1, token='receiver', instancia='instance')
        self.assertEqual(client.client_id, 0)
        self.assertFalse(client.start_event.is_set())
        client.transport.sendto.assert_not_called()
        deliver(MSG_REGISTER_ACK, 0, cliente_id=1, grupo_id=1, token='receiver', instancia='instance',
                num_clientes=50, num_vecinos=50, total_iteraciones=5)
        self.assertEqual(client.client_id, 1)
        self.assertTrue(client.start_event.is_set())
        sent = [decode_message(call.args[0]) for call in client.transport.sendto.call_args_list]
        self.assertEqual([msg['tipo'] for msg in sent], [MSG_START_ACK, MSG_ACK])
        self.assertEqual(sent[1]['datos'], dict(destino=2, iteracion=1, token='receiver'))
