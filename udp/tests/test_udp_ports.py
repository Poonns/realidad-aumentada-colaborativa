import asyncio
from contextlib import ExitStack
import errno
import socket
import unittest
from unittest.mock import AsyncMock

from core.lan_runtime import (adopt_udp_socket, check_generator_capacity, mac_udp_ports_from_netstat,
                              reserve_udp_sockets)


LOOPBACK = '127.0.0.1'
PEER = (LOOPBACK, 9)


class ReservationTest(unittest.TestCase):
    def setUp(self):
        for start in range(42000, 45000, 3):
            with ExitStack() as stack:
                try:
                    sockets = []
                    for port in range(start, start + 3):
                        sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                        sock.bind((LOOPBACK, port))
                        sockets.append(sock)
                except OSError as exc:
                    if exc.errno != errno.EADDRINUSE:
                        raise
                else:
                    self.addCleanup(stack.pop_all().close)
                    self.start = start
                    self.sockets = sockets
                    return
        self.fail('no hay tres puertos consecutivos para probar la reserva UDP')

    def test_skip_occupied_and_reserve_client_and_control(self):
        self.sockets[1].close()
        self.sockets[2].close()
        reserved = reserve_udp_sockets(1, LOOPBACK, PEER, (self.start, self.start+2))
        for sock in reserved:
            self.addCleanup(sock.close)
        self.assertEqual([s.getsockname()[1] for s in reserved], [self.start+1, self.start+2])
        self.assertEqual({s.getpeername() for s in reserved}, {PEER})
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as other:
            with self.assertRaises(OSError) as error:
                other.bind(reserved[0].getsockname())
            self.assertEqual(error.exception.errno, errno.EADDRINUSE)

    def test_skip_excluded_and_ipv6_occupied_even_when_ipv4_bind_is_available(self):
        for sock in self.sockets:
            sock.close()
        reserved = reserve_udp_sockets(0, LOOPBACK, PEER, (self.start, self.start+2),
                                      excluded_ports={self.start}, occupied_ports={self.start+1})
        self.addCleanup(reserved[0].close)
        self.assertEqual(reserved[0].getsockname()[1], self.start+2)
        for port in (self.start, self.start+1):
            with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
                sock.bind((LOOPBACK,port))

    def test_shortage_releases_partial_reservation(self):
        self.sockets[0].close()
        with self.assertRaisesRegex(ValueError, '1 libres de 2'):
            reserve_udp_sockets(1, LOOPBACK, PEER, (self.start, self.start+2))
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as other:
            other.bind((LOOPBACK, self.start))

    def test_reject_privileged_ports_and_range_without_control(self):
        for ports in ((1023, 1030), (44300, 44300), (45000, 44000), (60000, 65536)):
            with self.subTest(ports=ports), self.assertRaises(ValueError):
                check_generator_capacity(1, bind_ports=ports)


class MacInventoryTest(unittest.TestCase):
    def test_wildcard_ipv6_and_connected_ipv4(self):
        table = """Active Internet connections (including servers)
Proto Recv-Q Send-Q  Local Address          Foreign Address        (state)
udp4       0      0  192.168.1.45.59667    192.168.1.51.8888
udp6       0      0  *.53195                *.*
udp6       0      0  fe80::a%en0.5353       *.*
udp46      0      0  *.5353                 *.*
udp4       0      0  *.*                    *.*
"""
        self.assertEqual(mac_udp_ports_from_netstat(table), {53195,5353,59667})

    def test_incomplete_inventory_is_rejected(self):
        for table in ('netstat: denied', 'Local Address Foreign Address\nudp6 0 0 *'):
            with self.subTest(table=table), self.assertRaises(ValueError):
                mac_udp_ports_from_netstat(table)


class AdoptionTest(unittest.IsolatedAsyncioTestCase):
    async def test_connected_socket_keeps_its_port_and_is_closed_by_transport(self):
        class Echo(asyncio.DatagramProtocol):
            def connection_made(self, transport):
                self.transport = transport

            def datagram_received(self, payload, peer):
                self.transport.sendto(payload, peer)

        loop = asyncio.get_running_loop()
        received = loop.create_future()
        closed = asyncio.Event()

        class Client(asyncio.DatagramProtocol):
            def datagram_received(self, payload, peer):
                if not received.done():
                    received.set_result((payload, peer))

            def connection_lost(self, exc):
                closed.set()

        server, _ = await loop.create_datagram_endpoint(Echo, local_addr=(LOOPBACK, 0))
        self.addCleanup(server.close)
        peer = server.get_extra_info('sockname')
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.bind((LOOPBACK, 0))
        original = sock.getsockname()
        sock.connect(peer)
        transport, _ = await adopt_udp_socket(loop, Client, sock)
        self.addCleanup(transport.close)
        self.assertEqual(transport.get_extra_info('sockname'), original)
        self.assertEqual(transport.get_extra_info('peername'), peer)
        transport.sendto(b'hello', peer)
        self.assertEqual(await asyncio.wait_for(received, 1), (b'hello', peer))
        transport.close()
        await asyncio.wait_for(closed.wait(), 1)
        self.assertEqual(sock.fileno(), -1)

    async def test_adoption_error_releases_the_socket(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        loop = AsyncMock()
        loop.create_datagram_endpoint.side_effect = RuntimeError('failure')
        with self.assertRaises(RuntimeError):
            await adopt_udp_socket(loop, asyncio.DatagramProtocol, sock)
        self.assertEqual(sock.fileno(), -1)
