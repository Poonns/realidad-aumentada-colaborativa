import asyncio
from contextlib import redirect_stderr
import ctypes
from ctypes import wintypes
from io import StringIO
import json
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from core.client import SimulationClient
from core.client_mux import ClientSocket
from core.lan_runtime import adopt_udp_socket
from core.protocol import (MSG_GENERATOR_HELLO, MSG_GENERATOR_HELLO_ACK, MSG_REGISTER,
    decode_message, encode_message, message)
from core.remote_control import GeneratorControl
from core.runtime import RetryPolicy
from monitor.metrics import peak_rss_kib
from monitor.plan import make_plan
from run_clients import ClientGenerator


LOOPBACK = '127.0.0.1'
PEER = (LOOPBACK, 8888)


class UdpDestinationTest(unittest.IsolatedAsyncioTestCase):
    async def test_hello_with_a_reserved_udp_socket_uses_explicit_peer(self):
        profile = make_plan(100, 50, 5, 'native-test', {'PC1': (50, 1), 'PC4': (50, 1)})
        control = GeneratorControl(profile, profile.generators[0], RetryPolicy(max_attempts=1))
        loop = asyncio.get_running_loop()
        server_received = []

        class HelloServer(asyncio.DatagramProtocol):
            def connection_made(self, transport):
                self.transport = transport

            def datagram_received(self, data, addr):
                request = decode_message(data)
                server_received.append((request['tipo'], addr))
                body = {key: request['datos'][key] for key in
                        ('generador', 'nonce', 'manifiesto', 'secuencia')}
                reply = message(MSG_GENERATOR_HELLO_ACK, profile.session, version=profile.wire_version,
                    instancia='test-server', registro_restante=30, endpoint_observado=list(addr), **body)
                self.transport.sendto(encode_message(reply), addr)

        server, _ = await loop.create_datagram_endpoint(HelloServer, local_addr=(LOOPBACK, 0))
        self.addCleanup(server.close)
        peer = server.get_extra_info('sockname')
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.bind((LOOPBACK, 0))
        reserved = sock.getsockname()
        sock.connect(peer)
        transport, _ = await adopt_udp_socket(loop, lambda: control, sock)
        self.addAsyncCleanup(control.close)

        class ExplicitDestination:
            def sendto(self, data, addr=None):
                if addr != peer:
                    raise TypeError('WSASendTo requiere una dirección explícita')
                transport.sendto(data, addr)

            def close(self):
                transport.close()

        control.transport = ExplicitDestination()
        await control.hello()
        self.assertEqual(control.instance, 'test-server')
        self.assertEqual(control.observed_endpoint, list(reserved))
        self.assertEqual(server_received, [(MSG_GENERATOR_HELLO, reserved)])

    async def test_data_senders_use_the_connected_peer(self):
        client = SimulationClient(*PEER, session_id='native-test', num_clients=1, neighbors_per_group=1)
        transport = Mock()
        transport.get_extra_info.return_value = PEER
        client.transport, client.peer = transport, PEER
        registration = message(MSG_REGISTER, client.session_id, token=client.token,
            generador=client.generator_id, num_clientes=1, num_vecinos=1, total_iteraciones=5)
        self.assertTrue(client._send(registration))
        transport.sendto.assert_called_once_with(encode_message(registration), PEER)

        transport.reset_mock()
        shared = ClientSocket([client], client.session_id)
        shared.connection_made(transport)
        self.assertTrue(shared.emit(b'data'))
        transport.sendto.assert_called_once_with(b'data', PEER)


class ProcessMemoryTest(unittest.TestCase):
    def test_windows_peak_rss_passes_a_pointer_sized_handle(self):
        handle = (1 << (8 * ctypes.sizeof(ctypes.c_void_p))) - 1
        process = Mock(return_value=handle)
        calls = []

        def fill(handle_value, values, size):
            calls.append((handle_value, size, values.contents.cb))
            values.contents.peak = 4 * 1024**3 + 512 * 1024
            return 1

        def memory_call(*args):
            if memory.argtypes is None:
                raise ctypes.ArgumentError('argument 1: int too long to convert')
            native = ctypes.CFUNCTYPE(memory.restype, *memory.argtypes)(fill)
            return native(*args)

        memory = Mock(side_effect=memory_call)
        memory.argtypes = None
        dlls = SimpleNamespace(kernel32=SimpleNamespace(GetCurrentProcess=process),
                               psapi=SimpleNamespace(GetProcessMemoryInfo=memory))
        with patch('monitor.metrics.sys.platform', 'win32'), patch.object(ctypes, 'windll', dlls, create=True):
            rss = peak_rss_kib()
        self.assertEqual(process.argtypes, ())
        self.assertIs(process.restype, wintypes.HANDLE)
        self.assertIs(memory.argtypes[0], wintypes.HANDLE)
        self.assertEqual(ctypes.sizeof(memory.argtypes[2]), 4)
        self.assertEqual(ctypes.sizeof(memory.restype), 4)
        expected_size = 8 + 8 * ctypes.sizeof(ctypes.c_size_t)
        self.assertEqual(calls, [(handle, expected_size, expected_size)])
        self.assertEqual(rss, 4 * 1024**2 + 512)

    def test_windows_memory_api_error_is_an_unavailable_sample(self):
        dlls = SimpleNamespace(kernel32=SimpleNamespace(GetCurrentProcess=Mock(return_value=-1)),
            psapi=SimpleNamespace(GetProcessMemoryInfo=Mock(side_effect=ctypes.ArgumentError('sin RSS'))))
        with patch('monitor.metrics.sys.platform', 'win32'), patch.object(ctypes, 'windll', dlls, create=True):
            self.assertIsNone(peak_rss_kib())

    def test_native_peak_rss(self):
        self.assertGreater(peak_rss_kib(), 0)


class MonitorFailureTest(unittest.IsolatedAsyncioTestCase):
    async def test_final_monitor_cannot_hide_a_generator_exception(self):
        profile = make_plan(100, 50, 5, 'native-test', {'PC1': (50, 1), 'PC4': (50, 1)})
        spec = profile.generators[0]
        with TemporaryDirectory() as folder:
            result = Path(folder) / 'generator.json'
            generator = ClientGenerator(*PEER, profile.n, profile.v, profile.i, session_id=profile.session,
                generator_id=spec.id, local_clients=spec.clients, manifest=profile,
                observe=True, result_path=result, monitor_path=Path(folder) / 'monitor.json', **spec.load())
            with patch.object(generator, '_generate', AsyncMock(side_effect=TypeError('UDP primario'))), patch(
                    'monitor.metrics.peak_rss_kib', side_effect=ctypes.ArgumentError('fallo de RSS')), redirect_stderr(
                    StringIO()) as output:
                with self.assertRaisesRegex(TypeError, 'UDP primario'):
                    await generator.run()
            self.assertIn('fallo de RSS', output.getvalue())
            self.assertFalse(json.loads(result.read_text())['success'])
