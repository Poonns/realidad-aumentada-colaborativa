"""Contrato LAN y recuperación con el servidor real por UDP de loopback Linux."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import threading
import unittest
from unittest.mock import patch
from unittest.mock import Mock

import lab
import lan
from core.distributed_config import RunManifest, make_manifest
from core.lan_runtime import keep_client_endpoints
from core.parallel_runtime import runtime_probe
from core.position_recording import read_rows
from core.protocol import (MSG_ACK, MSG_GENERATOR_DONE_ACK, MSG_GENERATOR_HELLO_ACK,
    MSG_GROUP_DONE, MSG_METRICS_ACK, MSG_POSITION, MSG_REGISTER, MSG_REGISTER_ACK,
    MSG_RUN_STATUS_ACK, MSG_START, decode_json, decode_message)
from core.runtime import RetryPolicy, write_json
from run_clients import ClientGenerator
from server_parallel import ParallelServer, Worker


def put(path, value):
    write_json(path, value)


class ManifestTest(unittest.TestCase):
    def test_optional_generator_receive_buffer_does_not_change_server_or_manifest(self):
        manifest = make_manifest(100, 2, 'buffer', neighbors=100,
                                 client_mode='multiplexed', clients_per_socket=5)
        directory = Path('/caso')
        baseline = lab.compose_document(directory, manifest, 's', 'g')['services']
        tuned = lab.compose_document(directory, manifest, 's', 'g',
                                     generator_receive_buffer=524288)['services']
        self.assertEqual(baseline['server']['command'], tuned['server']['command'])
        for name in ('g1', 'g2'):
            self.assertNotIn('--receive-buffer', baseline[name]['command'])
            self.assertEqual(tuned[name]['command'][-2:], ['--receive-buffer', '524288'])
        self.assertNotIn('generator_receive_buffer', manifest.document)
        with self.assertRaisesRegex(ValueError, 'mínimo 4096'):
            lab.compose_document(directory, manifest, 's', 'g', generator_receive_buffer=512)

    def test_counts_and_local_rates(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'plan.json'
            rc = lan.main(['manifest', '--clients', '100', '--counts', '73', '27', '--out', str(path)])
            manifest = RunManifest.read(path)
            self.assertEqual(rc, 0)
            self.assertEqual([spec.clients for spec in manifest.generators], [73, 27])
            self.assertEqual(sum(spec.load()['position_window'] for spec in manifest.generators), 64)
            self.assertAlmostEqual(sum(spec.load()['request_rate'] for spec in manifest.generators), 32000)
            self.assertEqual(lan.main(['manifest', '--clients', '100', '--counts', '73', '26',
                '--out', str(Path(tmp)/'incorrecto.json')]), 1)

    def test_missing_reports_are_incomplete(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            put(root/'manifest.json', make_manifest(100,2).document)
            report = lan.summarize(root)
            self.assertFalse(report['valid'])
            self.assertEqual(report['status'], 'INCOMPLETA')
            self.assertEqual(len(report['errors']), 3)

    def test_latency_missing_or_invalid(self):
        errors = []
        self.assertEqual(lan.sample_rows({'latency_samples_ms': [True, 2]}, 2, errors, 'g1'), [])
        self.assertTrue(errors)


class KeepaliveTest(unittest.IsolatedAsyncioTestCase):
    async def test_only_idle_registered_endpoints_are_renewed(self):
        class Client:
            def __init__(self, cid):
                self.client_id = cid
                self.stats = Mock(datagrams_sent=1 if cid else 0)
                self.error = None
                self.closed_event = asyncio.Event()
                self.session_id = 'test'
                self.token = f'token{cid}'
                self.generator_id = 'g1'
                self.num_clients = 25
                self.num_neighbors = 25
                self.total_iterations = 5
                self.messages = []

            def _send(self, msg):
                self.stats.datagrams_sent += 1
                self.messages.append(msg)

        active, unopened, closed = Client(1), Client(0), Client(2)
        closed.closed_event.set()
        limiter = Mock()
        async def acquire():
            return None
        limiter.acquire = acquire
        task = asyncio.create_task(keep_client_endpoints([active, unopened, closed], .03, limiter))
        try:
            await asyncio.sleep(.08)
            self.assertTrue(active.messages)
            self.assertTrue(all(msg['tipo']==MSG_REGISTER and msg['datos']['token']=='token1'
                                for msg in active.messages))
            self.assertFalse(unopened.messages or closed.messages)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


BATCH_DATAGRAM = 'lote_udp'


class FaultTransport:
    def __init__(self, underlying, pending, lock, duplicate=None):
        self.underlying, self.pending, self.lock = underlying, pending, lock
        self.duplicate = set() if duplicate is None else duplicate

    def sendto(self, data, addr=None):
        msg = decode_json(data)
        kinds = {BATCH_DATAGRAM, *(row['tipo'] for row in msg['lote'])} if 'lote' in msg else {msg['tipo']}
        with self.lock:
            if not self.pending.isdisjoint(kinds):
                self.pending.difference_update(kinds)
                return
            duplicate = not self.duplicate.isdisjoint(kinds)
            self.duplicate.difference_update(kinds)
        self.underlying.sendto(data, addr)
        if duplicate:
            self.underlying.sendto(data, addr)

    def __getattr__(self, name):
        return getattr(self.underlying, name)


@unittest.skipUnless(sys.platform=='linux' and not runtime_probe()['gil_enabled'],
                     'requiere runtime Linux de servidor sin GIL')
class UdpIntegrationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.manifest = make_manifest(10, 2, 'pruebas-lan', neighbors=5, iterations=2,
            request_rate=4000, registration_rate=4000, retry_rate=1000)
        self.policy = RetryPolicy(.06, .2, 8, 0)
        self.lock = threading.Lock()
        put(self.root/'manifest.json', self.manifest.document)
        put(self.root/'config.json', {'workers': 6})

    @contextmanager
    def server(self, deadline, pending, duplicate=None, *, trace_selection=None):
        m = self.manifest
        server = ParallelServer(workers=6, host='127.0.0.1', port=0, lan=True, manifest=m,
            num_clients=m.n, neighbors_per_group=m.v, total_iterations=m.i, session_id=m.session,
            deadline=deadline, policy=self.policy, terminal_linger=.4,
            architecture=getattr(self, 'architecture', 'reuseport'),
            trace_udp=getattr(self, 'trace_udp', False), w0_helpers=getattr(self, 'w0_helpers', 0),
            trace_paths=bool(trace_selection), trace_selection=trace_selection,
            result_path=self.root/'server/server.json', transport_wrapper=lambda i, t:
                FaultTransport(t, pending, self.lock, duplicate))
        thread = threading.Thread(target=server.run)
        thread.start()
        try:
            self.assertTrue(server.bound.wait(2))
            yield server, thread
        finally:
            if thread.is_alive():
                server.request_stop()
                thread.join(4)
            self.assertFalse(thread.is_alive())

    def generator(self, server, role, pending=None, keepalive=0):
        m = self.manifest
        spec = m.generator(role)
        return ClientGenerator('127.0.0.1', server.address[1], m.n, m.v, m.i,
            session_id=m.session, generator_id=role, manifest=m, local_clients=spec.clients,
            policy=self.policy, deadline=3, timeout=3, export_samples=True, lan=True,
            nat_keepalive=keepalive, result_path=self.root/role/'generator.json',
            control_wrapper=lambda t: FaultTransport(t, pending or set(), self.lock), **spec.load())

    async def run_generators(self, lost, deadline=4, duplicate=None, generator_options=()):
        manifest_path = str(self.root/'manifest.json')
        generator_path = str(Path(lan.__file__).with_name('run_clients.py'))
        with self.server(deadline+3, lost, duplicate) as (server, thread):
            children = []
            try:
                for spec in self.manifest.generators:
                    name = spec.id
                    child = await asyncio.create_subprocess_exec(sys.executable, '-B', generator_path,
                        '--host', '127.0.0.1', '--port', str(server.address[1]), '--manifest', manifest_path,
                        '--generator-id', name, '--completion-mode', 'remote', '--nat-keepalive', '.1',
                        '--deadline', str(deadline), '--timeout', str(deadline), '--rto', str(self.policy.timeout),
                        '--max-rto', str(self.policy.max_timeout), '--jitter', '0',
                        '--lan', '--export-samples', '--benchmark', *generator_options,
                        '--result', str(self.root/name/'generator.json'), stdout=asyncio.subprocess.PIPE)
                    children.append(child)
                for child in children:
                    stdout, _ = await asyncio.wait_for(child.communicate(), deadline+2)
                    self.assertEqual(child.returncode, 0, stdout.decode())
            finally:
                for child in children:
                    if child.returncode is None:
                        child.terminate()
                        await child.wait()
            thread.join(2)
            self.assertFalse(lost)
        return lan.summarize(self.root)

    async def test_control_loss_and_end_to_end_integrity(self):
        lost = {MSG_GENERATOR_HELLO_ACK, MSG_REGISTER_ACK, MSG_START, MSG_ACK,
                MSG_POSITION, MSG_METRICS_ACK, MSG_GROUP_DONE, MSG_RUN_STATUS_ACK,
                MSG_GENERATOR_DONE_ACK}
        report = await self.run_generators(lost)
        self.assertTrue(report['valid'], report['errors'])
        self.assertEqual(report['rtt_global']['samples'], 20)
        self.assertEqual(sum(g['ack_unique'] for g in report['generators'].values()), 80)
        self.assertEqual(sum(g['metrics_confirmed'] for g in report['generators'].values()), 10)
        self.assertEqual(report['endpoint_pairs_checked'], 10)
        self.assertTrue(all(row['reuseport_enabled'] for row in report['workers']))
        self.assertGreater(sum(g['retransmissions'] for g in report['generators'].values()), 0)
        # Un informe incompleto o mezclado no hereda el éxito del servidor.
        path = self.root/'g1/generator.json'
        g1 = lan.read(path)
        g1['counters']['ack_unique'] -= 1
        put(path, g1)
        self.assertFalse(lan.summarize(self.root)['valid'])

    async def test_multiplexed_groups_50_then_100_with_loss_and_duplicates(self):
        self.policy = RetryPolicy(.2, 1, 8, 0)
        root = self.root
        for v in (50, 100):
            with self.subTest(v=v):
                self.root = root/f'v{v}'
                self.manifest = make_manifest(v, 2, f'multiplex-v{v}', neighbors=v, iterations=5,
                    client_mode='multiplexed', clients_per_socket=5,
                    request_rate=32000, registration_rate=2000, retry_rate=100)
                put(self.root/'manifest.json', self.manifest.document)
                put(self.root/'config.json', {'workers': 6})
                drops = {MSG_REGISTER_ACK, MSG_START, MSG_POSITION, MSG_ACK, MSG_METRICS_ACK}
                duplicates = {MSG_POSITION, MSG_ACK, MSG_GROUP_DONE}
                report = await self.run_generators(drops, deadline=22, duplicate=duplicates,
                    generator_options=('--receive-buffer', '524288'))
                self.assertTrue(report['valid'], report['errors'])
                self.assertFalse(duplicates)
                self.assertEqual(report['registered_clients'], v)
                self.assertEqual(report['completed_iterations'], 5*v)
                self.assertEqual(report['expected_acks_per_client'], 5*(v-1))
                self.assertEqual(report['ack_unique'], 5*v*(v-1))
                self.assertEqual(report['metrics_confirmed'], v)
                self.assertEqual(report['mixed_groups'], 1)
                self.assertEqual(report['mixed_socket_groups'], 1)
                self.assertEqual(report['physical_client_endpoints'], v//5)
                self.assertGreater(sum(row['duplicates']['ack_duplicates']
                                       for row in report['generators'].values()), 0)
                self.assertGreater(sum(row['duplicates']['position_duplicates']
                                       for row in report['generators'].values()), 0)
                self.assertGreater(sum(row['retransmissions'] for row in report['generators'].values()), 0)

    async def test_batched_groups_with_physical_loss_and_duplicate(self):
        self.policy = RetryPolicy(.2, 1, 8, 0)
        root = self.root
        for v in (50, 100):
            with self.subTest(v=v):
                self.root = root/f'batched-v{v}'
                self.manifest = make_manifest(v, 2, f'batched-v{v}', neighbors=v, iterations=5,
                    client_mode='multiplexed-batched', clients_per_socket=5,
                    request_rate=32000, registration_rate=2000, retry_rate=100)
                put(self.root/'manifest.json', self.manifest.document)
                put(self.root/'config.json', {'workers': 6})
                drops = {BATCH_DATAGRAM, MSG_REGISTER_ACK, MSG_START, MSG_METRICS_ACK}
                duplicates = {BATCH_DATAGRAM, MSG_ACK, MSG_GROUP_DONE}
                report = await self.run_generators(drops, deadline=22, duplicate=duplicates,
                    generator_options=('--receive-buffer', '524288'))
                self.assertTrue(report['valid'], report['errors'])
                self.assertFalse(duplicates)
                self.assertEqual(report['registered_clients'], v)
                self.assertEqual(report['completed_iterations'], 5*v)
                self.assertEqual(report['ack_unique'], 5*v*(v-1))
                self.assertEqual(report['metrics_confirmed'], v)
                self.assertEqual(report['mixed_groups'], 1)
                self.assertEqual(report['mixed_socket_groups'], 1)
                self.assertEqual(report['physical_client_endpoints'], v//5)
                self.assertGreater(report['udp_batch']['server']['batches_tx'], 0)
                self.assertGreater(report['udp_batch']['generators']['batches_rx'], 0)
                self.assertGreater(report['udp_batch']['generators']['batches_tx'], 0)
                self.assertGreater(report['udp_batch']['server']['batches_rx'], 0)
                self.assertGreater(sum(row['duplicates']['ack_duplicates']
                                       for row in report['generators'].values()), 0)
                self.assertGreater(sum(row['retransmissions'] for row in report['generators'].values()), 0)

    async def test_dedicated_control_and_explicit_dispatch_keep_socket_and_arq(self):
        root = self.root
        self.policy = RetryPolicy(.2, 1, 8, 0)
        for model in ('separated', 'balanced', 'assist'):
            with self.subTest(model=model):
                self.architecture = model
                self.root = root/model
                self.manifest = make_manifest(50, 2, 'test-'+model, neighbors=50, iterations=5,
                    client_mode='multiplexed-batched', clients_per_socket=5,
                    request_rate=32000, registration_rate=2000, retry_rate=100)
                put(self.root/'manifest.json', self.manifest.document)
                put(self.root/'config.json', {'workers': 6})
                report = await self.run_generators({MSG_START, MSG_ACK, MSG_METRICS_ACK, BATCH_DATAGRAM},
                    deadline=22, duplicate={MSG_POSITION, MSG_GROUP_DONE},
                    generator_options=('--receive-buffer', '524288'))
                self.assertTrue(report['valid'], report['errors'])
                self.assertEqual(report['ack_unique'], 12250)
                result = lan.read(self.root/'server/server.json')
                c = result['coordinator']
                self.assertEqual(c['data_received'], 0)
                self.assertEqual(c['socket_inode'], result['workers'][0]['socket_inode'])
                self.assertNotIn(c['native_thread_id'], {w['native_thread_id'] for w in result['workers']})
                if model == 'balanced':
                    self.assertGreater(sum(w['dispatch_queue']['external'] for w in result['workers']), 0)
                    self.assertTrue(all(w['dispatch_queue']['peak'] <= 128 for w in result['workers']))

    async def test_w0_helpers_keep_arq_and_certified_shutdown(self):
        root = self.root
        self.policy = RetryPolicy(.2, 1, 8, 0)
        self.trace_udp = True
        for count in (1, 2):
            with self.subTest(helpers=count):
                self.w0_helpers = count
                self.root = root/str(count)
                self.manifest = make_manifest(100, 2, 'test-helpers-'+str(count), neighbors=50, iterations=5,
                    client_mode='multiplexed-batched', clients_per_socket=5,
                    request_rate=32000, registration_rate=2000, retry_rate=100)
                put(self.root/'manifest.json', self.manifest.document)
                put(self.root/'config.json', {'workers': 6})
                with patch.object(Worker, 'HELPER_UTILIZATION', 0.):
                    report = await self.run_generators({MSG_START, MSG_ACK, MSG_METRICS_ACK, BATCH_DATAGRAM},
                        deadline=22, duplicate={MSG_POSITION, MSG_GROUP_DONE},
                        generator_options=('--receive-buffer', '524288', '--trace-udp'))
                self.assertTrue(report['valid'], report['errors'])
                self.assertEqual(report['ack_unique'], 24500)
                result = lan.read(self.root/'server/server.json')
                helpers = result['workers'][0]['position_helpers']
                tids = {worker['native_thread_id'] for worker in result['workers']}
                self.assertEqual(len(helpers), count)
                self.assertEqual(len({row['tid'] for row in helpers} - tids), count)
                self.assertTrue(all(row['sent'] > 0 and row['unsent'] == 0 for row in helpers))
                self.assertTrue(all(row['peak'] <= 32 for row in helpers))
                self.assertTrue(result['udp_drop_trace']['early'])
                self.assertEqual(set(result['distributed']['hello_received_at']), {'g1','g2'})
                self.assertTrue(all(lan.read(self.root/name/'generator.json')['udp_first_events']['normal_ack_sent']
                                    for name in ('g1','g2')))

    async def test_expired_position_advances_and_closes_without_integrity_certificate(self):
        generator_script = """
from functools import partial
import run_clients
from core.client import SimulationClient

class OneLoss(SimulationClient):
    def _ack(self, msg):
        if self.client_id == 1 and msg['origen'] == 2 and msg['datos']['iteracion'] == 1:
            return
        super()._ack(msg)

run_clients.ClientGenerator = partial(run_clients.ClientGenerator, client_factory=OneLoss)
raise SystemExit(run_clients.main())
"""

        for v, iterations in ((50, 2), (100, 2), (50, 1)):
            with self.subTest(v=v, iterations=iterations):
                self.manifest = make_manifest(v, 1, f'expiry-v{v}-i{iterations}', neighbors=v, iterations=iterations,
                    request_rate=4000, registration_rate=500, retry_rate=1000, clients_per_socket=5,
                    position_window=4,
                    client_mode='multiplexed-batched', position_expiry=True)
                put(self.root/'manifest.json',self.manifest.document)
                selection = dict(groups=[], clients=[1], limit=20_000, seconds=10)
                with self.server(17, set(), trace_selection=selection) as (server, thread):
                    child = await asyncio.create_subprocess_exec(
                        sys.executable, '-B', '-c', generator_script,
                        '--host', '127.0.0.1', '--port', str(server.address[1]),
                        '--manifest', str(self.root/'manifest.json'), '--generator-id', 'g1',
                        '--completion-mode', 'remote', '--deadline', '14', '--timeout', '3',
                        '--lan', '--export-samples', '--benchmark', '--record-positions',
                        '--trace-paths', '--trace-client', '1', '--trace-seconds', '10',
                        '--result', str(self.root/'g1/generator.json'),
                        cwd=Path(lan.__file__).parent, stdout=asyncio.subprocess.PIPE)
                    try:
                        stdout, _ = await asyncio.wait_for(child.communicate(), 15)
                        self.assertEqual(child.returncode, 0, stdout.decode())
                    finally:
                        if child.returncode is None:
                            child.terminate()
                            await child.wait()
                    thread.join(2)
                g = lan.read(self.root/'g1/generator.json')
                self.assertTrue(g['server_close_validated'], g['error'])
                self.assertFalse(g['server_certificate_validated'])
                report=lan.summarize(self.root)
                self.assertTrue(report['administrative_complete'],report['errors'])
                self.assertFalse(report['valid'])
                self.assertEqual(report['expired_iterations'],1)
                self.assertEqual(report['completed_iterations'], iterations*v-1)
                self.assertEqual(report['ack_unique'], iterations*v*(v-1)-1)
                self.assertEqual(report['missing_acks'],1)
                self.assertEqual(report['acks_missing_at_expiry'],1)
                self.assertGreaterEqual(report['position_retransmissions'], 1)
                self.assertLessEqual(report['position_retransmissions'], report['position_timeouts'])
                self.assertEqual(g['expired_positions'], [dict(client=1, iteration=1,
                    missing_ack_mask='0x2', received_acks=v-2, missing_acks=1)])
                self.assertEqual(report['rtt_global']['samples'], iterations*v-1)
                self.assertGreater(report['ack_coverage_percent'],report['iteration_completion_percent'])
                self.assertEqual(report['group_done_acks'],v)
                recording = g['position_recording']
                self.assertEqual((recording['rows'], recording['dropped_rows']), (v * iterations, 0))
                rows = list(read_rows(self.root/'g1', recording))
                expired = [row for row in rows if row['state'] == 'expirada']
                self.assertEqual(len(expired), 1)
                position = expired[0]
                self.assertEqual((position['client'], position['iteration'], position['missing_ack_mask']), (1, 1, '0x2'))
                self.assertGreaterEqual(position['end_ns'] - position['sent_ns'], 5_000_000_000)
                self.assertGreaterEqual(position['retry_ns'] - position['sent_ns'], 2_500_000_000)
                trace = lan.read(self.root/'g1/ruta-generador.json')
                accepted = {row[3] for row in trace['messages'] if row[0] == 'accept' and row[5] == 1}
                self.assertEqual(accepted, set(range(3, v+1)))
                neighbor = [row for row in trace['messages']
                            if row[0] == 'generate' and row[2] == MSG_ACK and row[3:6] == [2, 1, 1]]
                self.assertTrue(neighbor)
                self.assertTrue(any(row[1] >= position['sent_ns'] + 2_500_000_000 for row in neighbor))
                self.assertEqual((trace['logical_cap'], trace['outside_window']), (0, 0))
                server_rows = [row for path in (self.root/'server').glob('ruta-worker-*.json')
                               for row in lan.read(path)['messages']]
                self.assertTrue(any(row[0] == 'offer' and row[2] == MSG_ACK and row[3:6] == [2, 1, 1]
                                    for row in server_rows))

    async def test_causal_trace_follows_selected_positions_and_individual_metrics(self):
        m = self.manifest = make_manifest(20, 2, 'causal-v2', neighbors=5, iterations=3,
            request_rate=4000, registration_rate=4000, retry_rate=1000,
            clients_per_socket=5, position_window=4, client_mode='multiplexed-batched', position_expiry=True)
        put(self.root/'manifest.json', m.document)
        selection = dict(groups=[1, 4], clients=[], limit=2000, seconds=.001, causal=True)
        with self.server(10, set(), trace_selection=selection) as (server, thread):
            cfg = ('--lan', '--completion-mode', 'remote', '--deadline', '8', '--timeout', '6', '--record-positions', '--export-samples',
                   '--trace-paths', '--trace-causal', '--trace-events', '2000', '--trace-seconds', '.001',
                   '--trace-group', '1', '--trace-group', '4')
            processes = await asyncio.gather(*(asyncio.create_subprocess_exec(
                sys.executable, '-B', str(Path(lan.__file__).with_name('run_clients.py')),
                '--host', '127.0.0.1', '--port', str(server.address[1]), '--manifest', str(self.root/'manifest.json'),
                '--generator-id', name, '--result', str(self.root/name/'generator.json'), *cfg,
                stdout=asyncio.subprocess.PIPE) for name in ('g1', 'g2')))
            try:
                for process in processes:
                    stdout, _ = await asyncio.wait_for(process.communicate(), 10)
                    self.assertEqual(process.returncode, 0, stdout.decode())
                thread.join(2)
            finally:
                for process in processes:
                    if process.returncode is None:
                        process.terminate()
                        await process.wait()
        summary = lan.summarize(self.root)
        self.assertTrue(summary['valid'], summary['errors'])
        self.assertEqual((summary['completed_iterations'], summary['ack_unique']), (60, 240))
        reports = {path: lan.read(path) for path in self.root.glob('*/*ruta*.json')}
        writers = {path.parent.name: report for path, report in reports.items() if path.parent.name != 'server'}
        self.assertEqual(set(writers), {'g1', 'g2'})
        plan = writers['g1']['operations']
        self.assertTrue(all(report['operations'] == plan for report in reports.values()))
        closures = [row for report in writers.values() for row in report['settlements']]
        self.assertEqual(sorted([row[0], row[2]] for row in closures), plan)
        server_metrics = {row[3] for path, report in reports.items() if path.parent.name == 'server'
                          for row in report['metrics'] if row[0] == 'receive'}
        sends = {row[3]: row[1] for report in writers.values() for row in report['metrics'] if row[0] == 'send'}
        self.assertEqual(set(sends), {client for client, _ in plan})
        self.assertEqual(set(sends), server_metrics)
        self.assertTrue(all(sends[row[0]] >= row[3] for row in closures))
        all_events = [row for report in reports.values() for row in report['messages']]
        for client, group, iteration, end, sent, state, mask in closures:
            self.assertEqual((state, mask), ('completa', '0x0'))
            accepted = [row for row in all_events if row[0] == 'accept' and row[4:6] == [client, iteration]]
            peers = set(range((group-1)*m.v+1, group*m.v+1)) - {client}
            self.assertEqual({row[3] for row in accepted}, peers)
            self.assertEqual(len(accepted), m.v - 1)
            self.assertEqual(max(row[1] for row in accepted), end)
            self.assertGreater(end, sent)
            offers = [row for row in all_events if row[0] == 'offer' and row[2] == MSG_POSITION
                      and row[3] == client and row[5] == iteration]
            self.assertEqual({row[4] for row in offers}, peers)

    async def test_five_lab_identities_with_unequal_quotas_close_the_same_run(self):
        from monitor.plan import make_plan, topology
        m = self.manifest = make_plan(100, 50, 2, 'cinco-equipos-prueba', {
            'PC1': (25, 2), 'PC2': (20, 1), 'PC3': (20, 2), 'PC4': (20, 1), 'PC5': (15, 1),
        })
        put(self.root/'manifest.json', m.document)
        self.assertEqual(len(topology(m)), 5)
        report = await self.run_generators(set(), deadline=10)
        self.assertTrue(report['valid'], report['errors'])
        self.assertEqual((report['completed_iterations'], report['ack_unique'], report['group_done_acks']),
                         (200, 9800, 100))

    async def test_missing_generator_never_starts_workers(self):
        with self.server(.7, set()) as (server, thread):
            first = self.generator(server, 'g1')
            task = asyncio.create_task(first.run())
            await asyncio.to_thread(thread.join, 2)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertFalse(server.result['simulation_complete'])
        self.assertEqual(server.result['lan_generators']['g2']['state'], 'ausente')
        self.assertEqual(server.result['started_clients'], 0)
        self.assertFalse(lan.summarize(self.root)['valid'])

    async def test_disconnected_generator_is_incomplete(self):
        with self.server(.8, set()) as (server, thread):
            g1, g2 = (self.generator(server, name) for name in ('g1', 'g2'))
            # Cortar tras activar los workers y antes de que g2 envíe sus posiciones.
            original = g2.client_factory
            class CutAfterRegistration(original):
                async def run(self, keep_open=False):
                    async def stop_before_position(_):
                        await asyncio.sleep(10)
                    self.before_position = stop_before_position
                    return await super().run(keep_open)
            g2.client_factory = CutAfterRegistration
            tasks = [asyncio.create_task(g.run()) for g in (g1, g2)]
            try:
                until = asyncio.get_running_loop().time()+.6
                while not server.activated.is_set() and asyncio.get_running_loop().time()<until:
                    await asyncio.sleep(.005)
                self.assertTrue(server.activated.is_set())
                tasks[1].cancel()
                await asyncio.to_thread(thread.join, 2)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        self.assertFalse(server.result['simulation_complete'])
        self.assertEqual(server.result['lan_generators']['g2']['state'], 'cierre_pendiente')
        self.assertFalse(lan.summarize(self.root)['valid'])


if __name__ == '__main__':
    unittest.main()
