import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from core.runtime import write_json
from monitor.gate import CampaignGate
from monitor.http import Broker, ServerFiles, handler, listen
from monitor.metrics import aggregate
from monitor.plan import make_plan, preflight, ranges_for, topology
from monitor.processes import ControlClient, Coordinator, stop_children
from monitor.report import exports
from monitor.terminal import live_lines, summary_lines, watch
from rac_monitor import preview

class Plans(unittest.TestCase):
    @staticmethod
    def fake_reservation(data, local, remote, interval, *, occupied_ports, excluded_ports):
        low, high = interval
        ports = (p for p in range(low, high+1) if p not in occupied_ports and p not in excluded_ports)
        return [SimpleNamespace(getsockname=lambda p=next(ports): (local, p), close=lambda: None)
                for _ in range(data+1)]

    def test_preflight_reserves_disjoint_endpoints_and_exclusion(self):
        m = make_plan(400, 50, 5, 'test', {'PC1': (100, 2), 'PC2': (300, 1)}, 20)
        rows = topology(m)['PC1']
        self.assertEqual(ranges_for(rows,42000,42099),
                         {'pc1-p1':(42000,42049),'pc1-p2':(42050,42099)})
        report = preflight(m,'PC1','127.0.0.1',8888,(42000,42199),(42000,))
        self.assertEqual(report['sockets'],22)
        self.assertEqual(report['excluded'],[42000,53195])

    def test_large_mac_plan_selects_wider_interval_without_changing_manifest(self):
        m = make_plan(200000, 50, 5, 'test', {'PC1': (150000, 4), 'PC2': (50000, 2)})
        digest = m.digest
        with patch('monitor.plan.sys.platform', 'darwin'), patch('monitor.plan.occupied_udp_ports', return_value={24000}), \
                patch('monitor.plan.reserve_udp_sockets', side_effect=self.fake_reservation):
            report = preflight(m, 'PC1', '127.0.0.1', 8888)
            with self.assertRaisesRegex(ValueError, '30000 sockets de datos, 4 de control y 512'):
                preflight(m, 'PC1', '127.0.0.1', 8888, (46000, 65023))
        with patch('monitor.plan.sys.platform', 'win32'), patch('monitor.plan.occupied_udp_ports', return_value=set()), \
                patch('monitor.plan.reserve_udp_sockets', side_effect=self.fake_reservation):
            windows = preflight(m, 'PC2', '127.0.0.1', 8888)
        self.assertEqual(windows['port_capacity']['range'], (46000, 65023))
        self.assertEqual(windows['sockets'], 10002)
        self.assertEqual(m.digest, digest)
        self.assertEqual(report['manifest_sha256'], digest)
        self.assertEqual(report['port_capacity']['range'], (24000, 65023))
        self.assertEqual(report['clients'], 150000)
        self.assertEqual(report['sockets'], 30004)
        self.assertEqual(report['port_capacity']['inventory_free'], 41022)
        processes = list(report['generators'].values())
        self.assertEqual([g['data_sockets'] for g in processes], [7500]*4)
        self.assertEqual([g['control_sockets'] for g in processes], [1]*4)
        self.assertTrue(all(left['ports'][1] < right['ports'][0] for left, right in zip(processes, processes[1:])))

    def test_preflight_adjusts_partition_around_occupied_ports(self):
        m = make_plan(40, 5, 1, 'test', {'PC1': (40, 2)})
        with patch('monitor.plan.occupied_udp_ports', return_value=set(range(42000, 42004))), \
                patch('monitor.plan.reserve_udp_sockets', side_effect=self.fake_reservation):
            result = preflight(m, 'PC1', '127.0.0.1', 8888, (42000, 42013))
        self.assertEqual(result['sockets'], 10)
        self.assertTrue(result['port_capacity']['explicit'])
        self.assertEqual([g['ports'] for g in result['generators'].values()], [(42000, 42008), (42009, 42013)])

    def test_aggregation_recomputes_weighted_rtt_and_keeps_pending(self):
        rows = [dict(assigned=50,complete=5,ack=245,histogram={'100':5},rtt_sum=50),
                dict(assigned=50,complete=20,ack=980,histogram={'200':20},rtt_sum=400)]
        grouped = aggregate(rows,100,50,5)
        self.assertEqual(grouped['rtt']['mean_ms'],18.)
        self.assertEqual(grouped['rtt']['p95_ms'],20.)
        self.assertIsNone(grouped['rtt']['p99_ms'])
        self.assertEqual(grouped['ack_pending'],23275)


class HTTPTests(unittest.TestCase):
    def test_readiness_distinguishes_waiting_from_unreadable_or_wrong_manifest(self):
        manifest = make_plan(10, 5, 1, 'test', {'PC1': (10, 1)}, 20)
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d)
            files = ServerFiles(folder, manifest)
            self.assertFalse(files.get()['ready'])
            self.assertNotIn('error', files.get())
            with patch.object(Path, 'read_bytes', side_effect=PermissionError('permiso denegado')):
                state = files.get()
                self.assertFalse(state['ready'])
                self.assertIn('permiso denegado', state['error'])
            write_json(folder/'ready.json', dict(session=manifest.session, instance='w', manifest_sha256='wrong'))
            state = files.get()
            self.assertFalse(state['ready'])
            self.assertIn('SHA-256', state['error'])

    def test_final_report_only_idempotent_and_reconciled(self):
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d)
            gate = CampaignGate('test', 10, 5, 1, 1, 4, 8888, 20)
            broker = None
            with listen('127.0.0.1', 0, handler(gate, lambda: broker)) as server:
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    client = ControlClient('127.0.0.1', server.server_port, 'a'*43, '127.0.0.1')
                    wrong = ControlClient('127.0.0.1', server.server_port, 'b'*43, '127.0.0.1')
                    with self.assertRaisesRegex(ValueError, 'no admitido'):
                        wrong.exchange('/api/status')
                    join = dict(clients=10, processes=1)
                    first = client.exchange('/api/join', join)
                    client.exchange('/api/join', dict(join, digest=first['digest']))
                    m = gate.claim_start()
                    write_json(folder/'ready.json', dict(instance='w', workers=4,
                        manifest_sha256=m.digest, session=m.session, port=8888))
                    broker = Broker(folder, m)
                    coord = Coordinator(m, 'PC1', folder, client, {}, 60)
                    row = dict(id='pc1-p1', instance='w', assigned=10, registered=10, started=10,
                        complete=10, ack=40, metrics=10, final=True, strict=True, administrative=True,
                        histogram={'100':10}, rtt_sum=100., exit_code=0)
                    payload = dict(session=m.session, digest=m.digest, pc='PC1', processes=[row])
                    with self.assertRaisesRegex(ValueError, 'no admitido'):
                        wrong.exchange('/api/publish', payload)
                    with self.assertRaisesRegex(ValueError, 'parcial'):
                        client.exchange('/api/publish', dict(payload, processes=[dict(row, final=False)]))
                    coord.sync_final([row])
                    self.assertTrue(coord.published)
                    self.assertFalse(coord.upstream['global_data']['final'])
                    self.assertIsNone(coord.upstream['global_data']['ack'])
                    client.exchange('/api/publish', payload)
                    with self.assertRaisesRegex(ValueError, 'no puede cambiar'):
                        client.exchange('/api/publish', dict(payload, processes=[dict(row, retries=1)]))
                    write_json(folder/'server.json', dict(session=m.session, instance='w',
                        registration=dict(confirmed_clients=10), started_clients=10, completed_clients=10,
                        completed_iterations=10, expired_iterations=0, ack_unique=40, missing_acks=0,
                        groups_finished=2, group_done_acks=10, administrative_complete=True,
                        simulation_complete=True))
                    coord.sync_final([row])
                    self.assertTrue(coord.upstream['global_data']['strict'])
                    self.assertEqual(coord.upstream['global_data']['ack'], 40)
                    self.assertTrue((folder/'monitor/PC1.json').is_file())
                finally:
                    server.shutdown()
                    thread.join()

    def test_failed_publication_can_retry_at_close(self):
        manifest = make_plan(10, 5, 1, 'test', {'PC1': (10, 1)})
        client = SimpleNamespace(exchange=None)
        calls = []

        def exchange(path, payload=None):
            calls.append(path)
            if len(calls) == 1:
                raise OSError('se perdió la respuesta')
            return dict(digest=manifest.digest)

        client.exchange = exchange
        coord = Coordinator(manifest, 'PC1', Path('.'), client, {}, 60)
        coord.sync_final([])
        self.assertFalse(coord.published)
        coord.sync_final([])
        self.assertTrue(coord.published)
        coord.sync_final([])
        self.assertEqual(calls, ['/api/publish', '/api/publish', '/api/status', '/api/status'])

    def test_stop_children_reaps_every_process(self):
        children = [subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)'])
                    for _ in range(2)]
        stop_children(children,timeout=2)
        self.assertTrue(all(child.poll() is not None for child in children))


class TerminalTests(unittest.TestCase):
    def test_preview_separates_local_global_and_individual_processes(self):
        live = '\n'.join(live_lines(preview(), 79))
        self.assertIn('Datos sintéticos', live)
        self.assertIn('LOCAL · PC1', live)
        self.assertIn('Clientes 40.000', live)
        self.assertIn('GLOBAL · DATA', live)
        self.assertIn('Clientes 160.000', live)
        self.assertEqual(sum('20.000' in line for line in live.splitlines() if line.startswith('pc1-')), 2)
        self.assertIn('RTT medio / p95 / p99', live)

    def test_interrupt_restores_the_terminal(self):
        class Terminal(io.StringIO):
            def isatty(self):
                return True

        stream = Terminal()
        runner = SimpleNamespace(snapshot=preview, started=time.monotonic(), done=threading.Event())
        with patch.dict(os.environ, TERM='xterm'), patch('monitor.terminal.sys.platform', 'linux'), \
                patch('monitor.terminal.time.sleep', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                watch(runner, stream=stream)
        self.assertIn('\x1b[?1049h', stream.getvalue())
        self.assertTrue(stream.getvalue().endswith('\x1b[?25h\x1b[?1049l\n'))

    def test_summary_uses_terminal_or_export_without_network(self):
        snapshot = dict(session='=formula', pc='PC1', local=dict(assigned=200, registered=200,
                        started=200, complete=999, expected=1000, expired=1, strict=False))
        self.assertEqual(json.loads(exports(snapshot,'json'))['local']['complete'],999)
        self.assertIn("'=formula",exports(snapshot,'csv'))
        self.assertNotIn('<script>',exports(dict(snapshot,pc='<script>'),'html'))
        summary = '\n'.join(summary_lines(snapshot, 79))
        self.assertIn('Clientes asignados', summary)
        self.assertIn('999 / 1.000', summary)
        self.assertIn('GLOBAL · Informe global disponible al cierre', summary)
        self.assertIn('No', next(row for row in summary.splitlines() if 'Certificado estricto' in row))
