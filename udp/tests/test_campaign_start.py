import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from core.parallel_runtime import runtime_probe
from monitor.campaign import run_server
from monitor.config import ROOT
from monitor.gate import CampaignGate, LEASE_SECONDS
from monitor.plan import GLOBAL_LOAD, make_plan, topology
from monitor.processes import ControlClient, stop_children


class CampaignPlanTest(unittest.TestCase):
    def test_variable_n_v_i_and_budgets(self):
        for n, v, i, capacity in (
                (15, 3, 2, {'PC1': (15, 2)}),
                (120, 6, 3, {'PC1': (30, 1), 'PC2': (45, 2), 'PC3': (45, 3)}),
                (130000, 50, 5, {f'PC{j}': (32500, 2) for j in range(1, 5)}),
                (160000, 50, 5, {'PC1': (80000, 4), 'PC2': (80000, 4)})):
            with self.subTest(n=n, v=v, i=i, capacity=capacity):
                plan = make_plan(n, v, i, 'test', capacity)
                self.assertEqual((plan.n, plan.v, plan.i), (n, v, i))
                self.assertEqual(plan.clients_per_socket, 5)
                self.assertTrue(plan.position_expiry)
                self.assertEqual(plan.document['load'], GLOBAL_LOAD)
                for pc, rows in topology(plan).items():
                    self.assertEqual((sum(spec.clients for spec in rows), len(rows)), capacity[pc])
                for key, limit in GLOBAL_LOAD.items():
                    self.assertAlmostEqual(sum(spec.load()[key] for spec in plan.generators), limit)
                if n >= 130000:
                    self.assertEqual([spec.load()['position_window'] for spec in plan.generators], [8]*8)
                    self.assertEqual([spec.load()['registration_rate'] for spec in plan.generators], [250]*8)

    def test_invalid_counts_and_overcommitted_window(self):
        for n, v, i, capacity in (
                (13, 3, 2, {'PC1': (13, 1)}),
                (100, 50, 0, {'PC1': (100, 1)}),
                (100, 50, 5, {'PC1': (99, 1)}),
                (100, 50, 5, {'PC1': (100, 65)}),
                (100, 50, 5, {'PC1': (1, 2), 'PC2': (99, 1)})):
            with self.subTest(capacity=capacity), self.assertRaises(ValueError):
                make_plan(n, v, i, 'test', capacity)

    def test_cli_help_and_missing_server(self):
        for script, flags in (
                ('server_run.py', ('--host','--clients','--neighbors','--iterations','--workers','--generators')),
                ('run.py', ('--server','--local-host','--clients','--processes'))):
            result = subprocess.run([sys.executable, '-B', str(ROOT/script), '--help'],
                                    capture_output=True, text=True, check=True)
            for flag in flags:
                self.assertIn(flag, result.stdout)
        missing = subprocess.run([sys.executable,'-B',str(ROOT/'run.py')],
                                 stdin=subprocess.DEVNULL, capture_output=True, text=True)
        self.assertEqual(missing.returncode, 2)
        self.assertIn('indica --server', missing.stderr)


class ServerStartupTest(unittest.TestCase):
    def test_missing_ready_times_out_and_stops_the_container(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
                port = sock.getsockname()[1]
            config = SimpleNamespace(host='127.0.0.1', clients=100, neighbors=50, iterations=2,
                                     generators=1, workers=6, control_port=port, udp_port=18888,
                                     registration_timeout=360)
            launched = Mock()
            launched.poll.return_value = None
            ready = threading.Event()
            stop = Mock()
            exit_codes = []

            def serve():
                exit_codes.append(run_server(config, root=root, prepare=lambda *_: ready.set(),
                                             launch=lambda *_: launched, stop=stop, final_grace=0))

            with patch('monitor.campaign.UDP_READY_TIMEOUT', 0), patch('monitor.campaign.TEAM_READY_TIMEOUT', 8):
                thread = threading.Thread(target=serve)
                thread.start()
                try:
                    self.assertTrue(ready.wait(5))
                    client = ControlClient(config.host, port, secrets.token_urlsafe(32), config.host)
                    join = dict(clients=100, processes=1)
                    first = client.exchange('/api/join', join)
                    client.exchange('/api/join', dict(join, digest=first['digest']))
                finally:
                    thread.join(timeout=10)
            self.assertFalse(thread.is_alive())
            self.assertEqual(exit_codes, [1])
            stop.assert_called_once()
            snapshot = json.loads(next(root.glob('rac-server-runs/*/snapshot.json')).read_text())
            self.assertEqual(snapshot['control']['phase'], 'fallido')
            self.assertIn('no publicó ready.json', snapshot['control']['error'])


class GateTest(unittest.TestCase):
    def setUp(self):
        self.gate = CampaignGate('test', 100, 25, 2, 2, 4, 8888, 25)
        self.one, self.two = '127.0.0.2', '127.0.0.3'
        self.first, self.second = secrets.token_urlsafe(32), secrets.token_urlsafe(32)

    def join(self, ip, token, clients=None, digest=None):
        return self.gate.join(ip, token, dict(clients=clients, processes=2, digest=digest))

    def test_duplicate_wrong_sum_and_same_plan_required(self):
        row = self.join(self.one, self.first, 35)
        self.assertEqual(row['connected'], ['PC1'])
        self.assertEqual(self.join(self.one, self.first, 35)['clients'], 35)
        with self.assertRaisesRegex(ValueError, 'ya hay'):
            self.join(self.one, self.second, 35)
        with self.assertRaisesRegex(ValueError, 'ya hay'):
            self.join(self.two, self.first)
        with self.assertRaisesRegex(ValueError, 'quedan 65 clientes'):
            self.join(self.two, self.second, 55)
        self.assertIsNone(self.gate.claim_start())
        row = self.join(self.two, self.second)
        self.assertEqual(row['clients'], 65)
        digest = row['digest']
        self.join(self.one, self.first, 35, digest)
        self.join(self.two, self.second, 65, 'stale')
        self.assertIsNone(self.gate.claim_start())
        self.join(self.two, self.second, 65, digest)
        self.assertEqual(self.gate.claim_start().digest, digest)
        self.assertIsNone(self.gate.claim_start())
        self.gate.leave(self.one, self.first)
        self.assertEqual(set(self.gate.status()['connected']), {'PC1','PC2'})

    def test_disconnect_invalidates_prepared_digest(self):
        with patch('monitor.gate.time.monotonic', return_value=0) as clock:
            self.join(self.one, self.first, 35)
            before = self.join(self.two, self.second)['digest']
            clock.return_value = LEASE_SECONDS - 1
            self.join(self.one, self.first, 35, before)
            clock.return_value = LEASE_SECONDS
            self.assertIsNone(self.gate.claim_start())
            self.assertEqual(self.gate.status()['connected'], ['PC1'])
            after = self.join(self.two, self.second)['digest']
            self.assertNotEqual(before, after)
            self.assertFalse(self.gate.status()['prepared'])
            self.join(self.one, self.first, 35, before)
            self.assertFalse(self.gate.status()['prepared'])


@unittest.skipUnless(sys.platform=='linux' and not runtime_probe()['gil_enabled'],
                     'el piloto local requiere Linux free-threaded')
class CampaignPilot(unittest.TestCase):
    def test_two_equipment_unequal_quotas_with_four_workers(self):
        self.run_pilot((15, 45), (1, 2), 5, 2, 4)

    def test_four_equipment_with_mixed_process_counts_and_sixteen_workers(self):
        self.run_pilot((25, 25, 25, 25), (2, 1, 2, 1), 10, 3, 16)

    def run_pilot(self, counts, processes, v, i, workers):
        n = sum(counts)
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            with socket.socket() as tcp, socket.socket(type=socket.SOCK_DGRAM) as udp:
                tcp.bind(('127.0.0.1',0))
                udp.bind(('127.0.0.1',0))
                tcp_port, udp_port = tcp.getsockname()[1], udp.getsockname()[1]
            # Se usan los parsers públicos. El servidor Linux se ejecuta
            # directamente en el contenedor de tests para probar solo la sesión.
            server_code = """
from pathlib import Path
import subprocess, sys
import server_run
from monitor.campaign import run_server
from monitor.config import ROOT
root = Path(sys.argv.pop(1))
def start(cfg, out, manifest):
    with (out/'udp.log').open('xb') as log:
        return subprocess.Popen([sys.executable,'-B',str(ROOT/'udp/server_parallel.py'),
            '--manifest',str(out/'manifest.json'),'--host',cfg.host,'--port',str(cfg.udp_port),
            '--workers',str(cfg.workers),'--deadline','50','--benchmark','--lan',
            '--ready-file',str(out/'ready.json'),'--live-file',str(out/'live.json'),
            '--result',str(out/'server.json')],stdout=log,stderr=subprocess.STDOUT)
def stop(proc, manifest):
    proc.terminate()
    proc.wait(timeout=5)
raise SystemExit(run_server(server_run.parse_args(), root=root, prepare=lambda *_: None,
                           launch=start, stop=stop, final_grace=2))
"""
            client_code = """
from pathlib import Path
import sys
import run
from monitor.campaign import run_generator
root = Path(sys.argv.pop(1))
raise SystemExit(run_generator(run.parse_args(), root=root))
"""
            children = []
            try:
                with (root/'campaign.log').open('wb') as log:
                    def spawn(program, args):
                        proc = subprocess.Popen([sys.executable, '-B', '-c', program, str(root), *args],
                                                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
                        children.append(proc)
                        return proc

                    spawn(server_code, ['--host','127.0.0.1','--clients',str(n),'--neighbors',str(v),
                        '--iterations',str(i),'--workers',str(workers),'--generators',str(len(counts)),
                        '--udp-port',str(udp_port),'--control-port',str(tcp_port),'--registration-timeout','25'])
                    for j, (local, p) in enumerate(zip(counts, processes)):
                        spawn(client_code, ['--server','127.0.0.1','--local-host',f'127.0.0.{j+2}',
                              '--clients',str(local),'--processes',str(p),'--control-port',str(tcp_port)])
                        if j == len(counts)-2:
                            limit = time.monotonic()+10
                            expected = f'{len(counts)-1}/{len(counts)} equipos conectados'
                            while expected not in (root/'campaign.log').read_text():
                                self.assertLess(time.monotonic(),limit,(root/'campaign.log').read_text())
                                time.sleep(.1)
                            self.assertFalse(list(root.glob('rac-server-runs/*/ready.json')))
                            self.assertFalse(list(root.glob('rac-server-runs/*/manifest.json')))
                    for child in children:
                        self.assertEqual(child.wait(timeout=65),0,(root/'campaign.log').read_text())
                display = (root/'campaign.log').read_text()
                self.assertIn(f'WORKERS ({workers})', display)
                self.assertIn('Manifiesto validado', display)
                self.assertIn('REGISTRO autorizado', display)
                result = next(root.glob('rac-server-runs/*/server.json'))
                report = json.loads(result.read_text())
                self.assertEqual(report['registration']['confirmed_clients'], n)
                self.assertGreaterEqual(report['phase_clock']['first_start'], report['phase_clock']['registered'])
                self.assertEqual((report['completed_iterations'], report['ack_unique'], report['groups_finished']),
                                 (n*i, n*i*(v-1), n//v))
                status = json.loads((result.parent/'snapshot.json').read_text())
                total = status['global_data']
                self.assertTrue(total['administrative'] and total['strict'] and total['campaign'])
                self.assertEqual(status['reporting_processes'], sum(processes))
                folders = list(root.glob('rac-runs/*/PC*'))
                self.assertEqual(len(folders), len(counts))
                actual = []
                for folder in folders:
                    self.assertIn(f'RESUMEN RAC · {folder.name}', display)
                    snap = json.loads((folder/'snapshot.json').read_text())
                    self.assertEqual(snap['session'], status['session'])
                    self.assertTrue(snap['local']['strict'])
                    actual.append((snap['local']['assigned'], len(snap['processes'])))
                self.assertCountEqual(actual, list(zip(counts, processes)))
                config = json.loads((result.parent/'manifest.json').read_text())
                per_process = {row['id']: row['limits'] for row in config['generators']}
                for report_path in root.glob('rac-runs/*/PC*/*/generator.json'):
                    local = json.loads(report_path.read_text())
                    self.assertEqual(local['load'], per_process[local['generator']])
                    self.assertLessEqual(local['position_observation']['peak'], local['load']['position_window'])
            finally:
                stop_children(children, timeout=4)
