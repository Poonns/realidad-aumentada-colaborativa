"""Control LAN e informes finales de una sesión RAC."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import threading
import time
from urllib.parse import urlsplit

from core.runtime import write_json
from monitor.config import lan_ip
from monitor.metrics import COUNT_FIELDS, STALE_AFTER, aggregate
from monitor.plan import topology
from monitor.registration_progress import reading_from_live

MAX_BODY = 1024*1024


def read_object(path):
    try:
        value = json.loads(path.read_bytes())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


class ServerFiles:
    def __init__(self, folder, manifest):
        self.folder, self.manifest = folder, manifest
        self.cached_final = None

    def get(self):
        path = self.folder/'ready.json'
        try:
            ready = json.loads(path.read_bytes())
        except FileNotFoundError:
            if error := read_object(self.folder/'server.json').get('error'):
                return dict(state='Error de arranque UDP', ready=False, error=error)
            return dict(state='Esperando ready.json del servidor UDP', ready=False)
        except (OSError, ValueError) as exc:
            return dict(state='Error de arranque UDP', ready=False, error=f'No se puede leer {path}: {exc}')
        if (not isinstance(ready, dict) or ready.get('manifest_sha256') != self.manifest.digest
                or ready.get('session') != self.manifest.session or not ready.get('instance')):
            return dict(state='Error de arranque UDP', ready=False,
                        error=f'{path} no identifica la sesión, la instancia o el SHA-256 esperado')
        if type(ready.get('workers')) is not int or type(ready.get('port')) is not int:
            return dict(state='Error de arranque UDP', ready=False,
                        error=f'{path} no indica un número de workers y un puerto UDP válidos')
        instance = ready['instance']
        result = self.cached_final
        if result is None:
            report = read_object(self.folder/'server.json')
            if (report.get('instance') == instance and report.get('session') == self.manifest.session):
                result = self.cached_final = self.final(report)
        live = read_object(self.folder/'live.json')
        if live.get('manifest_sha256') != self.manifest.digest or live.get('instance') != instance:
            live = {}
        workers = live.get('workers', [])
        socket_drops = live.get('sockets', {})
        w0 = next((w for w in workers if w.get('confirmed') is not None), {})
        elapsed = live.get('at', 0) - (w0.get('first_start') or live.get('at', 0))
        registration = reading_from_live(live, self.manifest.n, self.manifest.registration_timeout)
        data = dict(
            state='DATA' if w0.get('started') else 'REGISTRO',
            registered=w0.get('confirmed'), assigned=w0.get('registered'), started=w0.get('started'),
            groups=w0.get('groups_finished'), metrics=w0.get('metrics'),
            workers=[dict(id=w['worker'], cpu_percent=w.get('cpu_fraction', 0)*100,
                          lag_ms=w.get('lag_seconds', 0)*1000, data_rx=w.get('data_received'),
                          data_tx=w.get('data_forwarded'),
                          drops=socket_drops.get(str(w.get('socket_inode')), {}).get('drops'))
                     for w in workers], cpu_percent=live.get('cpu_percent'), rss_kib=live.get('rss_kib'),
            drops=sum(w['drops'] for w in socket_drops.values()) if socket_drops else None,
            forwarded=sum(w.get('data_forwarded', 0) for w in workers) if workers else None,
            forwarded_rate=sum(w.get('data_forwarded', 0) for w in workers)/elapsed if elapsed > 0 else None,
            complete=None, expired=None, ack=None, ack_pending=None, administrative=None, strict=None,
            registration=registration)
        if not result and live:
            try:
                data['stale'] = time.time() - (self.folder/'live.json').stat().st_mtime > STALE_AFTER
            except OSError:
                data['stale'] = True
        return dict(data | (result or {}), ready=True, instance=instance,
                    worker_count=ready.get('workers'), udp_port=ready.get('port'), runtime=ready.get('runtime', {}),
                    active_receivers_at_ready=ready.get('active_receivers_at_ready'))

    @staticmethod
    def final(report):
        reg = report.get('registration') or {}
        t = report.get('telemetry') or {}
        udp = t.get('udp_namespace_delta') or {}
        duration = report.get('simulation_seconds')
        completed = report.get('completed_iterations')
        return dict(
            state='FINALIZADO' if report.get('administrative_complete') else 'ABORTADO',
            registered=(report.get('registration') or {}).get('confirmed_clients'),
            assigned=report.get('registered_clients'), started=report.get('started_clients'),
            groups=report.get('groups_finished'), group_acks=report.get('group_done_acks'),
            metrics=report.get('completed_clients'), complete=completed,
            expired=report.get('expired_iterations'), ack=report.get('ack_unique'),
            ack_pending=report.get('missing_acks'), drops=udp.get('RcvbufErrors'),
            cpu_percent=t.get('process_cpu_percent'), rss_kib=t.get('peak_rss_kib'),
            rate=completed/duration if duration and completed is not None else None,
            data_s=duration, registration_s=(report.get('registration') or {}).get('duration_seconds'),
            elapsed_s=report.get('total_seconds'), forwarded_rate=report.get('data_tx_per_second'),
            administrative=bool(report.get('administrative_complete')),
            strict=bool(report.get('simulation_complete')), final=True, error=report.get('error'),
            registration=dict(expected=report.get('n'), confirmed=reg.get('confirmed_clients'),
                              assigned=reg.get('assigned_clients'), pending=reg.get('pending_clients'),
                              elapsed_s=reg.get('duration_seconds'),
                              complete=reg.get('pending_clients') == 0 if reg else None,
                              global_timeout_seconds=reg.get('timeout_seconds'),
                              global_timeout_disabled=reg.get('timeout_seconds') is None),
            workers=[dict(id=w['worker'], cpu_percent=w.get('cpu_percent_lifetime'),
                          lag_ms=w.get('event_loop_lag', {}).get('maximum_seconds', 0)*1000,
                          data_rx=w.get('data_received'), data_tx=w.get('data_forwarded'),
                          drops=w.get('socket_observed', {}).get('drops')) for w in report.get('workers', [])])


class Broker:
    def __init__(self, folder, manifest):
        self.manifest = manifest
        self.groups = topology(manifest)
        self.files = ServerFiles(folder, manifest)
        self.folder = folder/'monitor'
        self.folder.mkdir(exist_ok=True)
        self.lock = threading.Lock()
        self.pcs = {}

    def publish(self, pc, payload):
        m = self.manifest
        with self.lock:
            server = self.files.get()
            if (payload.get('session') != m.session or payload.get('digest') != m.digest
                    or payload.get('pc') != pc or not server.get('ready')):
                raise ValueError('PC, servidor o manifiesto no coinciden')
            rows = payload.get('processes')
            specs = {g.id:g for g in self.groups[pc]}
            if (not isinstance(rows, list) or len(rows) != len(specs)
                    or any(not isinstance(row, dict) or row.get('final') is not True
                           or not isinstance(row.get('id'), str) for row in rows)
                    or {row['id'] for row in rows} != set(specs)):
                raise ValueError('informe final duplicado, parcial o ajeno al equipo')
            for row in rows:
                validate_row(row, m, specs[row['id']].clients, server['instance'])
            if pc in self.pcs:
                if self.pcs[pc] != rows:
                    raise ValueError('un informe final ya aceptado no puede cambiar')
                return
            write_json(self.folder/(pc + '.json'), dict(instance=server['instance'], processes=rows))
            self.pcs[pc] = rows

    def status(self):
        m = self.manifest
        with self.lock:
            server = self.files.get()
            rows, nodes = [], {}
            for pc, specs in self.groups.items():
                peers = self.pcs.get(pc, [])
                total = aggregate(peers, sum(g.clients for g in specs), m.v, m.i)
                total.pop('histogram')
                if not peers:
                    total['registered'] = total['started'] = None
                nodes[pc] = dict(total, reporting=len(peers), processes=len(specs))
                rows.extend(peers)
            combined = aggregate(rows, m.n, m.v, m.i)
            combined.pop('histogram')
            if server.get('final') and combined['final']:
                reconciled = all(server.get(k) == combined[k] for k in ('complete','expired','ack'))
                admin = bool(server['administrative'] and combined['administrative'] and reconciled
                             and server['registered']==m.n and server['started']==m.n
                             and server['metrics']==m.n and server['groups']==m.n//m.v
                             and server['group_acks']==m.n)
                combined.update(administrative=admin, strict=admin and server['strict'] and combined['strict'],
                                campaign=admin and combined['complete']*100 >= combined['expected']*99)
            else:
                combined.update(administrative=None, strict=None, campaign=None, final=False)
            if not server.get('final'):
                for key in ('complete','expired','ack','ack_pending','rate','percent'):
                    combined[key] = None
            else:
                for key in ('rate','data_s','registration_s','elapsed_s','complete','expired','ack','ack_pending'):
                    if server.get(key) is not None:
                        combined[key] = server[key]
                combined['percent'] = 100*combined['complete']/combined['expected']
            if not rows:
                combined['retries'] = None
            return dict(session=m.session, digest=m.digest, n=m.n, v=m.v, i=m.i,
                        server=server, global_data=combined, pcs=nodes, origin='servidor',
                        reporting_processes=len(rows), expected_processes=len(m.generators))


def validate_row(row, manifest, count, instance):
    if row.get('assigned') != count or row.get('instance') not in (None, instance):
        raise ValueError('cuota o instancia de proceso incoherente')
    if row.get('instance') is None and (row.get('registered') or row.get('ack') or row.get('administrative')):
        raise ValueError('faltan pruebas de instancia')
    bounds = dict.fromkeys(COUNT_FIELDS, 10**10)
    bounds.update(assigned=count, registered=count, started=count, complete_clients=count,
                  data_clients=count, finished_clients=count, client_errors=count, metrics=count,
                  active_sockets=manifest.socket_count(count)+1, complete=count*manifest.i,
                  expired=count*manifest.i, ack=count*manifest.i*(manifest.v-1))
    if any(type(row.get(k, 0)) is not int or not 0<=row.get(k, 0)<=bound for k,bound in bounds.items()):
        raise ValueError('contador fuera de cuota')
    hist = row.get('histogram', {})
    if (not isinstance(hist, dict) or len(hist)>50001
            or any(not k.isdecimal() or len(k)>5 or type(v) is not int or not 0<v<=count*manifest.i
                   for k,v in hist.items()) or sum(hist.values()) != row.get('complete', 0)):
        raise ValueError('histograma RTT incoherente')
    number_fields = ('rtt_sum','rate','elapsed_s','registration_s','data_s','start_mono','end_mono',
                     'cpu_average','cpu_percent','rss_peak_kib','inflight','lag_ms','udp_buffer_drops_namespace')
    if any(type(row[k]) not in (int,float) or not 0<=row[k]<=10**12
           for k in number_fields if row.get(k) is not None):
        raise ValueError('muestra numérica inválida')
    if any(type(row.get(k, False)) is not bool for k in ('final','administrative','strict','udp_connected')):
        raise ValueError('estado inválido')
    if row.get('complete',0)+row.get('expired',0)>count*manifest.i:
        raise ValueError('suma de iteraciones fuera de cuota')


class HTTPServer(ThreadingHTTPServer):
    request_queue_size = 16
    daemon_threads = True

    def __init__(self, *args):
        self.slots = threading.BoundedSemaphore(16)
        super().__init__(*args)

    def process_request(self, request, addr):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, addr)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, addr):
        try:
            super().process_request_thread(request, addr)
        finally:
            self.slots.release()

    def get_request(self):
        sock, addr = super().get_request()
        sock.settimeout(8)
        return sock, addr


def handler(gate, get_broker):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status, payload):
            body = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(body)

        def token(self):
            return self.headers.get('Authorization', '').removeprefix('Bearer ')

        def do_GET(self):
            if not gate.identify(self.client_address[0], self.token()):
                return self.reply(403, dict(error='equipo no admitido'))
            broker = get_broker()
            if urlsplit(self.path).path != '/api/status' or broker is None:
                return self.reply(404, dict(error='servidor UDP aún no iniciado'))
            self.reply(200, broker.status())

        def do_POST(self):
            path = urlsplit(self.path).path
            if path not in ('/api/join', '/api/leave', '/api/publish'):
                return self.reply(404, {})
            length = self.headers.get('Content-Length', '')
            if not length.isdecimal() or len(length) > 8 or not 0 < int(length) <= MAX_BODY:
                return self.reply(413, dict(error='tamaño inválido'))
            try:
                data = json.loads(self.rfile.read(int(length)))
                if not isinstance(data, dict):
                    raise ValueError('se requiere un objeto JSON')
                address = lan_ip(self.client_address[0])
                if path == '/api/join':
                    return self.reply(200, gate.join(address, self.token(), data))
                if path == '/api/leave':
                    gate.leave(address, self.token())
                else:
                    pc = gate.identify(address, self.token())
                    if pc is None:
                        return self.reply(403, dict(error='equipo no admitido'))
                    broker = get_broker()
                    if broker is None:
                        raise ValueError('el servidor UDP aún no ha arrancado')
                    broker.publish(pc, data)
            except (ValueError, TypeError) as exc:
                return self.reply(400, dict(error=str(exc)))
            self.reply(200, dict(ok=True))

    return Handler


def listen(host, port, request_handler):
    return HTTPServer((host, port), request_handler)
