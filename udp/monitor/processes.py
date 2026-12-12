"""Coordinación y persistencia de un PC. Los sockets pertenecen a sus hijos."""
import http.client
import json
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

from core.runtime import write_json
from monitor.http import read_object
from monitor.metrics import aggregate
from monitor.plan import topology
from monitor.studio_link import CANCELLATION, Publisher, capture_flags

APP = Path(__file__).resolve().parents[1]


class ControlClient:
    def __init__(self, host, port, token, source_ip):
        self.host, self.port, self.token, self.source_ip = host, port, token, source_ip

    def exchange(self, path, payload=None):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=4,
                                          source_address=(self.source_ip, 0))
        try:
            data = json.dumps(payload, allow_nan=False).encode() if payload is not None else None
            conn.request('POST' if data is not None else 'GET', path, body=data, headers={
                'Authorization': 'Bearer '+self.token, 'Content-Type': 'application/json'})
            response = conn.getresponse()
            reply = json.loads(response.read(4*1024**2))
            if response.status != 200:
                raise ValueError(reply.get('error') or f'control RAC: HTTP {response.status}')
            return reply
        except http.client.HTTPException as error:
            raise OSError(f'control RAC: {error}') from error
        finally:
            conn.close()


def child_command(manifest_path, spec, folder, host, port, interval, excluded, deadline, local_host='0.0.0.0'):
    command = [sys.executable,'-u','-B',str(APP/'run_clients.py'),'--manifest',str(manifest_path),
               '--generator-id',spec.id,'--host',host,'--local-host',local_host,'--port',str(port),'--deadline',str(deadline-20),
               '--timeout',str(deadline),'--completion-mode','remote','--benchmark','--observe','--lan',
               '--nat-keepalive','10','--receive-buffer','524288','--result',str(folder/'generator.json'),
               '--monitor-file',str(folder/'monitor.json'),'--bind-ports',*map(str,interval)]
    for p in excluded:
        command += ['--exclude-udp-port',str(p)]
    return command


def stop_children(children, timeout=10):
    for proc in children:
        if proc.poll() is None:
            try:
                if sys.platform == 'win32':
                    proc.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    proc.terminate()
            except OSError:
                proc.terminate()
    deadline = time.monotonic()+timeout
    for proc in children:
        try:
            proc.wait(timeout=max(0,deadline-time.monotonic()))
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


class Coordinator:
    def __init__(self, manifest, pc, folder, client, preflight, deadline, *, record_positions=False, resources=None, studio=None):
        self.manifest,self.pc,self.folder,self.client = manifest,pc,folder,client
        self.specs = topology(manifest)[pc]
        self.local_n = sum(g.clients for g in self.specs)
        self.preflight,self.deadline = preflight,deadline
        self.record_positions = record_positions
        self.studio = studio
        self.publisher = None
        self.studio_cancelled = False
        if studio:
            link, plan = studio
            self.publisher = Publisher(link, plan, folder, self.studio_state)
        self.children = {}
        self.cancelled = threading.Event()
        self.done = threading.Event()
        self.lock = threading.Lock()
        self.latest = {}
        self.upstream = {}
        self.contact = None
        self.published = False
        self.sync_error = None
        self.reporter = None
        self.started = time.monotonic()
        self.resources = None
        self.resource_error = None
        if resources is not None:
            from monitor.resources import HostResources
            self.resources = HostResources(resources, manifest, pc, self.specs)

    def studio_state(self):
        snapshot = self.snapshot()
        local = snapshot.get("local", {})
        return dict(state="Finalizado" if local.get("final") else "Ejecutando", local=local,
                    processes=[{k: row.get(k) for k in ("id", "state", "assigned", "cpu_percent", "rss_peak_kib", "recording")}
                               for row in snapshot.get("processes", ())])

    def launch(self):
        self.folder.mkdir(parents=True,exist_ok=False)
        manifest_path = self.folder/'manifest.json'
        write_json(manifest_path,self.manifest.document)
        write_json(self.folder/'preflight.json',self.preflight)
        if self.publisher:
            self.publisher.start()
        try:
            for spec in self.specs:
                folder = self.folder/spec.id
                folder.mkdir()
                options = dict(creationflags=subprocess.CREATE_NEW_PROCESS_GROUP) if sys.platform=='win32' else dict(start_new_session=True)
                command = child_command(manifest_path,spec,folder,self.preflight['address'],
                    self.preflight['udp_port'],self.preflight['generators'][spec.id]['ports'],
                    self.preflight['excluded'],self.deadline,self.preflight.get('local_host','0.0.0.0'))
                if self.record_positions:
                    command.append('--record-positions')
                if self.studio:
                    plan = self.studio[1]
                    command.extend(capture_flags(plan["groups"], plan.get("recording"),
                                                 clients=plan.get("trace_clients", ()),
                                                 limit=plan.get("trace_limit", 6000)))
                with (folder/'stdout.log').open('xb') as output:
                    self.children[spec.id] = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                        stdout=output, stderr=subprocess.STDOUT, **options)
        except BaseException:
            stop_children(list(self.children.values()))
            if self.publisher:
                self.publisher.stop.set()
            raise
        self.sample_resources()
        self.refresh()
        self.reporter = threading.Thread(target=self.watch,daemon=True)
        self.reporter.start()

    def read_process(self, spec):
        proc = self.children[spec.id]
        row = read_object(self.folder/spec.id/'monitor.json')
        code = proc.poll()
        if not row:
            row = dict(id=spec.id,pid=proc.pid,assigned=spec.clients,final=False,state='arrancando')
        # Un informe de cliente completo no equivale a un proceso que ya salió.
        row['exit_code'] = code
        if code is None and row.get('final'):
            row.update(final=False, administrative=False, strict=False)
        if code is not None and not row.get('final'):
            failure = read_object(self.folder/spec.id/'generator.json')
            row.update(state='fallido', final=True, administrative=False, strict=False,
                       active_sockets=0, data_clients=0, inflight=0,
                       error=failure.get('error') or f'salida {code} sin informe de monitor')
        return row

    def refresh(self):
        rows = [self.read_process(spec) for spec in self.specs]
        m = self.manifest
        totals = aggregate(rows,self.local_n,m.v,m.i,combine_local_clock=True)
        # El contador de kernel es de la máquina. No se suma entre procesos.
        drops = [row['udp_buffer_drops_namespace'] for row in rows
                 if row.get('udp_buffer_drops_namespace') is not None]
        totals['udp_buffer_drops_namespace'] = max(drops) if drops else None
        totals.pop('histogram')
        if not totals['final']:
            totals['elapsed_s'] = time.monotonic()-self.started
        with self.lock:
            self.latest = dict(pc=self.pc,session=m.session,digest=m.digest,n=m.n,v=m.v,i=m.i,
                local=totals,processes=rows,upstream=self.upstream,
                registration=dict(expected=self.local_n, confirmed=totals['registered'],
                                  pending=self.local_n-totals['registered'],
                                  global_timeout_seconds=m.registration_timeout,
                                  global_timeout_disabled=m.registration_timeout is None),
                telemetry_connected=not self.sync_error and self.contact is not None,
                telemetry_error=self.sync_error,telemetry_last_success=self.contact,
                origin='generador')
        write_json(self.folder/'snapshot.json',self.latest)
        return rows

    def sync_final(self, rows):
        try:
            m = self.manifest
            if not self.published:
                self.client.exchange('/api/publish', dict(session=m.session, digest=m.digest,
                                                          pc=self.pc, processes=rows))
                self.published = True
            upstream = self.client.exchange('/api/status')
            if upstream.get('digest') != m.digest:
                raise ValueError('el informe global pertenece a otra sesión')
            self.upstream = upstream
            self.contact = time.time()
            self.sync_error = None
        except (OSError, ValueError) as exc:
            self.sync_error = str(exc)

    def sample_resources(self):
        if self.resources is not None and self.resource_error is None:
            try:
                self.resources.sample(self.children)
            except (self.resources.ps.Error, OSError, ValueError) as exc:
                self.resource_error = str(exc)
                print(f'RAC Recursos: {exc}', file=sys.stderr)

    def watch(self):
        next_refresh = 0
        try:
            while not self.cancelled.is_set():
                if self.publisher and self.publisher.cancelled.is_set():
                    self.studio_cancelled = True
                    self.cancelled.set()
                    break
                now = time.monotonic()
                if now < next_refresh:
                    self.cancelled.wait(min(1.0, next_refresh - now))
                    if not self.cancelled.is_set():
                        self.sample_resources()
                    continue
                next_refresh = now + 5
                if self.publisher and self.publisher.link.cancelled():
                    self.studio_cancelled = True
                    self.cancelled.set()
                    break
                rows = self.refresh()
                if all(row['final'] for row in rows):
                    self.sync_final(rows)
                    self.refresh()
                    self.done.set()
                    if self.upstream.get('global_data', {}).get('final'):
                        break
                elif any(p.poll() not in (None, 0) for p in self.children.values()):
                    stop_children(list(self.children.values()))
                    continue
                if self.resources is None or self.resource_error is not None:
                    self.cancelled.wait(5)
        finally:
            self.done.set()

    def snapshot(self):
        with self.lock:
            return self.latest

    def close(self):
        self.cancelled.set()
        stop_children(list(self.children.values()))
        if self.reporter:
            self.reporter.join(timeout=10)
        self.refresh()
        sampler_idle = self.reporter is None or not self.reporter.is_alive()
        if self.resources is not None and sampler_idle and self.folder.is_dir():
            self.sample_resources()
            try:
                self.resources.save(self.folder/'resources.json', error=self.resource_error)
            except (OSError, ValueError) as exc:
                print(f'RAC Recursos: {exc}', file=sys.stderr)


def run_coordinator(manifest, pc, folder, client, prep, deadline, *, exit_when_done=False, record_positions=False, resources=None, studio=None):
    """Mantiene el ciclo de vida y la salida de terminal en ambos lanzadores."""
    from monitor.terminal import show, watch

    runner = Coordinator(manifest, pc, folder, client, prep, deadline, record_positions=record_positions, resources=resources, studio=studio)

    def interrupt(*_):
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, interrupt)
    interrupted = False
    try:
        runner.launch()
        try:
            watch(runner, exit_when_done=exit_when_done)
        except KeyboardInterrupt:
            interrupted = True
        finally:
            runner.close()
    finally:
        signal.signal(signal.SIGTERM, previous)
    interrupted = interrupted or runner.studio_cancelled
    show(runner.snapshot(), final=True, interrupted=interrupted)
    print(f'Informes: {folder}', flush=True)
    failed = interrupted or any(p.poll() != 0 for p in runner.children.values())
    if runner.publisher:
        runner.publisher.finish(failed=failed)
        runner.publisher.link.confirm_stop()
        if runner.publisher.cancelled.is_set():
            interrupted = True
    if runner.studio_cancelled or (runner.publisher and runner.publisher.cancelled.is_set()):
        print(f'RAC · {CANCELLATION}', file=sys.stderr)
    if interrupted:
        return 130
    return 0 if all(p.poll() == 0 for p in runner.children.values()) else 1
