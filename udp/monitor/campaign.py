"""Arranque coordinado fuera de los event loops UDP."""
import errno
import json
import os
import socket
import secrets
import subprocess
import sys
import threading
import time
import uuid

from core.distributed_config import RunManifest
from core.protocol import integer, validate_configuration
from core.runtime import optional_registration_timeout, write_json
from monitor.config import CONTROL_PORT, DEADLINE, ROOT, UDP_PORT, lan_ip, route_ip
from monitor.gate import CampaignGate, HEARTBEAT_SECONDS, LEASE_SECONDS
from monitor.http import Broker, handler, listen
from monitor.plan import GLOBAL_LOAD, preflight, topology
from monitor.processes import ControlClient, run_coordinator
from monitor.terminal import terminal_display, server_lines, output
from monitor.studio_link import CANCELLATION, StudioCancelled, connect, capture_flags, Publisher, docker_clock
from server_parallel import WORKER_COUNTS

TEAM_READY_TIMEOUT = 600
UDP_READY_TIMEOUT = 30
STATUS_INTERVAL = 15


def matching_udp(ready, workers, port):
    runtime = ready.get('runtime')
    return (ready.get('ready') and isinstance(runtime, dict) and runtime.get('platform') == 'linux'
            and runtime.get('gil_enabled') is False and runtime.get('free_threaded_build') is True
            and ready.get('worker_count') == workers and ready.get('udp_port') == port)


def check_port(port):
    if not 1024 <= port <= 65535:
        raise ValueError('usa un puerto entre 1024 y 65535')


def check_generator(manifest, pc, client, port, ports, resources):
    readings = None
    if resources is not None:
        from monitor.preflight import generator_resources
        specs = topology(manifest)[pc]
        readings = generator_resources(resources, sum(spec.clients for spec in specs),
                                       len(specs), manifest.v, manifest.i, ROOT, local_host=client.source_ip)
    plan = preflight(manifest, pc, client.host, port, ports, local_host=client.source_ip)
    if readings is not None:
        plan["resources"] = readings
    return plan


def wait_for_ready(client, clients, processes, ports, draw, *, resources=None, link=None):
    payload = dict(clients=clients, processes=processes)
    if link:
        payload["slot"] = link.fields["slot"]
    manifest, prep = None, None
    last_contact = time.monotonic()
    last_state = None
    try:
        while True:
            if link and link.cancelled():
                raise StudioCancelled(CANCELLATION)
            try:
                status = client.exchange('/api/join', payload)
                last_contact = time.monotonic()
                phase, pc = status['phase'], status['pc']
                if link:
                    try:
                        link.request("status", dict(state="Preparado" if pc in status["prepared"] else "Conectado",
                            **({"preflight": dict(prep, ok=True)} if prep else {})), timeout=.5)
                    except StudioCancelled:
                        raise
                    except (OSError, ValueError):
                        pass
                if phase in ('fallido', 'finalizado'):
                    error = status.get('error') or f'el servidor está en estado {phase}'
                    if error == CANCELLATION:
                        raise StudioCancelled(error)
                    raise ValueError(error)
                if 'manifest' in status and (manifest is None or status['digest'] != manifest.digest):
                    manifest = RunManifest.parse(status['manifest'])
                    groups = topology(manifest)
                    specs = groups.get(pc, ())
                    if (manifest.digest != status['digest'] or len(specs) != processes
                            or sum(spec.clients for spec in specs) != (clients or status['clients'])):
                        raise ValueError('la cuota o el manifiesto del servidor no coinciden')
                    draw([f'{pc} · comprobando puertos UDP para {status["clients"]} clientes'])
                    try:
                        prep = check_generator(manifest, pc, client, status["udp_port"], ports, resources)
                    except (OSError, ValueError, RuntimeError) as exc:
                        raise ValueError(f"{pc}: {exc}") from exc
                    payload['digest'] = manifest.digest
                    continue
                if phase == 'registro':
                    if manifest is None or pc not in status['prepared']:
                        raise ValueError('el servidor abrió REGISTRO sin confirmar este equipo')
                    upstream = client.exchange('/api/status')
                    ready = upstream.get('server', {})
                    if (upstream.get('digest') != manifest.digest
                            or not matching_udp(ready, status['workers'], status['udp_port'])):
                        raise ValueError('el servidor UDP no coincide con el plan anunciado')
                    return manifest, pc, prep
                expected = len(status['participants'])
                state = (f'{len(status["connected"])}/{expected} conectados · '
                         f'{len(status["prepared"])}/{expected} preparados')
                if phase == 'arrancando':
                    state += ' · esperando que el servidor autorice REGISTRO'
            except OSError:
                if time.monotonic() - last_contact >= LEASE_SECONDS:
                    raise RuntimeError(f'no hay control RAC en {client.host}:{client.port}')
                state = f'Esperando al servidor {client.host}:{client.port}'
            if state != last_state:
                draw([f'RAC · {state}', 'Ctrl+C para salir'])
                last_state = state
            time.sleep(HEARTBEAT_SECONDS)
    except (Exception, KeyboardInterrupt):
        try:
            client.exchange('/api/leave', {})
        except (OSError, ValueError):
            pass
        raise


def run_generator(config, *, root=ROOT):
    server = lan_ip(config.server)
    check_port(config.control_port)
    if config.clients is not None:
        integer(config.clients, 'clientes locales', 1)
    integer(config.processes, 'procesos locales', 1)
    resources = None
    if getattr(config, 'resources', False) or getattr(config, 'preflight', False):
        from monitor.resources import dependency
        resources = dependency()
    local = lan_ip(config.local_host) if config.local_host else route_ip(server, config.control_port)
    link, plan = connect(config, getattr(config, 'studio_slot', None))
    if link and (server != plan["server_host"] or plan["allocations"].get(link.fields["slot"]) != [config.clients, config.processes]):
        raise ValueError("este comando no coincide con el plan Studio")
    if plan and plan.get("lab") and not getattr(config, "preflight", False):
        capture = plan.get("recording")
        record_positions = capture["mode"] != "off" if capture else bool(plan["groups"])
        if (not getattr(config, "resources", False) or config.control_port != CONTROL_PORT
                or bool(getattr(config, "record_positions", False)) != record_positions):
            raise ValueError("Se requiere el comando Studio con el perfil de grabación, recursos y puerto TCP del plan")
    if link and not getattr(config, "preflight", False):
        print(f'RAC · Control Studio conectado · sesión {plan["manifest"]["session"]}', flush=True)
    client = ControlClient(server, config.control_port, link.fields["ticket"] if link else secrets.token_urlsafe(32), local)
    if getattr(config, 'preflight', False):
        if not plan:
            raise ValueError("Usa el comando con --studio generado por el banco")
        with socket.create_connection((client.host, client.port), timeout=4, source_address=(local, 0)):
            pass
        udp_port = plan.get("udp_port", UDP_PORT)
        result = check_generator(RunManifest.parse(plan["manifest"]), link.fields["slot"], client,
                                 udp_port, config.ports, resources)
        print(json.dumps(dict(result, ok=True, tcp_control=True), ensure_ascii=False))
        return 0
    options = {'resources': resources} if resources is not None else {}
    try:
        with terminal_display() as draw:
            manifest, pc, prep = wait_for_ready(client, config.clients, config.processes, config.ports, draw,
                                                **options, **({"link": link} if link else {}))
        if link and link.cancelled():
            raise StudioCancelled(CANCELLATION)
    except StudioCancelled as exc:
        if link:
            link.confirm_stop()
        print(f'RAC · {exc}', file=sys.stderr, flush=True)
        return 130
    except KeyboardInterrupt:
        if link:
            link.confirm_stop()
        raise
    return run_coordinator(manifest, pc, root/'rac-runs'/manifest.session/pc, client, prep, DEADLINE,
                           record_positions=getattr(config, 'record_positions', False),
                           **options, **({"studio": (link, plan)} if link else {}))


IMAGE = 'rac-campana-server:local'


def docker_prepare(folder, workers, *, host=None, n=None, detail=False):
    print('RAC · Preparando la imagen Linux de Docker',flush=True)
    path = folder/'docker-build.log'
    try:
        with path.open('xb') as log:
            build = subprocess.run(['docker','build','--target','server','--tag',IMAGE,str(ROOT/'udp')],
                                   stdout=log,stderr=subprocess.STDOUT,timeout=900)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f'La construcción Docker agotó 900 s. Consulta {path}') from exc
    if build.returncode:
        raise RuntimeError(f'La imagen Docker falló. Consulta {path}')
    from monitor.preflight import server_preflight
    report = server_preflight(IMAGE, workers, folder, host=host, n=n, detail=detail)
    write_json(folder / "preflight.json", report)
    return report


def diagnose_server(config):
    from pathlib import Path
    from tempfile import TemporaryDirectory
    host = lan_ip(config.host)
    for port, kind in ((config.control_port, socket.SOCK_STREAM), (config.udp_port, socket.SOCK_DGRAM)):
        check_port(port)
        with socket.socket(socket.AF_INET, kind) as probe:
            probe.bind((host, port))
    with TemporaryDirectory(prefix="rac-preflight-") as path:
        report = docker_prepare(Path(path), config.workers, host=host, n=config.clients)
    print(json.dumps(dict(report, control_tcp=config.control_port, data_udp=config.udp_port,
                         address=host, local_ports_free=True), ensure_ascii=False, indent=2))
    return 0


def docker_command(config, folder, manifest, *, user=None):
    port = config.udp_port
    return ['docker','run','--rm','--name',manifest.session,'--pull=never','--ulimit','nofile=65536:65536',
            *(['--user', user] if user else []),
            '--publish',f"{config.host}:{port}:{port}/udp",
            '--mount',f"type=bind,source={folder/'manifest.json'},target=/config/manifest.json,readonly",
            '--mount',f'type=bind,source={folder},target=/results',IMAGE,
            '--manifest','/config/manifest.json','--port',str(port),'--workers',str(config.workers),
            '--deadline',str(DEADLINE),'--benchmark','--lan','--architecture','reuseport',
            '--start-publication','shared','--minimum-vm-available-mib','2048',
            '--ready-file','/results/ready.json','--live-file','/results/live.json','--result','/results/server.json',
            *capture_flags(getattr(config, 'studio_groups', ()), getattr(config, 'studio_recording', None),
                           clients=getattr(config, 'studio_trace_clients', ()),
                           limit=getattr(config, 'studio_trace_limit', 6000))]


def docker_start(config, folder, manifest):
    user = None
    if sys.platform == 'linux':
        options = json.loads(subprocess.check_output(
            ['docker', 'info', '--format', '{{json .SecurityOptions}}'], text=True, timeout=15)) or []
        if not any(option.split(',')[0] in ('name=rootless', 'name=userns') for option in options):
            # Los JSON usan 0600. En Docker Linux nativo el bind conserva los UID del host.
            user = f'{os.getuid()}:{os.getgid()}'
    with (folder/'docker.log').open('xb') as log:
        return subprocess.Popen(docker_command(config,folder,manifest,user=user),stdout=log,stderr=subprocess.STDOUT)


def docker_stop(process, manifest):
    try:
        stopped = subprocess.run(['docker','stop','--time','10',manifest.session],
                                 capture_output=True,text=True,timeout=16)
        if stopped.returncode and process.poll() is None and 'No such container' not in stopped.stderr:
            raise RuntimeError(stopped.stderr.strip() or f'Docker stop salió con código {stopped.returncode}')
    finally:
        if process.poll() is None:
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
    remaining = subprocess.check_output(["docker", "ps", "--filter", f"name=^/{manifest.session}$",
                                         "--format", "{{.Names}}"], text=True, timeout=10)
    if manifest.session in remaining.splitlines():
        raise RuntimeError(f"El contenedor RAC {manifest.session} sigue activo")


def run_server(config, *, root=ROOT, prepare=docker_prepare, launch=docker_start, stop=docker_stop,
               final_grace=8):
    config.host = lan_ip(config.host)
    validate_configuration(config.clients, config.neighbors, config.iterations)
    integer(config.generators, 'equipos generadores', 1)
    if config.generators > min(config.clients, GLOBAL_LOAD['position_window']):
        raise ValueError('demasiados equipos para los clientes o la ventana DATA')
    if config.workers not in WORKER_COUNTS:
        raise ValueError('cantidad de workers no admitida')
    for port in (config.control_port, config.udp_port):
        check_port(port)
    optional_registration_timeout(config.registration_timeout, 'plazo de REGISTRO')
    link, plan = connect(config, "server")
    run_id = link.fields["session"] if link else f'rac-{uuid.uuid4().hex[:12]}'
    if plan:
        m = plan["manifest"]
        if ((config.clients, config.neighbors, config.iterations, config.workers, config.generators, config.host)
                != (m["n"], m["v"], m["i"], plan["workers"], len(plan["allocations"]), plan["server_host"])
                or config.registration_timeout != RunManifest.parse(m).registration_timeout):
            raise ValueError("el comando del servidor no coincide con el plan Studio")
        if plan.get("lab") and (config.udp_port, config.control_port) != (plan["udp_port"], CONTROL_PORT):
            raise ValueError("Los puertos del servidor deben coincidir con el plan Studio")
        config.studio_groups = plan["groups"]
        config.studio_trace_clients = plan.get("trace_clients", ())
        config.studio_trace_limit = plan.get("trace_limit", 6000)
        config.studio_recording = plan.get("recording")
    folder = (root/'rac-server-runs'/run_id).resolve()
    gate = CampaignGate(run_id, config.clients, config.neighbors, config.iterations,
                        config.generators, config.workers, config.udp_port, config.registration_timeout, managed=plan)
    try:
        with socket.socket() as probe:
            probe.bind((config.host, 0))
    except OSError as exc:
        if exc.errno == errno.EADDRNOTAVAIL or getattr(exc, "winerror", None) == 10049:
            raise ValueError(f"{config.host} debe ser una IPv4 local del equipo servidor. Ejecuta el comando allí.") from exc
        raise
    if plan and plan.get("approval_required"):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind((config.host, config.udp_port))
    folder.mkdir(parents=True)
    ready_notice = 'Esperando ready.json legible y validado antes de autorizar REGISTRO'
    broker = None
    manifest = None

    def snapshot():
        if broker is not None:
            return broker.status()
        return dict(session=run_id, n=config.clients, v=config.neighbors, i=config.iterations)
    process = None
    finished = None
    complete_at = None
    code = 1
    launcher_error = None
    cleanup_error = None
    diagnostics = None

    def studio_state():
        status = snapshot()
        control = gate.status()
        phase = control["phase"]
        state = {"esperando": "Conectado", "arrancando": "Preparado", "registro": "Ejecutando",
                 "finalizado": "Finalizado", "fallido": "Fallido"}[phase]
        return dict(state=state, control=control, error=control['error'], server=status.get("server", {}),
                    global_data=status.get("global_data", {}), preflight=diagnostics)

    publisher = Publisher(link, plan, folder, studio_state,
                          clock=lambda: docker_clock(manifest.session, link) if manifest and process and process.poll() is None else None) if link else None
    with listen(config.host, config.control_port, handler(gate, lambda: broker)) as httpd:
        print(f'RAC · Control TCP escuchando en {config.host}:{httpd.server_port} · UDP previsto {config.udp_port}', flush=True)
        thread = threading.Thread(target=httpd.serve_forever,daemon=True)
        thread.start()
        try:
            if publisher:
                print(f'RAC · Control Studio conectado · sesión {run_id} · SHA-256 {plan["digest"]}', flush=True)
                publisher.start()
            diagnostics = (prepare(folder, config.workers, host=config.host, n=config.clients if plan and plan.get("lab") else None,
                                   detail=bool(getattr(config, "studio_groups", ())))
                           if prepare is docker_prepare else prepare(folder, config.workers))
            print(f'RAC · Docker e intérprete verificados para {config.workers} workers', flush=True)
            controlled = bool(plan and plan.get("approval_required"))
            teams_ready_by = time.monotonic() + TEAM_READY_TIMEOUT
            udp_ready_by = register_started = 0.
            last_state = None
            next_status = 0.
            with terminal_display() as draw:
                while True:
                    now = time.monotonic()
                    if publisher and publisher.cancelled.is_set():
                        raise StudioCancelled(CANCELLATION)
                    decision = "wait"
                    if link:
                        try:
                            decision = link.request("decision", timeout=.5)["decision"]
                        except StudioCancelled:
                            raise
                        except (OSError, ValueError):
                            pass
                    if decision == "cancel":
                        raise StudioCancelled(CANCELLATION)
                    if process is None and (not controlled or decision == "start"):
                        manifest = gate.claim_start()
                        if manifest is not None:
                            write_json(folder/'manifest.json', manifest.document)
                            broker = Broker(folder, manifest)
                            print(f'RAC · Manifiesto validado · {config.generators} equipos por TCP · SHA-256 {manifest.digest}', flush=True)
                            draw(server_lines(snapshot(), gate.status(), notice=ready_notice))
                            process = launch(config, folder, manifest)
                            udp_ready_by = time.monotonic() + UDP_READY_TIMEOUT
                    if process is None and now >= teams_ready_by:
                        control = gate.status()
                        missing = [pc for pc in control['participants'] if pc not in control['prepared']]
                        if missing:
                            raise RuntimeError('Agotada la espera de equipos preparados: ' + ', '.join(missing))
                    stats = snapshot()
                    server = stats.get('server', {})
                    returncode = process.poll() if process is not None else None
                    if gate.phase == 'arrancando':
                        if server.get('error'):
                            raise RuntimeError(server['error'])
                        if returncode is not None:
                            raise RuntimeError(f'Docker salió con código {returncode} antes de autorizar REGISTRO. '
                                               f"Consulta {folder/'docker.log'}")
                        if server.get('ready'):
                            if not matching_udp(server, config.workers, config.udp_port):
                                raise RuntimeError('ready.json anuncia un runtime, número de workers o puerto distinto del plan')
                            gate.set_phase('registro')
                            register_started = now
                            receivers = server.get('active_receivers_at_ready')
                            print(f'RAC · UDP {config.host}:{config.udp_port} escuchando · REGISTRO autorizado'
                                  + (f' · {receivers}/{config.workers} receptores activos' if receivers else ''), flush=True)
                        elif now >= udp_ready_by:
                            raise RuntimeError(f'Docker no publicó ready.json en {UDP_READY_TIMEOUT} s. '
                                               f"Consulta {folder/'docker.log'}")
                    if returncode is not None:
                        if finished is None:
                            code = returncode
                            if code == 0 and server.get('final'):
                                gate.set_phase('finalizado')
                            else:
                                gate.set_phase('fallido', server.get('error') or
                                               f'Docker salió con código {code} sin informe válido')
                            finished = time.monotonic()
                            if not server.get('final'):
                                code = code or 1
                        if stats['global_data'].get('final') and complete_at is None:
                            complete_at = time.monotonic()
                        now = time.monotonic()
                        if (complete_at is not None and now-complete_at>=final_grace
                                or now-finished>=final_grace+20):
                            break
                    control = gate.status()
                    notice = ready_notice if gate.phase == 'arrancando' else None
                    if (gate.phase == 'registro' and now - register_started >= STATUS_INTERVAL
                            and not server.get('assigned')):
                        notice = 'AVISO · REGISTRO autorizado por TCP. Esperando el primer REGISTRO UDP válido'
                    state = (gate.phase, server.get('state'), control['connected'], control['prepared'], notice)
                    if sys.stdout.isatty() or state != last_state or now >= next_status:
                        draw(server_lines(stats,control,notice=notice))
                        last_state, next_status = state, now + STATUS_INTERVAL
                    time.sleep(1)
        except (KeyboardInterrupt, StudioCancelled) as exc:
            code = 130
            gate.set_phase('fallido', str(exc) or 'sesión cancelada en el servidor')
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            launcher_error = str(exc)
            gate.set_phase('fallido', launcher_error)
            print(f'RAC · ERROR · {launcher_error}', file=sys.stderr, flush=True)
            time.sleep(min(final_grace, HEARTBEAT_SECONDS * 2))
        finally:
            try:
                if process is not None and (process.poll() is None or code==130):
                    stop(process,manifest)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                cleanup_error = f'Error al detener Docker: {exc}'
                launcher_error = f'{launcher_error}. {cleanup_error}' if launcher_error else cleanup_error
                gate.set_phase('fallido', launcher_error)
                code = 1
            finally:
                httpd.shutdown()
                thread.join(timeout=5)
    stats = snapshot()
    if code == 0 and not stats.get('global_data', {}).get('administrative'):
        code = 1
        gate.set_phase('fallido', 'no se completó la reconciliación de los informes finales')
    stats['control'] = gate.status()
    if launcher_error:
        stats.setdefault('server', {})['error'] = launcher_error
    if plan:
        stats.update(session=run_id, digest=plan["digest"])
        if manifest is None:
            write_json(folder/'manifest.json', plan["manifest"])
    write_json(folder/'snapshot.json',stats)
    if publisher:
        if cleanup_error:
            try:
                link.request("status", dict(state="Fallido", error=cleanup_error), timeout=2)
            except (OSError, ValueError):
                pass
        publisher.finish(final_clock=False, failed=code != 0)
        if not cleanup_error:
            link.confirm_stop()
    output(server_lines(stats,stats['control'],final=True),sys.stdout)
    print(f'Informes: {folder}',flush=True)
    return code
