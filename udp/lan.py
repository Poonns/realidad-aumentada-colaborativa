"""RAC LAN: manifiesto compartido, arranque independiente y verificación posterior."""
from __future__ import annotations

import argparse
import ipaddress
import json
import math
import os
import signal
from pathlib import Path
import subprocess
import sys
import uuid

from core.distributed_config import CLIENT_MODES, DEFAULT_LOAD, RunManifest, make_manifest
from core.protocol import integer
from core.lan_runtime import check_generator_capacity
from core.runtime import percentiles, positive, write_json
from core.udp_batch import add_batch_arguments, batch_arguments
from lab import ROOT, certify, read
from lan_diagnostics import application_datagram_balance, generator_diagnostics, server_diagnostics


def manifest_command(args):
    path = Path(args.out)
    if path.exists():
        raise ValueError('el manifiesto ya existe; elige otro archivo para una sesión nueva')
    integer(args.clients, 'clientes', 1)
    settings = dict(neighbors=args.neighbors, iterations=args.iterations,
                    client_mode=args.client_mode, clients_per_socket=args.clients_per_socket,
                    batch=batch_arguments(args))
    load = {key: getattr(args, key) for key in DEFAULT_LOAD}
    session = args.session or uuid.uuid4().hex
    if args.counts:
        if len(args.counts) > 5:
            raise ValueError('el perfil LAN admite hasta cinco generadores')
        doc = dict(session=session, n=args.clients, v=args.neighbors, i=args.iterations, load=load,
                   client_mode=args.client_mode, generators=[dict(id=f'g{index}', clients=count)
                       for index, count in enumerate(args.counts, 1)])
        if args.clients_per_socket is not None:
            doc['clients_per_socket'] = args.clients_per_socket
        if settings['batch'] is not None:
            doc['batch'] = settings['batch']
        manifest = RunManifest.parse(doc)
    else:
        manifest = make_manifest(args.clients, args.generators or 1, session, **settings, **load)
    write_json(path, manifest.document)
    print(json.dumps(dict(manifest=str(path), session=session, sha256=manifest.digest,
        generators={spec.id: spec.clients for spec in manifest.generators}), ensure_ascii=False))
    return 0


def docker_run(manifest, output):
    # --mount no interpreta el ':' de las rutas de Windows como un separador.
    if ',' in str(manifest) or ',' in str(output):
        raise ValueError('los paths de volúmenes Docker para RAC no deben contener comas')
    command = ['docker', 'run', '--rm', '--pull=never', '--ulimit', 'nofile=65536:65536']
    if os.name == 'posix':
        command += ['--user', f'{os.getuid()}:{os.getgid()}']
    return command + ['--mount', f'type=bind,source={manifest},target=/config/manifest.json,readonly',
        '--mount', f'type=bind,source={output},target=/results']


def bind_output(args, manifest):
    output = Path(args.out).resolve()
    output.mkdir(parents=True, exist_ok=False)
    return output, dict(session=manifest.session, manifest_sha256=manifest.digest)


def execute(command):
    # El lanzador reenvía SIGTERM también cuando solo se señaliza su PID.
    with subprocess.Popen(command, cwd=ROOT) as child:
        def stop(signum, _frame):
            if child.poll() is None:
                child.send_signal(signum)

        previous = signal.signal(signal.SIGTERM, stop)
        try:
            return child.wait()
        finally:
            signal.signal(signal.SIGTERM, previous)


def server_command(args):
    manifest_path = Path(args.manifest).resolve(strict=True)
    manifest = RunManifest.read(manifest_path)
    bind_ip = ipaddress.IPv4Address(args.bind_ip)
    output, config = bind_output(args, manifest)
    write_json(output/'manifest.json', manifest.document)
    write_json(output/'config.json', dict(**config, workers=args.workers, port=args.port,
        bind_ip=str(bind_ip), mode='lan'))
    # Reservar los destinos locales de informes antes del arranque y del cierre remoto.
    for spec in manifest.generators:
        (output/spec.id).mkdir()
    server = output/'server'
    server.mkdir()
    command = docker_run(output/'manifest.json', server)
    if args.container_name:
        command += ['--name', args.container_name]
    command += ['--publish', f'{bind_ip}:{args.port}:{args.port}/udp', args.image,
        '--manifest', '/config/manifest.json', '--host', '0.0.0.0', '--port', str(args.port),
        '--workers', str(args.workers), '--deadline', str(args.deadline), '--benchmark', '--lan',
        '--start-publication', args.start_publication, '--architecture', args.architecture,
        '--minimum-vm-available-mib', str(args.minimum_vm_available_mib),
        '--ready-file', '/results/ready.json', '--live-file', '/results/live.json',
        '--result', '/results/server.json']
    if args.observe_ack_batch:
        command.append('--observe-ack-batch')
    if args.trace_udp:
        command.append('--trace-udp')
    if args.trace_paths:
        command.append('--trace-paths')
    if args.w0_helpers:
        command += ['--w0-helpers', str(args.w0_helpers)]
    print(f'RAC LAN · {manifest.session} · {manifest.n} clientes · {len(manifest.generators)} generadores'
          f' · UDP {bind_ip}:{args.port}', flush=True)
    return execute(command)


def generator_command(args):
    manifest_path = Path(args.manifest).resolve(strict=True)
    manifest = RunManifest.read(manifest_path)
    name = 'g' + args.generator_id if args.generator_id.isdecimal() else args.generator_id
    spec = manifest.generator(name)
    if args.clients is not None and args.clients != spec.clients:
        raise ValueError(f'{name} exige {spec.clients} clientes locales según el manifiesto')
    if args.transport == 'native' and sys.platform not in ('darwin', 'linux'):
        raise ValueError('el generador nativo requiere macOS o Linux; usa --transport docker')
    excluded = getattr(args, 'exclude_udp_port', ())
    if excluded and (args.transport != 'native' or sys.platform != 'darwin'):
        raise ValueError('--exclude-udp-port solo se puede garantizar en macOS nativo por LAN')
    if args.bind_ports is not None:
        if args.transport != 'native':
            raise ValueError('--bind-ports solo se admite para el generador nativo')
        check_generator_capacity(manifest.socket_count(spec.clients), bind_ports=args.bind_ports)
    if args.port_range and args.transport != 'docker':
        raise ValueError('--port-range solo se admite para Docker')
    if args.port_range:
        low, high = args.port_range
        if not 1024 <= low < high <= 65535 or manifest.socket_count(spec.clients) + 1 > high - low + 1:
            raise ValueError('rango efímero inválido o pequeño para N local más el socket de control')
    keepalive = args.nat_keepalive
    if keepalive != 0:
        positive(keepalive, 'nat-keepalive')
        if keepalive < 1:
            raise ValueError('nat-keepalive mínimo: 1 s (0 lo desactiva)')
    output, _ = bind_output(args, manifest)
    if args.transport == 'docker':
        command = docker_run(manifest_path, output)
        if args.port_range:
            command += ['--sysctl', f'net.ipv4.ip_local_port_range={low} {high}']
        command += [args.image]
        manifest_arg, result = '/config/manifest.json', '/results'
    else:
        command = [sys.executable, '-B', '-m', 'core.generator_profile']
        manifest_arg, result = str(manifest_path), output.as_posix()
    command += ['--usage', result+'/usage.json', '--', '--manifest', manifest_arg,
        '--host', args.server_ip, '--port', str(args.port), '--generator-id', name,
        '--local-clients', str(spec.clients), '--deadline', str(args.deadline),
        '--timeout', str(args.deadline), '--completion-mode', 'remote', '--benchmark',
        '--observe', '--export-samples', '--lan', '--nat-keepalive', str(keepalive),
        '--result', result+'/generator.json']
    if args.bind_ports is not None:
        command += ['--bind-ports', *map(str, args.bind_ports)]
    for port in excluded:
        command += ['--exclude-udp-port', str(port)]
    if args.receive_buffer is not None:
        command += ['--receive-buffer', str(args.receive_buffer)]
    if args.observe_ack_batch:
        command.append('--observe-ack-batch')
    if args.trace_udp:
        command.append('--trace-udp')
    if args.trace_paths:
        command.append('--trace-paths')
    return execute(command)


def sample_rows(report, count, errors, name):
    samples = report.get('latency_samples_ms')
    if (not isinstance(samples, list) or len(samples) != count
            or any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in samples)):
        errors.append(f'{name}: muestras RTT ausentes o incoherentes')
        return []
    return samples


def summarize(folder):
    manifest = RunManifest.read(folder/'manifest.json')
    server = read(folder/'server/server.json') or {}
    generators = {spec.id: read(folder/spec.id/'generator.json') or {} for spec in manifest.generators}
    errors = []
    verified = {}
    expiry = manifest.position_expiry
    completion_key = 'administrative_complete' if expiry else 'simulation_complete'
    if server.get(completion_key) is True and all(g.get('success') is True for g in generators.values()):
        try:
            verified = certify(folder, [], lan=True)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            errors.append(f'informe de integridad mal formado: {exc}')
        errors.extend(verified.get('errors', []))
    else:
        if not server.get(completion_key):
            errors.append('servidor: '+str(server.get('error') or 'falta un resultado completo'))
        for name, report in generators.items():
            if not report.get('success'):
                errors.append(f'{name}: {report.get("error") or "falta un resultado completo"}')
    generation = {}
    pooled = []
    for spec in manifest.generators:
        g = generators[spec.id]
        stats = g.get('counters', {})
        expected_iterations = spec.clients * manifest.i
        if g.get('success'):
            n_samples = g.get('completed_iterations') if expiry else expected_iterations
            samples = sample_rows(g, n_samples, errors, spec.id)
            pooled.extend(samples)
        udp = g.get('udp_namespace_delta') or {}
        usage = read(folder/spec.id/'usage.json') or {}
        expired_positions = g.get('expired_positions')
        missing_at_expiry = (sum(row['missing_acks'] for row in expired_positions)
                             if isinstance(expired_positions, list) and all(
                                 isinstance(row, dict) and type(row.get('missing_acks')) is int
                                 for row in expired_positions) else None)
        generation[spec.id] = dict(registered=g.get('registered_clients'), expected_clients=spec.clients,
            state=(server.get('lan_generators') or {}).get(spec.id, {}).get('state'),
            completed_iterations=g.get('completed_iterations'), expected_iterations=expected_iterations,
            expired_iterations=g.get('expired_iterations'),
            acks_missing_at_expiry=missing_at_expiry,
            position_timeouts=g.get('position_timeouts'),
            position_retransmissions=g.get('position_retransmissions'),
            ack_unique=stats.get('ack_unique'), expected_acks=expected_iterations*(manifest.v-1),
            metrics_confirmed=g.get('metrics_confirmed_clients'), rtt=g.get('latency'),
            retransmissions=stats.get('retransmissions'), timeouts=stats.get('timeouts'),
            duplicates={key: stats.get(key) for key in ('ack_duplicates', 'position_duplicates',
                'registration_duplicates', 'metrics_duplicates')},
            protocol_errors=stats.get('protocol_errors'), socket_errors=stats.get('socket_errors'),
            protocol_rejections=g.get('protocol_rejections'),
            drops_receive_os=udp.get('RcvbufErrors'), control_local=g.get('control_endpoint'),
            control_observed=g.get('control_observed_endpoint'), error=g.get('error'),
            cpu_percent=usage.get('cpu_percent'), peak_rss_kib=usage.get('peak_rss_kib'))
    valid = verified.get('valid', False) and not errors
    administrative = verified.get('administrative_complete', False) and not errors
    reportable = administrative if expiry else valid
    coverage = {}
    received = sum(g['ack_unique'] for g in generation.values()) if reportable else None
    expected = manifest.n*manifest.i*(manifest.v-1)
    if expiry:
        complete = server.get('completed_iterations')
        workers = [*server.get('workers', []), server.get('coordinator') or {}]
        worker_wires = [row['udp_batch'] for row in workers if row.get('udp_batch')]
        server_wire = ({key: sum(w[key] for w in worker_wires) for key in ('physical_tx', 'physical_rx')}
                       if worker_wires else None)
        wire_counts = {}
        for name, data in [('server', server_wire),
                           *((name, g.get('udp_batch')) for name, g in generators.items())]:
            if not data:
                continue
            control = generators.get(name, {}).get('control_counters') or {}
            wire_counts[name] = dict(tx=data['physical_tx'] + control.get('datagrams_sent', 0),
                                     rx=data['physical_rx'] + control.get('datagrams_received', 0))
        coverage = dict(expired_iterations=server.get('expired_iterations'),
                        missing_acks=expected-received if received is not None else None,
                        acks_missing_at_expiry=expected-received if reportable else None,
                        iteration_completion_percent=100*complete/(manifest.n*manifest.i) if reportable else None,
                        ack_coverage_percent=(100*received/expected if expected else 100.0) if reportable else None,
                        position_timeouts=sum(g['position_timeouts'] for g in generation.values()) if reportable else None,
                        position_retransmissions=sum(g['position_retransmissions'] for g in generation.values()) if reportable else None,
                        physical_datagram_totals=wire_counts,
                        server_cpu_percent=(server.get('telemetry') or {}).get('process_cpu_percent'),
                        server_udp_drops_by_worker={row['worker']: row['socket_observed'].get('drops')
                            for row in server.get('workers', []) if 'socket_observed' in row})
        keys = ('completed_iterations', 'expired_iterations', 'ack_unique', 'acks_missing_at_expiry',
                'position_retransmissions', 'position_timeouts')
        if all(type(g[key]) is int for g in generation.values() for key in keys):
            observed = {key: sum(g[key] for g in generation.values()) for key in keys}
            completed, expired = observed['completed_iterations'], observed['expired_iterations']
            planned = manifest.n * manifest.i
            observed['unsettled_iterations'] = planned - completed - expired
            observed['missing_acks_vs_plan'] = expected - observed['ack_unique']
            observed['iteration_completion_percent'] = 100 * completed / planned
            observed['ack_coverage_percent'] = 100 * observed['ack_unique'] / expected if expected else 100.0
            coverage['generator_observed_totals'] = observed
    # Los relojes monótonos de S y G viven en máquinas distintas.
    return dict(status='VALIDADA' if valid else 'FINALIZADA_CON_EXPIRACIONES' if reportable else 'INCOMPLETA',
        valid=valid, administrative_complete=administrative, errors=errors, **coverage,
        stable_for_growth=reportable and verified.get('stable_for_growth', False),
        session=manifest.session, manifest_sha256=manifest.digest, n=manifest.n, v=manifest.v,
        i=manifest.i, generator_count=len(generators), generators=generation,
        client_mode=manifest.client_mode, clients_per_socket=manifest.clients_per_socket,
        expected_acks_per_client=manifest.i*(manifest.v-1),
        physical_client_endpoints=verified.get('physical_client_endpoints'),
        physical_sockets_by_generator=verified.get('physical_sockets_by_generator'),
        mixed_socket_groups=verified.get('mixed_socket_groups'),
        udp_batch=verified.get('udp_batch'), physical_udp=verified.get('physical_udp'),
        registered_clients=server.get('registered_clients'), started_clients=server.get('started_clients'),
        completed_iterations=server.get('completed_iterations'), expected_iterations=manifest.n*manifest.i,
        ack_unique=received, expected_acks=expected,
        metrics_confirmed=sum(g['metrics_confirmed'] for g in generation.values()) if reportable else None,
        group_done_acks=server.get('group_done_acks'), groups_finished=server.get('groups_finished'),
        rtt_global=percentiles(pooled) if reportable else None,
        simulation_seconds=server.get('simulation_seconds'), total_seconds=server.get('total_seconds'),
        diagnostics=dict(server=server_diagnostics(server),
            generators={name: generator_diagnostics(report) for name, report in generators.items()},
            application_datagram_balance=(application_datagram_balance(server, tuple(generators.values()))
                                          if reportable else None)),
        position_per_second=verified.get('position_per_second') if reportable else None,
        server_forwarded_per_second=server.get('data_tx_per_second') if reportable else None,
        server_data_rx_per_second=server.get('data_rx_per_second') if reportable else None,
        server_counters=server.get('counters'), workers=server.get('workers'),
        server_peak_rss_kib=(server.get('telemetry') or {}).get('peak_rss_kib'),
        mixed_groups=verified.get('mixed_groups'), endpoint_pairs_checked=verified.get('endpoint_pairs_checked'),
        nat_endpoint_mismatches=verified.get('nat_endpoint_mismatches'), nat_examples=verified.get('nat_examples'))


def report_command(args):
    folder = Path(args.out)
    report = summarize(folder)
    write_json(folder/'resumen-lan.json', report)
    print(json.dumps({key: value for key, value in report.items() if key not in ('workers', 'diagnostics')},
        ensure_ascii=False, indent=2))
    return 0 if report['valid'] else 1


def port(value):
    number = int(value)
    if not 1 <= number <= 65535:
        raise argparse.ArgumentTypeError('puerto fuera de 1–65535')
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest='role', required=True)
    manifest = actions.add_parser('manifest', help='preparar el manifiesto de la sesión')
    manifest.add_argument('--out', required=True)
    manifest.add_argument('--clients', type=int, required=True)
    distribution = manifest.add_mutually_exclusive_group()
    distribution.add_argument('--generators', type=int, choices=range(1, 6))
    distribution.add_argument('--counts', nargs='+', type=int, metavar='N_LOCAL')
    manifest.add_argument('--session')
    manifest.add_argument('--client-mode', choices=CLIENT_MODES, default='independent')
    manifest.add_argument('--clients-per-socket', type=int)
    add_batch_arguments(manifest)
    manifest.add_argument('-V', '--neighbors', type=int, default=25)
    manifest.add_argument('-I', '--iterations', type=int, default=5)
    for key, value in DEFAULT_LOAD.items():
        manifest.add_argument('--'+key.replace('_', '-'), type=type(value),
            default=32000 if key == 'request_rate' else value)
    manifest.set_defaults(handler=manifest_command)
    server = actions.add_parser('server', help='servidor Linux en Docker con UDP publicado')
    generator = actions.add_parser('generator', help='generador independiente')
    for role in (server, generator):
        role.add_argument('--manifest', required=True)
        role.add_argument('--out', required=True, help='directorio local nuevo')
        role.add_argument('--port', type=port, default=8888)
        role.add_argument('--deadline', type=float, default=600)
    server.add_argument('--workers', type=int, choices=(6, 8, 16), default=6)
    server.add_argument('--bind-ip', default='0.0.0.0', help='IPv4 del host donde publicar UDP')
    server.add_argument('--image', default='arc-udp-server:final')
    server.add_argument('--container-name', help='nombre exclusivo para supervisar esta ejecución')
    server.add_argument('--minimum-vm-available-mib', type=int, default=1024)
    server.add_argument('--start-publication', choices=('shared', 'broadcast'), default='shared')
    server.add_argument('--architecture', choices=('reuseport','separated','balanced','assist'), default='reuseport')
    server.add_argument('--observe-ack-batch', action='store_true')
    server.add_argument('--trace-udp', action='store_true')
    server.add_argument('--trace-paths', action='store_true')
    server.add_argument('--w0-helpers', type=int, choices=(0, 1, 2), default=0)
    server.set_defaults(handler=server_command)
    generator.add_argument('--server-ip', required=True, help='IPv4 o nombre DNS del PC servidor')
    generator.add_argument('--generator-id', required=True, help='1 o g1, etc.')
    generator.add_argument('--clients', type=int, help='N local, se contrasta con el manifiesto')
    generator.add_argument('--transport', choices=('native', 'docker'),
        default='docker' if os.name == 'nt' else 'native')
    generator.add_argument('--image', default='arc-udp-generator:final')
    generator.add_argument('--nat-keepalive', type=float, default=10,
        help='intervalo en segundos; 0 desactiva (por defecto 10)')
    generator.add_argument('--receive-buffer', type=int,
                           help='búfer UDP de recepción solicitado por socket de datos (bytes)')
    generator.add_argument('--port-range', type=int, nargs=2, metavar=('DESDE', 'HASTA'))
    generator.add_argument('--bind-ports', type=int, nargs=2, metavar=('DESDE', 'HASTA'),
                           help='puertos UDP locales explícitos del generador nativo')
    generator.add_argument('--exclude-udp-port', type=int, action='append', default=[], metavar='PUERTO',
                           help='puerto UDP que se evita en macOS nativo por LAN, repetible')
    generator.add_argument('--observe-ack-batch', action='store_true')
    generator.add_argument('--trace-udp', action='store_true')
    generator.add_argument('--trace-paths', action='store_true')
    generator.set_defaults(handler=generator_command)
    report = actions.add_parser('report', help='certificar con los JSON de todos los ordenadores')
    report.add_argument('--out', required=True, help='directorio del servidor con informes G copiados')
    report.set_defaults(handler=report_command)
    args = parser.parse_args(argv)
    try:
        if hasattr(args, 'deadline'):
            positive(args.deadline, 'deadline')
        return args.handler(args)
    except (OSError, ValueError) as exc:
        print('RAC LAN · '+str(exc), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == '__main__':
    raise SystemExit(main())
