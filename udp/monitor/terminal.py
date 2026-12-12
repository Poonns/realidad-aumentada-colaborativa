"""Presentación del coordinador RAC. Lee snapshots, sin I/O de red ni UDP."""
from contextlib import contextmanager
import os
import shutil
import sys
import textwrap
import time


GLOBAL_GRACE = 30
REDRAW = 1
SECTIONS = ('RAC MONITOR', 'LOCAL', 'PROCESOS', 'EQUIPOS', 'GLOBAL', 'RESUMEN')


def number(value, digits=0):
    if value is None:
        return '-'
    return f'{value:,.{digits}f}'.translate(str.maketrans(',.', '.,'))


def unit(value, suffix, digits=1):
    return '-' if value is None else f'{number(value, digits)} {suffix}'


def memory(value):
    return unit(value / 1024 if value is not None else None, 'MiB')


def remaining(total, count):
    return max(0, total - count) if total is not None and count is not None else None


def fraction(count, total):
    return f'{number(count)} / {number(total)}'


def rtt(data):
    samples = data.get('rtt', {})
    return ' / '.join(number(samples.get(name), 2) for name in ('mean_ms', 'p95_ms', 'p99_ms', 'p999_ms'))


def progress(data):
    total = data.get('expected')
    complete, expired = data.get('complete'), data.get('expired')
    return 100 * (complete + expired) / total if total and complete is not None and expired is not None else None


def global_state(snapshot):
    upstream = snapshot.get('upstream') or {}
    data = dict(upstream.get('global_data') or {})
    server = upstream.get('server') or {}
    for key in ('registered', 'started', 'rate'):
        if server.get(key) is not None:
            data[key] = server[key]
    label = 'Informe global disponible al cierre'
    if upstream:
        label = server.get('state') or 'Recibiendo muestras'
        if not snapshot.get('telemetry_connected') or server.get('stale'):
            label += ' (última muestra, sin actualización)'
        reporting = upstream.get('reporting_processes')
        expected = upstream.get('expected_processes')
        if reporting is not None and expected is not None:
            label += f' · {reporting}/{expected} procesos reportando'
    return data, server, label


def process_lines(processes, width):
    n = number
    columns = ('Proceso', 'Estado', 'Asignados', 'Registro', 'INICIO', 'CPU', 'RSS pico')
    header = '{:<12} {:<16} {:>8} {:>8} {:>8} {:>7} {:>9}'
    if width >= 74:
        yield header.format(*columns)
    for row in processes:
        name = str(row.get('id', '-'))
        state = str(row.get('state', '-'))
        cpu = unit(row.get('cpu_average' if row.get('final') else 'cpu_percent'), '%')
        rss = memory(row.get('rss_peak_kib'))
        assigned, registered, started = (n(row.get(k)) for k in ('assigned', 'registered', 'started'))
        if width >= 74:
            yield header.format(name, state, assigned, registered, started, cpu, rss)
        else:
            yield f'{name} · {state} | {assigned} asignados · {registered} reg. · {started} inicio'
            yield f'  CPU {cpu} · RSS pico {rss}'
        if row.get('error'):
            yield '  ' + str(row['error'])


def live_lines(snapshot, width, elapsed=None, closing=False):
    local = snapshot.get('local') or {}
    remote, server, global_label = global_state(snapshot)
    pc = snapshot.get('pc', '-')
    n = number
    assigned, registered = local.get('assigned'), local.get('registered')
    percent = progress(local)
    bars = max(0, min(20, int((percent or 0)/5)))
    data_time = elapsed if elapsed is not None else local.get('elapsed_s')
    yield f'RAC MONITOR · {pc} | {snapshot.get("session", "-")} | {unit(data_time, "s", 0)}'
    if snapshot.get('synthetic'):
        yield 'Demostración · Datos sintéticos'
    yield '-' * width
    yield f'LOCAL · {pc}'
    yield (f'Clientes {n(assigned)} · Registro {n(registered)} · '
           f'Pendientes {n(remaining(assigned, registered))} · Inicio {n(local.get("started"))}')
    yield (f'Iteraciones {fraction(local.get("complete"), local.get("expected"))} completas'
           f' · {n(local.get("expired"))} expiradas')
    yield f'Progreso [{bars * "#" + (20-bars) * "-"}] {unit(percent, "%", 2)}'
    yield (f'ACK únicos {n(local.get("ack"))} · Pendientes {n(local.get("ack_pending"))}'
           f' · Retransmisiones {n(local.get("retries"))}')
    yield f'{unit(local.get("rate"), "pos/s", 2)} · RTT medio / p95 / p99 / p99,9 {rtt(local)} ms'
    yield f'CPU local {unit(local.get("cpu_percent"), "%")} · RSS pico acumulado {memory(local.get("rss_peak_kib"))}'
    yield 'PROCESOS'
    yield from process_lines(snapshot.get('processes', []), width)
    yield f'GLOBAL · {global_label}'
    if remote or server:
        target = snapshot.get('n')
        yield (f'Clientes {n(target)} · Registro {n(remote.get("registered"))} · '
               f'Inicio {n(remote.get("started"))}')
        yield (f'Iteraciones {fraction(remote.get("complete"), remote.get("expected"))} completas'
               f' · {n(remote.get("expired"))} expiradas')
        yield f'ACK únicos {n(remote.get("ack"))} · Pendientes {n(remote.get("ack_pending"))}'
        yield f'{unit(remote.get("rate"), "pos/s", 2)} · RTT medio / p95 / p99 / p99,9 {rtt(remote)} ms'
        yield (f'Servidor {n(server.get("worker_count"))} workers · CPU {unit(server.get("cpu_percent"), "%")}'
               f' · RSS {memory(server.get("rss_kib"))} · Descartes {n(server.get("drops"))}')
    if not snapshot.get('synthetic'):
        yield 'Esperando el cierre global…' if closing else 'Ctrl+C para detener la ejecución local'


def certificate(value):
    return '-' if value is None else 'Sí' if value else 'No'


def summary_lines(snapshot, width, interrupted=False):
    local = snapshot.get('local') or {}
    remote, server, label = global_state(snapshot)
    pc = snapshot.get('pc', '-')
    yield f'RESUMEN RAC · {pc} | {snapshot.get("session", "-")}'
    if interrupted:
        yield 'Ejecución interrumpida'
    if snapshot.get('synthetic'):
        yield 'Demostración · Datos sintéticos'
    yield f'GLOBAL · {label}'
    if local.get('final') and not remote.get('final'):
        yield 'Reconciliación pendiente de informes finales'

    entries = [('Clientes asignados', lambda d: number(d.get('assigned'))),
               ('Registrados', lambda d: number(d.get('registered'))),
               ('Pendientes de registro', lambda d: number(remaining(d.get('assigned'), d.get('registered')))),
               ('Iniciados', lambda d: number(d.get('started'))),
               ('Iteraciones completas', lambda d: fraction(d.get('complete'), d.get('expected'))),
               ('Iteraciones expiradas', lambda d: number(d.get('expired'))),
               ('Integridad', lambda d: unit(d.get('percent'), '%', 5)),
               ('ACK únicos', lambda d: fraction(d.get('ack'), d.get('ack_expected'))),
               ('ACK pendientes', lambda d: number(d.get('ack_pending'))),
               ('Retransmisiones POSICION', lambda d: number(d.get('retries'))),
               ('Posiciones/s', lambda d: number(d.get('rate'), 2)),
               ('RTT medio', lambda d: unit(d.get('rtt', {}).get('mean_ms'), 'ms', 2)),
               ('RTT p95', lambda d: unit(d.get('rtt', {}).get('p95_ms'), 'ms', 2)),
               ('RTT p99', lambda d: unit(d.get('rtt', {}).get('p99_ms'), 'ms', 2)),
               ('RTT p99,9', lambda d: unit(d.get('rtt', {}).get('p999_ms'), 'ms', 2)),
               ('Métricas confirmadas', lambda d: number(d.get('metrics'))),
               ('Tiempo de registro', lambda d: unit(d.get('registration_s'), 's')),
               ('Tiempo DATA', lambda d: unit(d.get('data_s'), 's')),
               ('Tiempo total', lambda d: unit(d.get('elapsed_s'), 's')),
               ('Cierre administrativo', lambda d: certificate(d.get('administrative'))),
               ('Certificado estricto', lambda d: certificate(d.get('strict'))),
               ('Criterio de campaña', lambda d: certificate(d.get('campaign')))]
    labels = (f'{pc} · Local', 'Sesión global')
    values = [(key, fmt(local), fmt(remote)) for key, fmt in entries]
    left = max(len(a) for a, _, _ in values)
    middle = max(len(labels[0]), *(len(b) for _, b, _ in values))
    right = max(len(labels[1]), *(len(c) for _, _, c in values))
    table_width = left + middle + right + 6
    if table_width <= width:
        fmt = f'{{:<{left}}} | {{:>{middle}}} | {{:>{right}}}'
        yield fmt.format('Métrica', *labels)
        yield '-' * table_width
        for item in values:
            yield fmt.format(*item)
    else:
        for index, heading in enumerate(labels, start=1):
            yield heading
            for row in values:
                yield f'  {row[0]}  {row[index]}'
    yield f'LOCAL · CPU {unit(local.get("cpu_percent"), "%")} · RSS pico acumulado {memory(local.get("rss_peak_kib"))}'
    if server:
        yield (f'SERVIDOR · CPU {unit(server.get("cpu_percent"), "%")} · RSS {memory(server.get("rss_kib"))}'
               f' · Grupos {number(server.get("groups"))} · Descartes UDP {number(server.get("drops"))}')
    yield 'PROCESOS'
    yield from process_lines(snapshot.get('processes', []), width)


@contextmanager
def console_updates(stream):
    if not stream.isatty() or os.environ.get('TERM') == 'dumb':
        yield False
        return
    if sys.platform == 'win32':
        import ctypes
        from ctypes import wintypes
        import msvcrt

        handle = wintypes.HANDLE(msvcrt.get_osfhandle(stream.fileno()))
        mode = wintypes.DWORD()
        console = ctypes.windll.kernel32
        if not console.GetConsoleMode(handle, ctypes.byref(mode)) or not console.SetConsoleMode(handle, mode.value | 4):
            yield False
            return
        try:
            yield True
        finally:
            console.SetConsoleMode(handle, mode.value)
    else:
        yield True


def safe_lines(lines, width):
    for line in lines:
        printable = ''.join(c if c.isprintable() else ' ' for c in line)
        yield from textwrap.wrap(printable, width=width) or ['']


def output(lines, stream):
    text = '\n'.join(lines) + '\n'
    if stream.encoding:
        text = text.encode(stream.encoding, errors='replace').decode(stream.encoding)
    stream.write(text)
    stream.flush()


def terminal_size():
    size = shutil.get_terminal_size((100, 30))
    return max(1, size.columns - 1), size.lines


@contextmanager
def terminal_display(stream=None):
    stream = sys.stdout if stream is None else stream
    with console_updates(stream) as ansi:
        last_lines = None

        def draw(lines):
            nonlocal last_lines
            width, height = terminal_size()
            lines = list(safe_lines(lines, width))
            if not ansi and lines == last_lines:
                return
            last_lines = lines
            if ansi and len(lines) >= height:
                note = 'Amplía la terminal para ver todos los bloques.'
                lines = lines[:max(0, height-2)] + [note[:width]]
            if ansi and 'NO_COLOR' not in os.environ:
                lines = [f'\x1b[1;36m{line}\x1b[0m' if line.startswith(SECTIONS) else line for line in lines]
            if ansi:
                lines[0] = '\x1b[H\x1b[J' + lines[0]
            output(lines, stream)

        if ansi:
            output(['\x1b[?1049h\x1b[?25l'], stream)
        try:
            yield draw
        finally:
            if ansi:
                output(['\x1b[?25h\x1b[?1049l'], stream)


def watch(runner, *, exit_when_done=False, stream=None):
    stream = sys.stdout if stream is None else stream
    with terminal_display(stream) as draw:
        last_snapshot = None
        grace = None
        while True:
            snapshot = runner.snapshot()
            now = time.monotonic()
            done = runner.done.is_set()
            if done:
                upstream = snapshot.get('upstream') or {}
                remote = upstream.get('global_data') or {}
                server = upstream.get('server') or {}
                if (getattr(runner, "studio_cancelled", False) or exit_when_done or any(p.poll() not in (None, 0) for p in runner.children.values())
                        or (server.get('final') and (not server.get('administrative') or remote.get('final')))):
                    break
                if grace is None:
                    grace = now + GLOBAL_GRACE
                if now >= grace:
                    break
            if stream.isatty() or snapshot is not last_snapshot:
                width, _ = terminal_size()
                elapsed = None if done else now - runner.started
                draw(live_lines(snapshot, width, elapsed, done))
                last_snapshot = snapshot
            time.sleep(REDRAW)


def show(snapshot, *, final=False, interrupted=False, stream=None):
    stream = sys.stdout if stream is None else stream
    width, _ = terminal_size()
    lines = summary_lines(snapshot, width, interrupted) if final else live_lines(snapshot, width)
    output(safe_lines(lines, width), stream)


def server_lines(snapshot, control, *, notice=None, final=False):
    server = snapshot.get('server', {})
    data = snapshot.get('global_data', {})
    pcs = snapshot.get('pcs', {})
    connected = control['connected']
    prepared = control.get('prepared', connected)
    teams = control.get('teams', {})
    participants = control['participants']
    phase = control['phase']
    title = 'RESUMEN RAC' if final else 'RAC MONITOR'
    yield f'{title} · SERVIDOR | {snapshot["session"]}'
    if notice:
        yield notice
    elif not server.get('ready'):
        if phase == 'esperando':
            yield (f'{len(connected)}/{len(participants)} equipos conectados · '
                   f'{len(prepared)}/{len(participants)} preparados')
            missing = [pc for pc in participants if pc not in prepared]
            if missing:
                yield 'Esperando preparación de ' + ', '.join(missing)
        else:
            yield phase.upper()
    else:
        yield f'{server.get("state", phase.upper())} · {len(connected)}/{len(participants)} equipos conectados'
    yield 'EQUIPOS'
    for pc in participants:
        p = pcs.get(pc, {})
        team = teams.get(pc, {})
        if p.get('final'):
            state = 'finalizado' if p.get('administrative') else 'incompleto'
        elif pc not in connected:
            state = 'pendiente'
        elif server.get('ready'):
            state = 'esperando informe'
        else:
            state = 'preparado' if pc in prepared else 'comprobando'
        address = team.get('address')
        suffix = f' · {address}' if address else ''
        yield f'{pc} · {state}{suffix} · {number(team.get("clients", p.get("assigned")))} clientes'
    yield 'GLOBAL'
    yield (f'Clientes {number(snapshot.get("n"))} · Registro {number(server.get("registered"))}'
           f' · INICIO {number(server.get("started"))} · Grupos {number(server.get("groups"))}')
    if server.get('ready') and not server.get('final'):
        yield (f'Reenvíos UDP en DATA {number(server.get("forwarded"))}'
               f' · {unit(server.get("forwarded_rate"), "mensajes/s", 2)} · Iteraciones exactas al cierre')
    if server.get('final'):
        yield f'Iteraciones {fraction(data.get("complete"),data.get("expected"))} · Expiradas {number(data.get("expired"))}'
        yield f'ACK {number(data.get("ack"))} · Pendientes {number(data.get("ack_pending"))} · Retransmisiones {number(data.get("retries"))}'
        yield f'{unit(data.get("rate"),"pos/s",2)} · RTT medio / p95 / p99 / p99,9 {rtt(data)} ms'
    yield (f'CPU {unit(server.get("cpu_percent"),"%")} · RSS {memory(server.get("rss_kib"))}'
           f' · Descartes UDP {number(server.get("drops"))}')
    worker_count = server.get('worker_count') or control.get('workers', 16)
    yield f'PROCESOS · WORKERS ({number(worker_count)})'
    workers = {row['id']:row for row in server.get('workers', [])}
    for first in range(0, worker_count, 4):
        cells=[]
        for w in range(first, min(first+4, worker_count)):
            worker=workers.get(w)
            if not worker:
                state = '—'
            elif server.get('final'):
                state = 'fin'
            else:
                state = 'DATA' if worker.get('data_rx') else 'esc.'
            cpu=unit(worker.get('cpu_percent') if worker else None,'%',0)
            cells.append(f'W{w:02d} {state:4} {cpu:>5}')
        yield '   '.join(cells)
    if final or server.get('final'):
        yield (f'Cierre administrativo {certificate(data.get("administrative"))}'
               f' · Estricto {certificate(data.get("strict"))} · Campaña {certificate(data.get("campaign"))}')
        if server.get('administrative') and not data.get('final'):
            yield 'Reconciliación pendiente de informes finales'
        yield (f'Integridad {unit(data.get("percent"),"%",5)} · REGISTRO {unit(data.get("registration_s"),"s")}'
               f' · DATA {unit(data.get("data_s"),"s")}'
               f' · Total {unit(data.get("elapsed_s"),"s")}')
    if error := control.get('error') or server.get('error'):
        yield f'ERROR · {error}'
