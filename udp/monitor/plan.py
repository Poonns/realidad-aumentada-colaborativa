"""Participación física y presupuestos inmutables de cada proceso."""
from contextlib import ExitStack
import re
import socket
import sys

from core.distributed_config import RunManifest
from core.lan_runtime import (MAC_LAN_EXCLUDED_UDP_PORTS, check_file_descriptor_capacity,
                              occupied_udp_ports, reserve_udp_sockets)
from core.protocol import integer

GLOBAL_LOAD = dict(request_rate=32000, registration_rate=2000, retry_rate=100,
                   position_window=64, registration_window=64)
DEFAULT_UDP_PORTS = (49152, 65023)
WIDE_UDP_PORTS = (46000, 65023)
MAC_HIGH_CAPACITY_UDP_PORTS = (24000, 65023)
LARGE_CAMPAIGN_UDP_SPARE = 512


def make_plan(n, v, i, session, allocations, registration_timeout=None):
    generators = []
    for pc, (clients, processes) in sorted(allocations.items(), key=lambda item: int(item[0][2:])):
        integer(clients, 'clientes locales', 1)
        integer(processes, 'procesos', 1)
        if processes > clients:
            raise ValueError(f'{pc} necesita al menos un cliente por proceso')
        sockets, tail = divmod(clients, 5)
        if sockets >= processes:
            each, extra = divmod(sockets, processes)
            counts = [5*(each + (j < extra)) for j in range(processes)]
            counts[-1] += tail
        else:
            each, extra = divmod(clients, processes)
            counts = [each + (j < extra) for j in range(processes)]
        generators.extend(dict(id=f'{pc.lower()}-p{j+1}', clients=count)
                          for j, count in enumerate(counts))
    return RunManifest.parse(dict(
        n=n, v=v, i=i, session=session, position_expiry=True, client_mode='multiplexed-batched',
        clients_per_socket=5, batch=dict(max_messages=8, max_bytes=1200, delay_us=500),
        registration_timeout=registration_timeout, load=GLOBAL_LOAD, generators=generators))


def topology(manifest):
    groups = {}
    for spec in manifest.generators:
        match = re.fullmatch(r'(pc[1-9][0-9]*)-p[1-9][0-9]*', spec.id)
        if not match:
            raise ValueError(f'proceso sin puesto de equipo: {spec.id}')
        groups.setdefault(match[1].upper(), []).append(spec)
    return groups


def ranges_for(rows, low, high):
    integer(low, 'primer puerto', 1024)
    integer(high, 'último puerto', low)
    if high > 65535 or high-low+1 < len(rows):
        raise ValueError('intervalo de puertos UDP inválido')
    size = high-low+1
    return {g.id: (low+j*size//len(rows), low+(j+1)*size//len(rows)-1)
            for j,g in enumerate(rows)}


def preflight(manifest, pc, host, port, limits=None, extra_excluded=(), *, local_host='0.0.0.0'):
    teams = topology(manifest)
    if pc not in teams:
        raise ValueError(f'{pc} no figura en el manifiesto')
    rows = teams[pc]
    if not 1 <= port <= 65535:
        raise ValueError('puerto servidor fuera de 1–65535')
    remote = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
    excluded = MAC_LAN_EXCLUDED_UDP_PORTS.union(extra_excluded)
    if any(not 1 <= p <= 65535 for p in excluded):
        raise ValueError('puerto excluido fuera de 1–65535')
    occupied = occupied_udp_ports()
    blocked = occupied | excluded
    required = {g.id: manifest.socket_count(g.clients) + 1 for g in rows}
    count = sum(required.values())
    margin = LARGE_CAMPAIGN_UDP_SPARE if manifest.n >= 160000 else 0
    explicit = limits is not None
    if not explicit:
        wide = len(teams) <= 2 or max(required.values()) * len(rows) > free_ports(DEFAULT_UDP_PORTS, ())
        limits = WIDE_UDP_PORTS if wide else DEFAULT_UDP_PORTS
        if sys.platform == 'darwin' and free_ports(limits, blocked) < count + margin:
            limits = MAC_HIGH_CAPACITY_UDP_PORTS
    low, high = limits
    ranges = ranges_for(rows, low, high)
    available = free_ports(limits, blocked)
    if available < count + margin:
        raise ValueError(f'{pc}: rango UDP {low}–{high} con {available} puertos disponibles por inventario. '
                         f'Se necesitan {count - len(rows)} sockets de datos, {len(rows)} de control '
                         f'y {margin} puertos de margen. Ajusta --ports o reduce la cuota de este equipo.')
    fd_soft = check_file_descriptor_capacity(count, role='Preflight conjunto')

    if any(free_ports(ranges[g.id], blocked) < required[g.id] for g in rows):
        # Reparte los huecos libres si una mitad contiene más puertos ocupados.
        eligible = [port for port in range(low, high + 1) if port not in blocked]
        spare = available - count
        start, used = low, 0
        for index, g in enumerate(rows):
            used += required[g.id]
            boundary = used + (index + 1) * spare // len(rows)
            end = eligible[boundary - 1] if index + 1 < len(rows) else high
            ranges[g.id] = (start, end)
            start = end + 1

    with ExitStack() as stack:
        info = {}
        reserved_ports = set()
        for g in rows:
            data_sockets = required[g.id] - 1
            interval = ranges[g.id]
            sockets = reserve_udp_sockets(data_sockets, local_host, remote, interval,
                                          occupied_ports=occupied, excluded_ports=excluded)
            for sock in sockets:
                stack.callback(sock.close)
                reserved_ports.add(sock.getsockname()[1])
            info[g.id] = dict(assigned=g.clients, limits=g.load(), ports=interval, sockets=len(sockets),
                              data_sockets=data_sockets, control_sockets=1, inventory_free=free_ports(interval, blocked))
        if len(reserved_ports) != count or reserved_ports & blocked:
            raise ValueError('la reserva UDP contiene puertos duplicados u ocupados')
    return dict(pc=pc, address=remote[0], local_host=local_host, udp_port=port, sockets=count,
                excluded=sorted(excluded), generators=info, clients=sum(g.clients for g in rows),
                session=manifest.session, manifest_sha256=manifest.digest, fd_soft_limit=fd_soft,
                port_capacity=dict(range=limits, explicit=explicit, inventory_free=available,
                                   inventory_occupied=high - low + 1 - free_ports(limits, occupied),
                                   inventory_spare=available - count, minimum_spare=margin,
                                   data_sockets=count - len(rows), control_sockets=len(rows)))


def free_ports(bounds, blocked):
    lo, hi = bounds
    return hi-lo+1-sum(lo <= p <= hi for p in blocked)
