"""Comprobaciones locales y mantenimiento opcional de endpoints UDP en LAN."""
from __future__ import annotations

import asyncio
from collections import deque
from contextlib import ExitStack
import errno
import math
from pathlib import Path
import socket
import subprocess
import sys

from core.protocol import MSG_REGISTER, message


MAC_LAN_EXCLUDED_UDP_PORTS = frozenset({53195})


def mac_ephemeral_udp_range():
    return tuple(map(int, subprocess.check_output(
        ['/usr/sbin/sysctl', '-n', 'net.inet.ip.portrange.first',
         'net.inet.ip.portrange.last'], text=True).split()))


def mac_udp_ports_from_netstat(output):
    """Apple netstat imprime la dirección local seguida de punto y puerto numérico."""
    if not any('Local Address' in line and 'Foreign Address' in line for line in output.splitlines()):
        raise ValueError('no se pudo verificar la tabla UDP IPv4/IPv6 de macOS')
    ports = set()
    for line in output.splitlines():
        fields = line.split()
        if not fields or fields[0] not in ('udp', 'udp4', 'udp6', 'udp46'):
            continue
        if len(fields) < 5:
            raise ValueError('fila UDP incompleta en netstat')
        _, separator, port = fields[3].rpartition('.')
        if separator and port == '*':
            continue
        if not separator or not port.isdecimal() or not 0 <= int(port) <= 65535:
            raise ValueError('puerto UDP local ilegible en netstat')
        if int(port):
            ports.add(int(port))
    return ports


def occupied_mac_udp_ports():
    output = subprocess.check_output(['/usr/sbin/netstat', '-an', '-p', 'udp'],
                                      text=True, timeout=8)
    return mac_udp_ports_from_netstat(output)



def occupied_udp_ports():
    """Inventario local de puertos, incluyendo IPv6 antes de reservar IPv4."""
    if sys.platform == 'darwin':
        return occupied_mac_udp_ports()
    if sys.platform == 'win32':
        output = subprocess.check_output(['powershell.exe','-NoProfile','-NonInteractive',
            '-Command', 'Get-NetUDPEndpoint -ErrorAction Stop | ForEach-Object LocalPort'],
            text=True, timeout=20)
        return {int(row.strip()) for row in output.splitlines() if row.strip()}
    if sys.platform == 'linux':
        ports = set()
        for path in (Path('/proc/net/udp'), Path('/proc/net/udp6')):
            if path.exists():
                ports.update(int(line.split()[1].split(':')[-1], 16)
                             for line in path.read_text().splitlines()[1:])
        return ports
    raise ValueError('inventario UDP disponible en macOS, Windows y Linux')

async def keep_client_endpoints(clients, interval, limiter, *, shared_sockets=(), observations=None):
    """Renueva cada flujo inactivo con un REGISTRO idempotente de uno de sus clientes."""
    loop = asyncio.get_running_loop()
    slots = math.ceil(interval / .1)
    flows = [tuple(endpoint.clients.values()) for endpoint in shared_sockets] if shared_sockets else [
        (client,) for client in clients]
    counts = [0] * len(flows)
    if observations is not None:
        observations['physical_flows'] = len(flows)
    while True:
        next_slot = loop.time()
        for slot in range(slots):
            start = slot * len(flows) // slots
            end = (slot + 1) * len(flows) // slots
            for index in range(start, end):
                flow = flows[index]
                activity = sum(client.stats.datagrams_sent for client in flow)
                previous, counts[index] = counts[index], activity
                if activity != previous:
                    continue
                client = next((candidate for candidate in flow
                               if candidate.client_id and not candidate.error
                               and not candidate.closed_event.is_set()), None)
                if client is None:
                    continue
                await limiter.acquire()
                if (client.error or client.closed_event.is_set()
                        or sum(member.stats.datagrams_sent for member in flow) != previous):
                    continue
                client._send(message(MSG_REGISTER, client.session_id, token=client.token,
                    generador=client.generator_id, num_clientes=client.num_clients,
                    num_vecinos=client.num_neighbors, total_iteraciones=client.total_iterations))
                counts[index] = sum(member.stats.datagrams_sent for member in flow)
                if observations is not None:
                    observations['renewals_sent'] += 1
            next_slot += interval / slots
            await asyncio.sleep(max(0, next_slot - loop.time()))


def check_file_descriptor_capacity(sockets, *, role='Generador'):
    """Comprueba el límite heredado y reserva descriptores para el resto del proceso."""
    if sys.platform != 'win32':
        import resource
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    else:
        return None  # Winsock usa handles; se prueba la reserva real.
    required = sockets + 31
    if soft >= 0 and required > soft:
        raise ValueError(f'{role}: límite de descriptores {soft}; '
                         f'se necesitan al menos {required} para {sockets} sockets UDP y el resto del proceso')
    return soft if soft >= 0 else None


def check_generator_capacity(data_sockets, *, bind_ports=None):
    """Capacidad de un generador con un socket de control adicional."""
    check_file_descriptor_capacity(data_sockets + 1)
    if bind_ports is not None:
        low, high = bind_ports
        if not 1024 <= low <= high <= 65535:
            raise ValueError('rango UDP explícito: se requieren puertos entre 1024 y 65535 en orden')
        if data_sockets + 1 > high - low + 1:
            raise ValueError(f'{data_sockets} sockets UDP de datos y 1 de control no caben '
                             f'en el rango explícito {low}–{high}')
        return
    try:
        if sys.platform == 'linux':
            low, high = map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split())
        elif sys.platform == 'darwin':
            low, high = mac_ephemeral_udp_range()
        else:
            return
    except (OSError, ValueError, subprocess.CalledProcessError):
        return
    if data_sockets + 1 > high - low + 1:
        raise ValueError(f'{data_sockets} sockets UDP de datos y 1 de control superan el rango efímero '
                         f'{low}–{high} para un mismo destino; usa un intervalo explícito o reduce la cuota local')


def reserve_udp_sockets(clients, local_host, remote_addr, bind_ports, *,
                        excluded_ports=(), occupied_ports=None):
    """Reserva conjuntamente N sockets de clientes y uno de control, sin tráfico."""
    check_generator_capacity(clients, bind_ports=bind_ports)
    low, high = bind_ports
    if occupied_ports is None:
        occupied_ports = occupied_mac_udp_ports() if sys.platform == 'darwin' else ()
    blocked = set(excluded_ports).union(occupied_ports)
    reserved = deque()
    with ExitStack() as cleanup:
        for port in range(low, high + 1):
            if port in blocked:
                continue
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                sock.bind((local_host, port))
            except OSError as exc:
                sock.close()
                if exc.errno == errno.EADDRINUSE or getattr(exc, 'winerror', None) in (10013, 10048):
                    continue
                raise
            cleanup.callback(sock.close)
            sock.connect(remote_addr)
            address, actual_port = sock.getsockname()
            if address == '0.0.0.0' or actual_port != port or sock.getpeername() != remote_addr:
                raise ValueError(f'endpoint UDP conectado incoherente para el puerto {port}')
            reserved.append(sock)
            if len(reserved) == clients + 1:
                cleanup.pop_all()
                return reserved
        raise ValueError(f'puertos UDP explícitos {low}–{high}: '
                         f'{len(reserved)} libres de {clients + 1} necesarios')


async def adopt_udp_socket(loop, protocol_factory, sock):
    """Adopta un socket conectado sin perder su reserva de puerto.

    asyncio no configura remote_addr en el transporte al recibir sock=.
    Los envíos deben indicar el peername aunque el socket esté conectado.
    """
    try:
        return await loop.create_datagram_endpoint(protocol_factory, sock=sock)
    except BaseException:
        sock.close()
        raise
