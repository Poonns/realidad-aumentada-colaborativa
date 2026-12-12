"""Recursos del equipo nativo, muestreados desde el coordinador."""
from pathlib import Path
import re
import subprocess
import sys
import time

from core.client import _POSITION_SLOT_BYTES
from core.parallel_runtime import udp_snmp
from core.runtime import write_json


PERIOD = 1.0
FORMAT = 'rac-host-resources-v1'
MIB = 1024**2
RESERVE = 1024**3


def dependency():
    try:
        import psutil
    except ImportError as exc:
        raise RuntimeError('Instala Recursos con python -m pip install -r rac-studio/requirements-resources.txt') from exc
    return psutil


def cgroup_line(path):
    try:
        return path.read_text().strip()
    except OSError:
        return ''


def cgroup_ancestors(pid, proc=Path('/proc'), mount=Path('/sys/fs/cgroup')):
    """Lee la jerarquía v2 visible para el proceso. Las cuotas son compartidas."""
    relative = next((row[3:] for row in cgroup_line(proc / str(pid) / 'cgroup').splitlines()
                     if row.startswith('0::')), None)
    if relative is None:
        return ()
    path = Path(relative)
    if not path.is_absolute() or '..' in path.parts:
        return ()
    group = mount / relative.lstrip('/')
    if not group.is_dir():
        return ()
    return (group, *[p for p in group.parents if p == mount or mount in p.parents])


def capacity(process, logical, errors):
    try:
        affinity = len(process.cpu_affinity())
    except (AttributeError, *errors):
        affinity = None
    groups = cgroup_ancestors(process.pid) if sys.platform == 'linux' else ()
    quotas, limits, headrooms = [], [], []
    for group in groups:
        raw = cgroup_line(group / 'cpu.max').split()
        if len(raw) == 2 and all(x.isdecimal() and int(x) > 0 for x in raw):
            quotas.append(int(raw[0]) / int(raw[1]))
        maximum = cgroup_line(group / 'memory.max')
        current = cgroup_line(group / 'memory.current')
        if maximum.isdecimal():
            limits.append(int(maximum))
            if current.isdecimal():
                headrooms.append(int(maximum) - int(current))
    cpus = [v for v in (affinity or logical, *quotas) if v is not None and v > 0]
    source = 'afinidad' if affinity else 'lógicas visibles'
    if quotas:
        source += ' y cuota cgroup v2'
    return dict(affinity_cores=affinity, quota_cores=min(quotas, default=None),
                effective_cores=min(cpus, default=None), capacity_source=source,
                memory_limit_bytes=min(limits, default=None), memory_headroom_bytes=min(headrooms, default=None))


def native_preflight(ps, clients, processes, v, iterations):
    limits = capacity(ps.Process(), ps.cpu_count(), (ps.Error, OSError))
    ram = ps.virtual_memory()
    forecast = processes * 64 * MIB + clients * (40 * 1024 + v * iterations * _POSITION_SLOT_BYTES)
    headroom = limits['memory_headroom_bytes']
    available = min(ram.available, headroom) if headroom is not None else ram.available
    if available <= forecast + RESERVE:
        raise ValueError(f'Recursos: memoria disponible {available // MIB} MiB, '
                         f'estimación preventiva {forecast // MIB} MiB y reserva de 1 GiB')
    cpus = limits['effective_cores']
    return dict(machine_logical_cpus=ps.cpu_count(), machine_total_bytes=ram.total,
                available_bytes=available, estimated_bytes=forecast, reserve_bytes=RESERVE,
                cpu_warning=bool(cpus and processes > cpus), **limits)


def host_cpu(ps):
    times = ps.cpu_times()._asdict()
    total = sum(value for name, value in times.items() if name not in ('guest', 'guest_nice'))
    busy = total - sum(times.get(name, 0) for name in ('idle', 'iowait', 'steal'))
    return dict(total_seconds=total, busy_seconds=busy)


def mac_udp_drops(output):
    match = re.search(r'^\s*(\d+)\s+dropped due to full socket buffers', output, re.MULTILINE)
    return int(match[1]) if match else None


def udp_host_counters():
    try:
        if sys.platform == 'linux':
            counts = udp_snmp()
            return {label: counts[key] for label, key in
                    (('receive_buffer_drops', 'RcvbufErrors'), ('send_buffer_errors', 'SndbufErrors')) if key in counts}
        if sys.platform == 'darwin':
            value = mac_udp_drops(subprocess.check_output(['netstat', '-s', '-p', 'udp'],
                                  text=True, stderr=subprocess.DEVNULL, timeout=2))
            return {'receive_buffer_drops': value} if value is not None else {}
        if sys.platform == 'win32':
            import ctypes
            from ctypes import wintypes

            # MIB_UDPSTATS. Windows does not break down dwInErrors into buffer drops.
            counters = (wintypes.DWORD * 5)()
            stats = ctypes.WinDLL('iphlpapi').GetUdpStatisticsEx
            stats.argtypes = (ctypes.POINTER(wintypes.DWORD), wintypes.DWORD)
            stats.restype = wintypes.DWORD
            if stats(counters, 2) == 0:
                return {'input_errors': counters[2]}
    except (OSError, AttributeError, subprocess.SubprocessError):
        pass
    return {}


class HostResources:
    def __init__(self, ps, manifest, pc, specs):
        self.ps = ps
        self.session, self.digest, self.pc = manifest.session, manifest.digest, pc
        self.specs = {spec.id: spec.clients for spec in specs}
        self.logical = ps.cpu_count()
        self.samples = []
        self.processes = {}
        self.metadata = {}
        self.udp_start = udp_host_counters()
        self.started = time.perf_counter()

    def sample(self, children):
        at = time.perf_counter()
        ram = self.ps.virtual_memory()
        readings = {}
        for name, child in children.items():
            if child.poll() is not None:
                continue
            try:
                if name not in self.processes:
                    self.processes[name] = self.ps.Process(child.pid)
                process = self.processes[name]
                with process.oneshot():
                    cpu = process.cpu_times()
                    rss = process.memory_info().rss
                    limits = capacity(process, self.logical, (self.ps.Error, OSError))
                readings[name] = dict(cpu_seconds=cpu.user + cpu.system, rss_bytes=rss,
                                      effective_cores=limits['effective_cores'],
                                      capacity_source=limits['capacity_source'])
                self.metadata[name] = limits
            except (self.ps.Error, OSError):
                continue
        self.samples.append(dict(at=at, host_cpu=host_cpu(self.ps),
                                 memory_total_bytes=ram.total, memory_available_bytes=ram.available,
                                 processes=readings))

    def save(self, path, *, error=None):
        last = udp_host_counters()
        drops = {k: last[k] - value for k, value in self.udp_start.items() if k in last and last[k] >= value}
        write_json(path, dict(format=FORMAT, session=self.session, digest=self.digest, pc=self.pc,
                   platform=sys.platform, logical_cpus=self.logical, period_s=PERIOD, started=self.started, sample_error=error,
                   processes={key: dict(assigned=n, **(self.metadata.get(key) or {})) for key, n in self.specs.items()},
                   udp=dict(scope='IPv4 del equipo o espacio de red, incluye otros programas', **drops), samples=self.samples))
