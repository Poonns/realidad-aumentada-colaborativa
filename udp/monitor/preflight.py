"""Diagnósticos de recursos del laboratorio. No cambia límites del anfitrión."""
from pathlib import Path
import json
import platform
import shutil
import socket
import subprocess
import sys

from core.parallel_runtime import require_runtime, runtime_probe, udp_snmp
from monitor.resources import cgroup_ancestors, cgroup_line, native_preflight

MIB = 1024**2
# La protección del contenedor LAN exige exactamente esta reserva.
SERVER_RESERVE = 2048 * MIB


def probe_container():
    report = runtime_probe()
    groups = cgroup_ancestors(report["pid"])
    cgroups = [{key: cgroup_line(group / key) or None for key in
                ("cpu.max", "cpuset.cpus.effective", "memory.max", "memory.current")}
               for group in groups]
    cpus = [report["effective_cpus"]]
    limits, available = [], []
    for group in cgroups:
        quota = (group["cpu.max"] or "").split()
        if len(quota) == 2 and all(value.isdecimal() and int(value) > 0 for value in quota):
            cpus.append(int(quota[0]) / int(quota[1]))
        limit, current = group["memory.max"] or "", group["memory.current"] or ""
        if limit.isdecimal():
            limits.append(int(limit))
            if current.isdecimal():
                available.append(max(0, int(limit) - int(current)))
    mem = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    available.append(int(mem["MemAvailable"].split()[0]) * 1024)
    reuseport = False
    if hasattr(socket, "SO_REUSEPORT"):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as first, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as second:
            for sock in (first, second):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            first.bind(("127.0.0.1", 0))
            second.bind(first.getsockname())
            reuseport = True
    return dict(report, cgroups=cgroups, effective_cpus=min(cpus), reuseport=reuseport,
                memory_limit_bytes=min(limits, default=None), memory_available_bytes=min(available),
                vm_memory_total_bytes=int(mem["MemTotal"].split()[0]) * 1024, udp=udp_snmp())


def check_container(container, workers):
    require_runtime(container)
    if container["effective_cpus"] < workers:
        raise ValueError(f"Docker expone {container['effective_cpus']} CPUs efectivas; se solicitaron {workers} workers")
    if not container["reuseport"]:
        raise ValueError("No se pudieron compartir dos sockets mediante SO_REUSEPORT")
    if container["memory_available_bytes"] <= SERVER_RESERVE:
        raise ValueError(f"Memoria disponible en Docker {container['memory_available_bytes'] // MIB} MiB; reserva exigida 2048 MiB")


def command_json(*argv):
    return json.loads(subprocess.check_output(argv, text=True, timeout=30))


def server_preflight(image, workers, folder, *, host=None, n=None, detail=False):
    info = command_json("docker", "info", "--format", "{{json .}}")
    if info.get("OSType") != "linux":
        raise ValueError("Docker debe ejecutar contenedores Linux")
    active = subprocess.check_output(["docker", "ps", "--format", "{{.Image}} {{.Names}}"], text=True, timeout=10)
    if any(row.startswith(("rac-campana-server:", "rac-studio-server:", "rac-studio-generator:"))
           or any(name.startswith(("rac-", "arc-udp")) for name in row.split()[1:])
           for row in active.splitlines()):
        raise ValueError("Ya hay un laboratorio RAC ejecutándose en este Docker")
    image_meta = command_json("docker", "image", "inspect", image)[0]
    container = command_json("docker", "run", "--rm", "--network", "none", "--pull=never",
                             "--entrypoint", "python3.14t", image_meta["Id"], "-B", "-m", "monitor.preflight")
    check_container(container, workers)
    estimate = 128 * MIB + 4 * 1024 * n + workers * 6000 * 400 * detail if n is not None else None
    if estimate is not None and container["memory_available_bytes"] <= SERVER_RESERVE + estimate:
        raise ValueError(f"Docker dispone de {container['memory_available_bytes'] // MIB} MiB; "
                         f"servidor estimado {estimate // MIB} MiB más reserva de 2048 MiB")
    folder = Path(folder)
    probe = folder / ".preflight-write"
    with probe.open("xb") as stream:
        stream.write(b"RAC\n")
    probe.unlink()
    disk = shutil.disk_usage(folder)
    if disk.free <= 512 * MIB:
        raise ValueError("Menos de 512 MiB de disco libre para informes")
    interface = {}
    if sys.platform == "linux" and host and shutil.which("ip"):
        links = command_json("ip", "-j", "-4", "address", "show")
        device = next((row["ifname"] for row in links for address in row.get("addr_info", []) if address.get("local") == host), None)
        if device:
            path = Path("/sys/class/net") / device
            speed = cgroup_line(path / "speed")
            interface = dict(name=device, speed_mbps=int(speed) if speed.isdecimal() else None,
                             state=cgroup_line(path / "operstate"), duplex=cgroup_line(path / "duplex"),
                             rx_dropped=cgroup_line(path / "statistics/rx_dropped"),
                             tx_dropped=cgroup_line(path / "statistics/tx_dropped"))
    warnings = []
    if not (interface.get("speed_mbps") and interface["speed_mbps"] >= 1000):
        warnings.append("Velocidad Ethernet de al menos 1 Gbps sin verificar")
    firewall = "sin verificar; comprueba el firewall y las conexiones desde los PCs"
    if sys.platform == "linux" and shutil.which("ufw"):
        try:
            result = subprocess.run(["ufw", "status"], capture_output=True, text=True, timeout=4)
            if result.returncode == 0:
                firewall = result.stdout.strip()
        except (OSError, subprocess.SubprocessError):
            pass
    return dict(ok=True, image=image_meta["Id"], workers=workers, docker=info.get("ServerVersion"),
                container=container, server_estimated_bytes=estimate, memory_reserve_bytes=SERVER_RESERVE,
                disk_free_bytes=disk.free, ethernet=interface, firewall=firewall,
                warnings=warnings)


def generator_resources(ps, clients, processes, v, iterations, folder, *, local_host=None):
    readings = native_preflight(ps, clients, processes, v, iterations)
    free = shutil.disk_usage(folder).free
    estimate = 512 * MIB + clients * iterations * 160
    if free < estimate:
        raise ValueError(f"disco libre {free // MIB} MiB; se reservan {estimate // MIB} MiB para informes")
    active = []
    for process in ps.process_iter(["pid", "cmdline"]):
        try:
            args = process.info["cmdline"] or []
            if "--generator-id" in args and any(Path(arg).name == "run_clients.py" for arg in args):
                active.append(process.pid)
        except (ps.Error, OSError):
            continue
    if active:
        raise ValueError(f"hay procesos generadores RAC activos en este equipo: {active}")
    warnings = ["Más procesos que CPUs lógicas efectivas"] if readings["cpu_warning"] else []
    name = next((name for name, addresses in ps.net_if_addrs().items()
                 if any(addr.family == socket.AF_INET and addr.address == local_host for addr in addresses)), None)
    card = ps.net_if_stats().get(name)
    if not card or not card.isup or card.speed < 1000:
        warnings.append("Enlace de 1 Gbps sin verificar; confirma que la ruta usa Ethernet")
    return dict(readings, platform=platform.platform(), python=sys.version.split()[0],
                physical_cpus=ps.cpu_count(logical=False), processes=processes, disk_free_bytes=free,
                active_rac_generators=active,
                interface=dict(name=name, speed_mbps=card.speed if card and card.speed > 0 else None),
                warnings=warnings)


if __name__ == "__main__":
    print(json.dumps(probe_container()))
