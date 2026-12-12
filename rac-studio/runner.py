"""Orquestación y resultados de Studio. El motor se ejecuta con el laboratorio Compose."""
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
from hashlib import sha256
from ipaddress import IPv4Address
from pathlib import Path
import fcntl
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
UDP = ROOT / "udp"
RUNS = ROOT / "rac-runs" / "studio"
sys.path.insert(0, str(UDP))

from benchmark import ResourceGuard, cpu_generator, cpu_window, environment, host_memory
from core.protocol import (ETHERNET_IPV4_UDP_PAYLOAD, MAX_DATAGRAM_SIZE, MSG_POSITION, MULTIPLEXED_VERSION,
                           encode_message, message)
from core.runtime import export_metrics_csv, percentiles, write_json
from lab import command, prepare, read, registration_complete, run
from monitor.plan import make_plan, topology
from monitor.registration_progress import STALE_SECONDS, RegistrationProgress, reading_from_live
from server_parallel import WORKER_COUNTS
import storage
from memory_preflight import memory_plan, MemoryPreflightError

VS = (*range(25, 251, 25), 300)
LOAD = dict(request_rate=32_000, registration_rate=2_000, retry_rate=100, position_window=64, registration_window=64)
# REGISTRO no tiene plazo global. La tasa de registro, las ventanas y los RTO limitan el ritmo.
REGISTRATION_SECONDS = None
STUDIO_WORKERS = 6
LOCAL_GENERATORS = 2
TEAM_PROCESSES = (1, 2, 4, 8)
DEADLINE = 600
ALLOWED_KEYS = {"experiment", "n", "v", "i", "workers", "generators", "host", "scope", "mode", "detail", "trace_groups", "trace_clients", "trace_limit", "trace_seconds"}
SUMMARY_FIELDS = (
    "session", "started_at", "git", "n", "v", "i", "workers", "generators", "mode", "detail",
    "classification", "strict", "registered", "started", "iterations_expected", "complete", "expired",
    "integrity", "acks_expected", "acks_unique", "retries", "positions_per_s",
    "rtt_mean_ms", "rtt_p95_ms", "rtt_p99_ms", "registration_s", "data_s", "total_s",
    "server_cpu_percent", "server_rss_kib", "generator_cpu_percent_sum", "generator_rss_kib_sum",
    "server_udp_drops", "generator_udp_drops", "recorded", "recorder_drops", "trace_cap_drops", "reason",
    "experiment", "iterations_started", "iterations_not_started", "iterations_unresolved",
    "expiry_percent_started", "acks_pending", "administrative_close", "outcome", "timeouts",
    "server_cpu_data_percent", "generator_cpu_data_percent_sum",
)


def audit_wire(n, v, i):
    token = "x" * 64
    # Retry has a proper subset of V−1 neighbors. Use the largest width of IDs in this run.
    largest_targets = list(range(n - v + 3, n + 1))
    packet = message(MSG_POSITION, "x" * 64, n - v + 1, n // v, version=MULTIPLEXED_VERSION,
                     iteracion=i, coords=[10.0 * i, 20.0 * i, 0.0], token=token)
    full_size = len(encode_message(packet))
    if largest_targets:
        packet["datos"]["pendientes"] = largest_targets
    selective_size = len(encode_message(packet))
    return dict(retry_bytes=selective_size, group_retry_bytes=full_size, ipv4_udp_payload=ETHERNET_IPV4_UDP_PAYLOAD,
                decoder_max_bytes=MAX_DATAGRAM_SIZE, batch_max_bytes=1200,
                above_ethernet_ipv4_payload=selective_size > ETHERNET_IPV4_UDP_PAYLOAD,
                pending_mask_bytes=(v + 7) // 8)


def config(data):
    if not isinstance(data, dict) or set(data) - ALLOWED_KEYS:
        raise ValueError("Configuración RAC desconocida")
    row = dict(n=100, v=50, i=1, workers=6, generators=1, host="127.0.0.1",
               scope="local", mode="benchmark", experiment="certification", detail=False, trace_groups=[], trace_clients=[],
               trace_limit=20_000, trace_seconds=600)
    row.update(data)
    for key, low, high in (("n", 1, (1 << 32) - 1), ("v", 1, VS[-1]), ("i", 1, 10), ("workers", 1, 16), ("generators", 1, LOAD["position_window"] if row["scope"] == "distribuido" else 16)):
        if type(row[key]) is not int or not low <= row[key] <= high:
            raise ValueError(f"{key} fuera del rango del laboratorio")
    if row["v"] not in VS or row["i"] not in (1, 2, 3, 5, 10) or row["workers"] not in WORKER_COUNTS:
        raise ValueError("Elige V, I y workers entre los tamaños del laboratorio")
    if row["n"] % row["v"] or row["generators"] > row["n"]:
        raise ValueError("N debe ser múltiplo de V y cubrir todos los procesos")
    if row["scope"] not in ("local", "distribuido") or row["mode"] not in ("benchmark", "reproducción"):
        raise ValueError("Modo RAC inválido")
    if row["experiment"] not in ("certification", "saturation"):
        raise ValueError("Experimento desconocido")
    if row["experiment"] == "saturation" and (row["mode"], row["detail"]) != ("benchmark", False):
        raise ValueError("Saturación se mide sin grabación")
    if type(row["host"]) is not str or type(row["detail"]) is not bool:
        raise ValueError("Dirección o ajuste de captura inválido")
    host = IPv4Address(row["host"])
    if row["scope"] == "local" and str(host) != "127.0.0.1":
        raise ValueError("El modo local usa 127.0.0.1 para Studio y una red privada de Compose para DATA")
    if row["detail"] and (row["mode"] != "reproducción" or row["scope"] != "local"):
        raise ValueError("La captura detallada requiere una reproducción local")
    for key, high in (("trace_groups", row["n"] // row["v"]), ("trace_clients", row["n"])):
        values = row[key]
        if not isinstance(values, list) or len(values) > 16 or any(
                type(value) is not int or not 1 <= value <= high for value in values):
            raise ValueError(f"Selección de traza inválida: {key}")
        row[key] = sorted(set(values))
    if row["detail"] and not (row["trace_groups"] or row["trace_clients"]):
        row["trace_groups"] = [1]
    if (type(row["trace_limit"]) is not int or not 1 <= row["trace_limit"] <= 100_000
            or type(row["trace_seconds"]) not in (int, float) or not 0 < row["trace_seconds"] <= 600):
        raise ValueError("Límite o duración de la traza inválidos")
    wire = audit_wire(row["n"], row["v"], row["i"])
    if row["scope"] == "distribuido" and wire["group_retry_bytes"] > wire["ipv4_udp_payload"]:
        raise ValueError("El datagrama POSICION completo puede fragmentarse en la LAN")
    return row


def launch_config(data):
    """Perfiles de la aplicación. El banco CLI conserva su configuración explícita."""
    if not isinstance(data, dict) or set(data) - {"profile", "n", "v", "i", "scope", "host", "machines", "generators", "workers", "teams"}:
        raise ValueError("Configuración de Studio desconocida")
    profile = data.get("profile")
    if profile not in ("replay", "benchmark", "saturation"):
        raise ValueError("Perfil de Studio desconocido")
    options = dict(data)
    options.pop("profile")
    teams = options.pop("teams", None)
    machines = options.pop("machines", 1)
    local = options.get("scope", "local") == "local"
    if type(machines) is not int or not 1 <= machines <= LOAD["position_window"] or local and machines != 1:
        raise ValueError("Número de equipos generadores inválido")
    workers = options.pop("workers", STUDIO_WORKERS)
    if local and workers != STUDIO_WORKERS:
        raise ValueError("El perfil local de Studio conserva seis workers")
    requested = options.pop("generators", None)
    if local:
        if teams is not None or requested is not None and profile != "saturation" and requested != LOCAL_GENERATORS:
            raise ValueError("Los equipos se configuran en Distribuido")
        generators = LOCAL_GENERATORS if requested is None else requested
    else:
        if requested is not None:
            raise ValueError("Indica los procesos de cada equipo")
        teams = distribute_teams(options.get("n", 100), machines, teams)
        generators = sum(team["processes"] for team in teams)
    replay = profile == "replay"
    row = config(dict(options, workers=workers, generators=generators,
                      experiment="saturation" if profile == "saturation" else "certification", mode="reproducción" if replay else "benchmark", detail=local and replay))
    if replay:
        row.update(recording_selection(row))
    if not local:
        host = IPv4Address(row["host"])
        if not host.is_private or host.is_loopback or host.is_unspecified or host.is_multicast or host.is_link_local:
            raise ValueError("Indica una IPv4 LAN privada del servidor")
        row.update(machines=machines, teams=teams)
    return row


def recording_selection(row):
    from core.path_trace import CausalPathTrace

    v, iterations = row["v"], row["i"]
    groups = row["n"] // v
    members = min(v, 8)
    rows_per_client = iterations * (1 + 3 * (v - 1) + len(CausalPathTrace.DIAGNOSTIC_PHASES))
    max_origins = 60_000 // rows_per_client
    count, clients, limit = min(groups, 8), [], 6000
    if max_origins >= v:
        count = min(count, 1 + (max_origins - v) // members)
        clients = list(range(1, v + 1))
        limit = max(limit, rows_per_client * (v + (count - 1) * members))
    selected = [1] if count == 1 else [1 + j * (groups - 1) // (count - 1) for j in range(count)]
    return dict(trace_groups=selected, trace_clients=clients, trace_limit=limit)


def distribute_teams(n, machines, teams):
    if type(n) is not int or n < machines:
        raise ValueError("N debe cubrir todos los equipos")
    if teams is None:
        teams = [{"processes": LOCAL_GENERATORS}] * machines
    if not isinstance(teams, list) or len(teams) != machines:
        raise ValueError("Configura los procesos de cada equipo")
    for team in teams:
        if not isinstance(team, dict) or set(team) - {"clients", "processes"}:
            raise ValueError("Configuración de equipo inválida")
        processes, clients = team.get("processes"), team.get("clients")
        if type(processes) is not int or processes not in TEAM_PROCESSES:
            raise ValueError("Elige 1, 2, 4 u 8 procesos por equipo")
        if clients is not None and (type(clients) is not int or clients < processes):
            raise ValueError("Cada proceso necesita al menos un cliente")
    assigned = {j: team["clients"] for j, team in enumerate(teams) if team.get("clients") is not None}
    automatic = sorted((j for j in range(machines) if j not in assigned),
                       key=lambda j: -teams[j]["processes"])
    remaining = n - sum(assigned.values())
    if remaining < sum(teams[j]["processes"] for j in automatic) or (not automatic and remaining):
        raise ValueError("Los clientes de los equipos deben sumar N y cubrir sus procesos")
    # Distribución equilibrada hasta que un mínimo por proceso obliga a reservar más.
    while automatic and remaining // len(automatic) < teams[automatic[0]]["processes"]:
        j = automatic.pop(0)
        assigned[j] = teams[j]["processes"]
        remaining -= assigned[j]
    if automatic:
        each, extra = divmod(remaining, len(automatic))
        assigned.update((j, each + (rank < extra)) for rank, j in enumerate(sorted(automatic)))
    return [dict(processes=team["processes"], clients=assigned[j]) for j, team in enumerate(teams)]


def distributed_plan(row):
    machines = row.get("machines", 1)
    teams = row.get("teams")
    if teams is None:  # plan CLI de un solo equipo
        each, extra = divmod(row["n"], machines)
        teams = [dict(clients=each + (j < extra), processes=row["generators"] // machines) for j in range(machines)]
    allocations = {f"PC{j}": (team["clients"], team["processes"]) for j, team in enumerate(teams, 1)}
    manifest = make_plan(row["n"], row["v"], row["i"], "rac-plan", allocations)
    server = ["python", "server_run.py", "--host", row["host"], "--clients", str(row["n"]),
              "--neighbors", str(row["v"]), "--iterations", str(row["i"]), "--workers", str(row["workers"]),
              "--generators", str(machines)]
    participants = []
    for label, specs in topology(manifest).items():
        clients, processes = allocations[label]
        generator = ["python", "run.py", "--server", row["host"], "--clients", str(clients),
                     "--processes", str(processes), "--resources"]
        if row["mode"] == "reproducción":
            generator.append("--record-positions")
        children = [dict(assigned=spec.clients, sockets=manifest.socket_count(spec.clients) + 1,
                         load=spec.load()) for spec in specs]
        participants.append(dict(id=f"Equipo {len(participants) + 1}", clients=clients, processes=processes,
                                 command=generator, children=children, sockets=sum(x["sockets"] for x in children),
                                 windows=[spec.load()["position_window"] for spec in specs]))
    return dict(server=server, generator=participants[0]["command"], participants=participants,
                load=manifest.document["load"],
                note="Ejecuta los comandos en una LAN de confianza. Los puestos PC se asignan al conectarse. "
                     "Los empates de un permiso se resuelven en orden de puesto. Instala antes la dependencia "
                     "de Recursos en cada generador. Importa la carpeta del servidor y la de cada PC al finalizar.")


def job_path(session):
    return RUNS / storage.session_id(session)


def revision():
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def new_job(row):
    session = uuid4().hex
    job = job_path(session)
    job.mkdir(parents=True)
    write_json(job / "request.json", dict(row, session=session, git=revision(),
               started_at=datetime.now(timezone.utc).isoformat(), load=LOAD,
               wire=audit_wire(row["n"], row["v"], row["i"])))
    return job


def image_tags():
    files = sorted([*UDP.glob("*.py"), *UDP.glob("core/*.py"), *UDP.glob("demo/*.py"),
                    *UDP.glob("monitor/*.py"), UDP / "Dockerfile"])
    digest = sha256()
    for path in files:
        digest.update(str(path.relative_to(UDP)).encode())
        digest.update(path.read_bytes())
    fingerprint = digest.hexdigest()
    return {role: f"rac-studio-{role}:{fingerprint[:12]}" for role in ("server", "generator")}, fingerprint


def build_images():
    tags, fingerprint = image_tags()
    for role, tag in tags.items():
        subprocess.run(["docker", "build", "--target", role, "--label", f"org.rac.source={fingerprint}",
                        "-t", tag, str(UDP)], check=True)
    return tags


def prepared_images():
    tags, fingerprint = image_tags()
    ids = {}
    for role, tag in tags.items():
        data = command(["docker", "image", "inspect", tag], check=False)
        if data.returncode:
            raise RuntimeError("Construye las imágenes del código actual con python3 -B rac-studio/studio.py images")
        result = json.loads(data.stdout)[0]
        if result["Config"]["Labels"].get("org.rac.source") != fingerprint:
            raise RuntimeError("Huella de imagen RAC distinta al código de origen")
        ids[role] = result["Id"]
    return ids


@contextmanager
def exclusive():
    root = storage.checked_root(RUNS)
    root.mkdir(parents=True, exist_ok=True)
    with storage.directory(root) as folder:
        fd = os.open("lab.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=folder)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError("Bloqueo del laboratorio inválido")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError("Otra campaña local está activa") from exc
            yield
        finally:
            os.close(fd)


def preflight(row, images):
    # Estimación informativa: sin plazo global, una N grande no se rechaza por tiempo de REGISTRO.
    minimum_registration_seconds = row["n"] / LOAD["registration_rate"]
    active = command(["docker", "ps", "--format", "{{.Image}} {{.Names}} {{.Command}}"]).stdout.lower()
    if any(marker in active for marker in ("rac-", "arc-udp", "server_parallel.py", "core.generator_profile")):
        raise RuntimeError("Queda un proceso RAC activo en Docker")
    env = environment(images["server"])
    if row.get("workers") == STUDIO_WORKERS:
        affinity = command(["docker", "run", "--rm", "--network", "none", "--entrypoint",
                            "python3.14t", images["server"], "-B", "-c",
                            "import os; print(len(os.sched_getaffinity(0)))"])
        if int(affinity.stdout) < STUDIO_WORKERS:
            raise RuntimeError(f"Docker necesita {STUDIO_WORKERS} CPUs lógicas para el perfil de Studio")
    host = host_memory()
    if sys.platform == "darwin":
        try:
            sample = subprocess.run(["/usr/bin/top", "-l", "2", "-s", "1", "-n", "0"],
                                    capture_output=True, text=True, check=True, timeout=8,
                                    env=dict(os.environ, LC_ALL="C"))
        except (OSError, subprocess.SubprocessError) as exc:
            raise RuntimeError(f"No se pudo comprobar la CPU del Mac con top: {exc}") from exc
        idle = [float(value) for value in re.findall(r"([0-9.]+)%\s+idle", sample.stdout)]
        missing = [title for present, title in (
            (len(idle) >= 2, "CPU (top)"),
            ("available_percent" in host, "memoria (memory_pressure)"),
            ("swap_used_bytes" in host, "swap (sysctl vm.swapusage)"),
        ) if not present]
        if missing:
            raise RuntimeError("El preflight del Mac no pudo medir " + ", ".join(missing))
        host["cpu_idle_percent_samples"] = idle
        if idle[-1] < 20:
            raise RuntimeError("CPU libre del anfitrión inferior al 20 % en el preflight")
    if host.get("available_percent", 100) < 10:
        raise RuntimeError("Memoria disponible del anfitrión inferior al 10 %")
    vm = env["vm"]
    first, last = map(int, env["ports"])
    memory = memory_plan(row, vm.get("memavailable_bytes"), last - first + 1,
                         total=vm.get("memtotal_bytes"))
    if memory["margin_bytes"] is None or memory["margin_bytes"] <= 0:
        raise MemoryPreflightError(memory)
    sockets, nofile = memory["sockets_per_generator"], memory["nofile_per_container"]
    if not memory["fd_budget_ok"]:
        raise RuntimeError("Descriptores insuficientes por generador con margen")
    if not memory["port_budget_ok"]:
        raise RuntimeError("El rango UDP de la VM no cubre los sockets por generador con margen")
    if row.get("experiment") == "saturation":
        # Cada generador Compose posee un espacio de red independiente. La
        # reserva prueba el mayor cupo de una IP, sin enviar datagramas.
        probe = ("import socket,sys; sockets=[]\n"
                 "for _ in range(int(sys.argv[1])):\n"
                 "    s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.bind(('0.0.0.0',0)); sockets.append(s)")
        command(["docker", "run", "--rm", "--network", "none", "--ulimit", f"nofile={nofile}:{nofile}",
                 "--entrypoint", "python3.14t", images["generator"], "-B", "-c", probe, str(sockets + 128)])
        memory["port_reservation_verified"] = True
    trace_space = (row["generators"] + row["workers"]) * row["trace_limit"] * 300 if row["detail"] else 0
    position_space = row["n"] * row["i"] * 160 if row["mode"] == "reproducción" else 0
    if shutil.disk_usage(RUNS).free < 512 * 1024**2 + position_space + trace_space:
        raise RuntimeError("Espacio insuficiente para informes y grabación")
    return dict(vm=env, host=host, memory=memory, estimated_bytes=memory["estimated_bytes"], sockets_per_generator=sockets,
                ephemeral_ports=last - first + 1, nofile_per_container=nofile,
                minimum_registration_seconds=minimum_registration_seconds,
                registration_deadline_seconds=REGISTRATION_SECONDS,
                registration_global_timeout_disabled=REGISTRATION_SECONDS is None,
                server_cpu_quota=6, generator_cpu_quota_each=1,
                cpu_quotas_sum=6 + row["generators"],
                disk_free_bytes=shutil.disk_usage(RUNS).free)


def start_case(job, row, images):
    path = prepare(job / "reports", row["n"], generators=row["generators"], deadline=DEADLINE,
                   server_image=images["server"], generator_image=images["generator"],
                   workers=row["workers"], neighbors=row["v"], iterations=row["i"], observe=True,
                   minimum_vm_available_mib=1024, client_mode="multiplexed-batched", clients_per_socket=5,
                   position_expiry=True, session=job.name, **LOAD)
    compose = read(path / "compose.yaml")
    trace = []
    if row["detail"]:
        trace = ["--trace-paths", "--trace-events", str(row["trace_limit"])]
        trace += ["--trace-causal"] if row["mode"] == "reproducción" else ["--trace-seconds", str(row["trace_seconds"])]
        for key in ("group", "client"):
            for value in row[f"trace_{key}s"]:
                trace.extend([f"--trace-{key}", str(value)])
    for name, service in compose["services"].items():
        service["command"] += trace
        if name != "server":
            service["command"] += ["--monitor-file", "/results/monitor.json"]
            if row["mode"] == "reproducción":
                service["command"].append("--record-positions")
    write_json(path / "compose.yaml", compose)
    return path


# Seguimiento de REGISTRO por sesión dentro del proceso de Studio (solo informa, nunca cancela).
_REGISTRATION = {}


def registration_state(job, request, live, failed=False):
    tracker = _REGISTRATION.setdefault(job.name, RegistrationProgress())
    reading = reading_from_live(live, request["n"], REGISTRATION_SECONDS)
    stale_for = None
    if reading is not None and not reading["complete"]:
        try:
            stale_for = time.time() - (job / "reports" / "server" / "live.json").stat().st_mtime
        except OSError:
            stale_for = None
    if reading is None:
        reading = dict(expected=request["n"], global_timeout_seconds=REGISTRATION_SECONDS,
                       global_timeout_disabled=REGISTRATION_SECONDS is None)
    return tracker.update(reading, stale=stale_for is not None and stale_for >= STALE_SECONDS,
                          stale_seconds=stale_for, failed=failed)


def state(job):
    request = read(job / "request.json")
    if not request:
        raise ValueError("La ejecución no existe")
    final = read(job / "studio-result.json")
    if final:
        with storage.directory(job) as folder:
            result = storage.visible_result(folder, job.name)
        return dict(request=request, phase="finalizado", result=result)
    path = job / "reports"
    rows = []
    for index in range(request["generators"]):
        row = read(path / f"g{index + 1}" / "monitor.json")
        if row:
            rows.append({k: row.get(k) for k in (
                "id", "state", "assigned", "registered", "started", "complete", "expired", "ack",
                "rate", "cpu_percent", "rss_peak_kib", "error")})
    stage = "preparación"
    if (path / "server" / "ready.json").is_file():
        stage = "registro"
    if rows and len(rows) == request["generators"]:
        states = {row["state"] for row in rows}
        if states <= {"cierre", "finalizado", "fallido"}:
            stage = "cierre"
        elif "DATA" in states:
            stage = "DATA"
        elif "espera de INICIO" in states and "registro" not in states:
            stage = "INICIO"
    live = read(path / "server" / "live.json") or {}
    if stage not in ("DATA", "cierre") and any(worker.get("data_received", 0) > 0 for worker in live.get("workers", [])):
        stage = "DATA"
    registration = None
    if stage != "preparación":
        registration = registration_state(job, request, live,
                                          failed=any(row.get("state") == "fallido" for row in rows))
    return dict(request=request, phase=stage, processes=rows, registration=registration,
                server_cpu_percent=live.get("cpu_percent"), server_rss_kib=live.get("rss_kib"))


def known_sum(values):
    values = list(values)
    return sum(values) if values and all(value is not None for value in values) else None


def iteration_counts(generators, expected, process_count, closed, complete, expired):
    """El contador de DATA empieza con el primer envío, no con el INICIO del cliente."""
    totals = {}
    if len(generators) == process_count:
        samples = [g.get("position_observation") or {} for g in generators]
        for key in ("started", "complete", "expired"):
            values = [sample.get(key) for sample in samples]
            if all(type(value) is int and value >= 0 for value in values):
                totals[key] = sum(values)
    if complete is None:
        complete = totals.get("complete")
    if expired is None:
        expired = totals.get("expired")
    started = totals.get("started")
    settled = complete + expired if complete is not None and expired is not None else None
    if closed and started is None and settled == expected:
        started = expected
    if started is not None and (started > expected or settled is not None and settled > started):
        started = None
    return dict(complete=complete, expired=expired, iterations_started=started,
                iterations_not_started=expected - started if started is not None else None,
                iterations_unresolved=started - settled if started is not None and settled is not None else None,
                expiry_percent_started=100 * expired / started if started and expired is not None else None)


def all_expired(result):
    started = result.get("iterations_started")
    return (result.get("outcome") == "cierre válido" and result.get("administrative_close") is True
            and type(started) is int and started > 0 and result.get("iterations_unresolved") == 0
            and result.get("complete") == 0 and result.get("expired") == started)


def partial_iterations(folder, generators, process_count):
    samples = []
    for index in range(1, process_count + 1):
        name = f"g{index}"
        final = generators.get(name) or {}
        observation = final.get("position_observation") or {}
        if not observation:
            # En monitor.json «started» cuenta clientes que recibieron INICIO.
            reading = read(folder / name / "monitor.json") or {}
            observation = dict(complete=final.get("completed_iterations", reading.get("complete")),
                               expired=final.get("expired_iterations", reading.get("expired")))
        counts = {key: value for key in ("started", "complete", "expired")
                  if type(value := observation.get(key)) is int and value >= 0}
        if counts:
            samples.append(counts)
    if not samples:
        return None
    return dict(generators=len(samples), **{key: known_sum(sample.get(key) for sample in samples)
                                          for key in ("started", "complete", "expired")})


def append_summary(path, result):
    # Reescribe solo el resumen pequeño y conserva las columnas antiguas.
    with storage.directory(path.parent) as directory:
        rows, fields = [], list(SUMMARY_FIELDS)
        if storage.entry(directory, path.name) is not None:
            with storage.regular(directory, path.name) as original:
                table = csv.DictReader(original)
                rows = list(table)
                fields.extend(field for field in (table.fieldnames or []) if field not in fields)
        with storage.atomic_text(directory, path.name) as output:
            writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            session = result.get("session")
            writer.writerows(row for row in rows if session is None or row.get("session") != session)
            writer.writerow(result)


def collect(job, row, report, error=None):
    server = report.get("server") or {}
    by_generator = report.get("generators") or {}
    generators = [g for g in by_generator.values() if g]
    saturation = row.get("experiment") == "saturation"

    usage_by_generator = {name: u for name, u in (report.get("generator_usage") or {}).items() if u}
    usage = list(usage_by_generator.values())
    latency = percentiles([ms for g in generators for ms in (g.get("latency_samples_ms") or [])])
    from_histogram = not latency["samples"] and bool(report.get("latency_histogram"))
    if from_histogram:
        latency = report["latency_histogram"]
    telemetry = server.get("telemetry") or {}
    records = [g.get("position_recording") or {} for g in generators]
    planned = row["n"] * row["i"]
    complete, expired = server.get("completed_iterations"), server.get("expired_iterations")
    errors = [*report.get("errors", []), *report.get("cleanup_errors", [])]
    protocol_condition = "errores protocolo/socket/fallos"
    closed = report.get("administrative_complete") is True or (
        errors == [protocol_condition] and server.get("administrative_complete") is True
        and len(generators) == row["generators"] and all(g.get("server_close_validated") is True for g in generators)
    )
    # Mantener el criterio existente: para certificar se usan los totales
    # verificados del servidor. Los contadores parciales solo diagnostican.
    usable = error is None and closed and type(complete) is int and 0 <= complete <= planned and len(generators) == row["generators"] and all(
        issue == protocol_condition for issue in errors
    )
    counts = iteration_counts(generators, planned, row["generators"], closed, complete, expired)
    complete, expired = counts["complete"], counts["expired"]
    integrity = 100 * complete / planned if type(complete) is int and 0 <= complete <= planned else None
    status = None
    if not saturation:
        status = "superada" if usable and integrity >= 99 and not errors else "no superada" if usable else "inconclusa"
    data_s = server.get("simulation_seconds")
    clock = server.get("phase_clock") or {}
    begin, end = clock.get("first_start"), clock.get("last_metrics")
    cpu_samples = telemetry.get("samples") or []
    data_metrics = {}
    if begin is not None and end is not None and end > begin:
        data_metrics = dict(
            server_cpu=cpu_window(cpu_samples, begin, end),
            workers_cpu=[cpu_window(cpu_samples, begin, end, {str(worker["native_thread_id"])})
                         for worker in server.get("workers", [])],
            generators_cpu={g["generator"]: cpu_generator(g.get("observations") or [], begin, end)
                            for g in generators} if row.get("scope") == "local" else {})
    trace_files = list((job / "reports").glob("*/*ruta*.json"))
    trace = [read(path) or {} for path in trace_files]
    ack_expected = planned * (row["v"] - 1)
    ack_unique = server.get("ack_unique")
    if ack_unique is None and len(generators) == row["generators"]:
        ack_unique = known_sum((g.get("counters") or {}).get("ack_unique") for g in generators)
    reason = error or "; ".join(errors) or ("integridad inferior al 99 %" if status == "no superada" else None)
    reason_key = (reason or "").lower()
    outcome = ("cancelada" if report.get("cancelled") or "cancelada" in reason_key
               else "parada preventiva" if "preventiva" in reason_key
               else "cierre válido" if usable and not errors
               else "interrumpida" if error or any(
                   word in reason_key for word in ("deadline", "contenedor falló", "sin ready", "oom"))
               else "cierre sin validar")
    generator_drops = report.get("socket_rcvbuf_errors_G") or {}
    result = dict({"experiment": "certification", **row}, **counts, classification=status, strict=report.get("valid") is True if usable else None,
                  administrative_close=closed, registered=server.get("registered_clients"),
                  started=server.get("started_clients"), iterations_expected=planned,
                  integrity=integrity, acks_expected=ack_expected, acks_unique=ack_unique,
                  acks_pending=ack_expected - ack_unique if ack_unique is not None else None,
                  retries=report.get("retries"), timeouts=report.get("timeouts"),
                  outcome=outcome, server_cpu_data_percent=data_metrics.get("server_cpu"),
                  generator_cpu_data_percent_sum=known_sum(data_metrics.get("generators_cpu", {}).values())
                  if len(generators) == row["generators"] and data_metrics and all(
                      (samples := g.get("observations")) and samples[0]["at"] <= begin <= end <= samples[-1]["at"]
                      for g in generators) else None,
                  positions_per_s=complete / data_s if complete is not None and data_s else None,
                  rtt_mean_ms=latency.get("mean_ms"), rtt_p95_ms=latency.get("p95_ms"), rtt_p99_ms=latency.get("p99_ms"), rtt_bucket_ms=0.1 if from_histogram else None,
                  registration_s=server.get("registration_seconds"), data_s=data_s, total_s=report.get("wall_seconds"),
                  server_cpu_percent=telemetry.get("process_cpu_percent"), server_rss_kib=telemetry.get("peak_rss_kib"),
                  # Las medias vitalicias de distintos procesos tienen ventanas diferentes.
                  generator_cpu_percent_sum=None,
                  generator_rss_kib_sum=known_sum(u.get("peak_rss_kib") for u in usage) if len(usage) == row["generators"] else None,
                  server_udp_drops=report.get("socket_drops_S"),
                  generator_udp_drops=known_sum(generator_drops.values()),
                  recorded=known_sum(r.get("rows") for r in records),
                  recorder_drops=known_sum(r.get("dropped_rows") for r in records),
                  trace_cap_drops=sum(t.get("wire_cap", 0) + t.get("logical_cap", 0) + t.get("metrics_cap", 0) for t in trace) if trace else None,
                  trace_outside_window=sum(t.get("outside_window", 0) for t in trace) if trace else None,
                  data_cpu=data_metrics,
                  generator_resources={name: dict(cpu_lifetime_percent=u.get("cpu_percent"),
                                                   rss_peak_kib=u.get("peak_rss_kib"))
                                       for name, u in usage_by_generator.items()},
                  has_trace=bool(trace), replay=any(path.stat().st_size > 0
                                                  for path in (job / "reports").glob("*/positions.racbin")),
                  reason=reason)
    if row.get("lab"):
        physical = row.get("physical_resources") or {}
        result["teams"] = {pc: {key: readings[key] for key in ("clients", "processes", "sockets")}
                           for pc, readings in physical.items()}
        result["metrics_confirmed"] = (known_sum(g.get("metrics_confirmed_clients") for g in generators)
                                       if len(generators) == row["generators"] else None)
        wire = (report.get("udp_batch") or {}).get("server") or {}
        result.update(server_tx_bytes=wire.get("physical_tx_bytes"), server_rx_bytes=wire.get("physical_rx_bytes"),
                      server_tx_datagrams=wire.get("physical_tx"), server_rx_datagrams=wire.get("physical_rx"),
                      server_rx_queue_bytes=max((value for worker in server.get("workers", [])
                          if (value := (worker.get("socket_observed") or {}).get("rx_queue_bytes")) is not None), default=None),
                      queue_sample_source="máximo observado por socket Linux; no simultáneo")
        captured = [name for name, g in by_generator.items() if (g or {}).get("position_recording")
                    and (job / "reports" / name / "positions.json").is_file()]
        expected_capture = row.get("mode") == "reproducción"
        causal_trace = any(t.get("sampling") == "causal-v2" for t in trace)
        result["instrumentation"] = dict(
            expected_capture=expected_capture, captured_processes=captured, trace_producers=len(trace),
            causal_trace=causal_trace,
            partial=(expected_capture and (len(captured) != row["generators"] or not causal_trace))
            or any(r.get("error") or r.get("dropped_rows") for r in records),
            cpu_hosts_reported=[pc for pc, data in physical.items() if data.get("cpu_capacity_percent") is not None])
    if saturation:
        # Los agregados de recursos requieren cobertura de todos los generadores.
        generator_drops = {name: generator_drops.get(name, ((g or {}).get("udp_namespace_delta") or {}).get("RcvbufErrors"))
                           for name, g in by_generator.items()} | generator_drops
        result["generator_udp_drops"] = (known_sum(generator_drops.values())
                                         if len(generator_drops) == row["generators"] else None)
        for name, drops in generator_drops.items():
            result["generator_resources"].setdefault(name, {})["udp_drops"] = drops
        workers = server.get("workers") or []
        if result["server_udp_drops"] is None and len(workers) == row["workers"]:
            result["server_udp_drops"] = known_sum((worker.get("socket_observed") or {}).get("drops")
                                                  for worker in workers)
        if outcome != "cierre válido" and None in (counts["iterations_started"], complete, expired):
            result["partial_iterations"] = partial_iterations(job / "reports", by_generator, row["generators"])
    if row.get("lab"):
        physical = row.get("physical_resources") or {}
        result["generator_udp_drops"] = known_sum(pc.get("udp_drops") for pc in physical.values()) if len(physical) == 5 else None
    if row.get("lifecycle_outcome"):
        result.update(outcome=row["lifecycle_outcome"], classification="inconclusa", strict=None)
    if report.get("cleanup_errors"):
        result["cleanup_errors"] = report["cleanup_errors"]
    if server and closed:
        export_metrics_csv(server, job / "csv")
    append_summary(RUNS / "study.csv", result)
    write_json(job / "studio-result.json", result)
    return result


def collect_interrupted_saturation(job, row, reason):
    """Recupera los informes ya escritos si termina el proceso de Studio."""
    folder = job / "reports"
    report = read(folder / "result.json") or {}
    names = [f"g{index + 1}" for index in range(row["generators"])]
    report["server"] = report.get("server") or read(folder / "server/server.json")
    for key, filename in (("generators", "generator.json"), ("generator_usage", "usage.json")):
        saved = report.get(key) or {}
        report[key] = {name: read(folder / name / filename) or saved.get(name) for name in names}
    return collect(job, row, report, reason)


def request_cancel(job):
    flag = job / "cancel.json"
    if not flag.is_file():
        write_json(flag, {"requested": True})


def cleanup_cancelled_job(job):
    folder = job / "reports"
    execution = read(folder / "execution.json") or {}
    if execution:
        project = execution.get("project", "")
        if not re.fullmatch(r"arc[0-9a-f]{12}", project):
            raise ValueError("Identidad del proyecto Compose inválida. Consulta el informe de la sesión.")
        base = ["docker", "compose", "-p", project, "-f", str(folder / "compose.yaml")]
        logs = command([*base, "logs", "--no-color"], check=False)
        if logs.returncode == 0:
            with (folder / "logs-recuperacion.txt").open("a", encoding="utf-8") as stream:
                stream.write(logs.stdout)
        command([*base, "down", "--timeout", "30"], timeout=90)
    write_json(job / "cleanup-confirmed.json", {"ok": True})
    if result := read(job / "studio-result.json"):
        return result
    row = read(job / "request.json")
    return collect_interrupted_saturation(job, row, "Campaña cancelada durante la recuperación")


def run_job(job):
    cancelled = False

    def stop(*_):
        nonlocal cancelled
        cancelled = True

    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        return supervise(job, lambda: cancelled or (job / "cancel.json").is_file())
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def supervise(job, cancelled):
    row = read(job / "request.json")
    started = time.monotonic()
    with exclusive():
        try:
            if cancelled():
                raise RuntimeError("Campaña cancelada durante la preparación")
            images = prepared_images()
            write_json(job / "preflight.json", preflight(row, images))
            if cancelled():
                raise RuntimeError("Campaña cancelada durante la preparación")
            path = start_case(job, row, images)
            guard = ResourceGuard(path)
            last_progress = time.monotonic()
            observed = None

            def stop_check(folder, elapsed, inspect):
                nonlocal observed, last_progress
                if cancelled():
                    return "Cancelación solicitada"
                rows = state(job)["processes"]
                summary = tuple((r["registered"], r["started"], r["complete"], r["expired"]) for r in rows)
                if observed != summary:
                    observed = summary
                    last_progress = time.monotonic()
                if not registration_complete(folder):
                    # REGISTRO sin plazo global: la inactividad se muestra en Studio y el
                    # usuario decide si espera o cancela. Nunca se para por tiempo.
                    last_progress = time.monotonic()
                elif elapsed > 30 and time.monotonic() - last_progress > 90:
                    return "Parada preventiva: 90 s sin progreso observado"
                return guard(folder, elapsed, inspect)

            report = run(path, stop_check=stop_check, cancelled=cancelled)
            return collect(job, row, report, "Campaña cancelada" if cancelled() else None)
        except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            if isinstance(exc, MemoryPreflightError):
                write_json(job / "preflight.json", {"memory": exc.diagnostics, "error": str(exc)})
            return collect(job, row, {"wall_seconds": time.monotonic() - started}, str(exc))


def history():
    return storage.history(RUNS)
