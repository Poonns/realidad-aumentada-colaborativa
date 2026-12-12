"""Series de recursos, agrupadas por reloj observado y con promedios por intervalo."""
import math

from monitor.resources import FORMAT
from monitor.plan import topology
from core.distributed_config import RunManifest
from lab import read

GRAPH_POINTS = 240


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def ratio(value, total):
    return 100 * value / total if number(value) and number(total) and total > 0 else None


def capacity_cpu(cpu, cores):
    return cpu / cores if number(cpu) and number(cores) and cores else None


def elapsed_cpu(previous, current, seconds):
    return 100 * (current - previous) / seconds if number(previous) and number(current) and current >= previous else None


def sample_series(samples, origin, sample, period=None):
    """El valor de CPU describe el intervalo que termina en la muestra."""
    previous = None
    for row in samples:
        stamp = row.get("at")
        if not number(stamp) or stamp < origin or previous is not None and stamp <= previous["at"]:
            continue
        seconds = stamp - previous["at"] if previous is not None else None
        if seconds is not None and period is not None and seconds > 3 * period:
            yield ((previous["at"] + stamp) / 2 - origin, None, {})
            seconds = None
        yield (stamp - origin, seconds, sample(row, previous if seconds else {}, seconds))
        previous = row


def plot_points(points):
    # Only forward actual samples. Keep both extrema and missing-data breaks.
    if len(points) <= GRAPH_POINTS:
        return points
    step = math.ceil(len(points) / (GRAPH_POINTS // 3))
    selected = [points[0]]
    for begin in range(0, len(points), step):
        chunk = points[begin:begin+step]
        present = [point for point in chunk if point[1] is not None]
        gap = next((point for point in chunk if point[1] is None), None)
        marks = [min(present, key=lambda p: p[1]), max(present, key=lambda p: p[1])] if present else []
        if gap:
            marks.append(gap)
        selected.extend(sorted(set(marks)))
    selected.append(points[-1])
    return [point for index, point in enumerate(selected) if index == 0 or point != selected[index-1]]


def summarize(rows, *, lifetime_cpu=None, rss_peak=None, **metadata):
    metrics, pressure = {}, []
    metadata.update(lifetime_cpu_core_pct=lifetime_cpu, rss_peak_bytes=rss_peak,
                    lifetime_cpu_capacity_pct=capacity_cpu(lifetime_cpu, metadata.get("effective_cores")))
    if not rows:
        return dict(metadata, metrics=metrics, pressure=pressure)
    fields = set().union(*(values.keys() for _, _, values in rows))
    capacities = {values["cpu_capacity_cores"] for _, _, values in rows if number(values.get("cpu_capacity_cores"))}
    for key in sorted(fields - {"cpu_capacity_cores"}):
        points = [(stamp, values[key] if number(values.get(key)) else None) for stamp, _, values in rows]
        peak = max((y for _, y in points if y is not None), default=None)
        if peak is None:
            continue
        weighted = covered = consecutive = 0.
        begin = previous = None
        intervals = 0
        candidates = {"cpu_capacity_pct", "memory_capacity_pct", "worker_core_pct"}
        if metadata.get("assigned") is not None:
            candidates.add("cpu_core_pct")  # un bucle del generador puede ocupar un núcleo del equipo
        threshold = 90 if key in candidates else None
        for (_, seconds, _), (stamp, value) in zip(rows, points):
            measured = value
            if key in ("rss_bytes", "host_used_bytes", "cgroup_bytes", "memory_capacity_pct"):
                measured = (value + previous) / 2 if value is not None and previous is not None else None
            previous = value
            if measured is not None and seconds:
                weighted += seconds * measured
                covered += seconds
            if threshold is not None and measured is not None and measured >= threshold and seconds:
                if begin is None:
                    begin = stamp - seconds
                consecutive += seconds
                intervals += 1
                if consecutive >= 2 and intervals >= 3:
                    pressure.append(dict(metric=key, since_s=begin, observed_s=stamp))
                    threshold = None
            else:
                consecutive = 0.
                intervals = 0
                begin = None
        metrics[key] = dict(mean=weighted / covered if covered and (key != "cpu_capacity_pct" or len(capacities) <= 1) else None,
                            peak=peak, covered_s=covered, points=plot_points(points))
    return dict(metadata, metrics=metrics, pressure=pressure)


def server_components(server):
    telemetry = server.get("telemetry") or {}
    runtime = server.get("runtime_initial") or {}
    final_capacity = (server.get("runtime_final") or runtime).get("effective_cpus")
    cpus = runtime.get("effective_cpus")
    cpus = cpus if cpus == final_capacity else None
    raw = telemetry.get("samples") or []
    origin = raw[0]["at"] if raw else 0
    memory_limit = (telemetry.get("cgroup_memory") or {}).get("limit_bytes")
    old = not any("cpu_seconds" in row for row in raw)

    def process(row, previous, dt):
        memory = row.get("memory") or {}
        current = memory.get("current_bytes")
        cpu = elapsed_cpu(previous.get("cpu_seconds"), row.get("cpu_seconds"), dt) if dt else None
        threads = row.get("thread_cpu_percent") or {}
        drops = row.get("worker_udp_drops") or {}
        return dict(cpu_core_pct=cpu, cpu_capacity_pct=capacity_cpu(cpu, cpus),
                    observed_threads_core_pct=sum(threads.values()) if old and dt and threads else None,
                    rss_bytes=row["rss_kib"] * 1024 if number(row.get("rss_kib")) else None,
                    cgroup_bytes=current, memory_capacity_pct=ratio(current, memory.get("limit_bytes", memory_limit)),
                    udp_drops=sum(drops.values()) if drops else None)

    rows = list(sample_series(raw, origin, process))
    workers = server.get("workers") or []
    drops = [w.get("socket_observed", {}).get("drops") for w in workers]
    reading = telemetry.get("peak_rss_kib")
    yield summarize(rows, id="server", label="Proceso servidor", effective_cores=cpus,
                    affinity_cores=len(runtime["affinity_cpus"]) if runtime.get("affinity_cpus") else None,
                    quota_cores=runtime.get("cpu_quota_cores"), memory_limit_bytes=memory_limit,
                    throttled_periods=(telemetry.get("cgroup_cpu_delta") or {}).get("nr_throttled"),
                    lifetime_cpu=telemetry.get("process_cpu_percent"), rss_peak=reading * 1024 if number(reading) else None,
                    udp_drops=sum(drops) if drops and all(number(d) for d in drops) else None,
                    udp_scope="Sockets de los workers")
    for w in workers:
        index = w.get("worker")
        tid = str(w.get("native_thread_id"))

        def worker(row, previous, dt):
            return dict(worker_core_pct=(row.get("thread_cpu_percent") or {}).get(tid) if dt else None,
                        udp_drops=(row.get("worker_udp_drops") or {}).get(str(index)))

        yield summarize(list(sample_series(raw, origin, worker)), id=f"w{index}", label=f"Worker {index}",
                        lifetime_cpu=w.get("cpu_percent_lifetime"), udp_drops=(w.get("socket_observed") or {}).get("drops"))


def host_components(report):
    samples = report["samples"]
    origin = report.get("started") if number(report.get("started")) else samples[0]["at"] if samples else 0
    period = report.get("period_s")
    period = period if number(period) and period else None

    def machine(row, previous, dt):
        now, before = row.get("host_cpu") or {}, previous.get("host_cpu") or {}
        busy, total = (elapsed_cpu(before.get(k), now.get(k), dt) if dt else None
                       for k in ("busy_seconds", "total_seconds"))
        used = None
        if number(row.get("memory_total_bytes")) and number(row.get("memory_available_bytes")):
            used = max(0, row["memory_total_bytes"] - row["memory_available_bytes"])
        return dict(cpu_capacity_pct=ratio(busy, total), host_used_bytes=used,
                    memory_capacity_pct=ratio(used, row.get("memory_total_bytes")))

    udp = report.get("udp") or {}
    yield summarize(list(sample_series(samples, origin, machine, period)), id="host", label="Equipo completo",
                    effective_cores=report.get("logical_cpus"), capacity_source="CPU lógicas del equipo",
                    memory_limit_bytes=samples[-1].get("memory_total_bytes") if samples else None,
                    udp_drops=udp.get("receive_buffer_drops"), udp_input_errors=udp.get("input_errors"),
                    udp_send_errors=udp.get("send_buffer_errors"), udp_scope=udp.get("scope"))
    for key, metadata in report["processes"].items():
        def process(row, previous, dt):
            now = (row.get("processes") or {}).get(key, {})
            before = (previous.get("processes") or {}).get(key, {})
            cpus = now.get("effective_cores")
            same_cap = (cpus, now.get("capacity_source")) == (before.get("effective_cores"), before.get("capacity_source"))
            cpu = elapsed_cpu(before.get("cpu_seconds"), now.get("cpu_seconds"), dt) if dt else None
            return dict(cpu_core_pct=cpu, cpu_capacity_pct=capacity_cpu(cpu, cpus) if same_cap else None,
                        cpu_capacity_cores=cpus, rss_bytes=now.get("rss_bytes"))

        yield summarize(list(sample_series(samples, origin, process, period)), id=key, label=key, **metadata)


def generator_component(report, usage):
    raw = report.get("observations") or []
    runtime = report.get("runtime") or {}
    cpus = runtime.get("effective_cpus")
    origin = raw[0]["at"] if raw else 0
    reading = usage.get("peak_rss_kib") if usage else None
    memory = report.get("cgroup_memory") or {}

    def sample(row, previous, dt):
        cpu = elapsed_cpu(previous.get("cpu_seconds"), row.get("cpu_seconds"), dt) if dt else None
        mem = row.get("memory") or {}
        current = mem.get("current_bytes")
        return dict(cpu_core_pct=cpu, cpu_capacity_pct=capacity_cpu(cpu, cpus), cgroup_bytes=current,
                    memory_capacity_pct=ratio(current, mem.get("limit_bytes")))

    return summarize(list(sample_series(raw, origin, sample)), id=report["generator"], label=report["generator"],
                     assigned=report.get("n_local"), effective_cores=cpus, quota_cores=runtime.get("cpu_quota_cores"),
                     throttled_periods=(report.get("cgroup_cpu_delta") or {}).get("nr_throttled"),
                     memory_limit_bytes=memory.get("limit_bytes"), lifetime_cpu=usage.get("cpu_percent") if usage else None,
                     rss_peak=reading * 1024 if number(reading) else None,
                     udp_drops=(report.get("udp_namespace_delta") or {}).get("RcvbufErrors"),
                     udp_scope="IPv4 del espacio de red; puede compartirse")


def timeline_domain(label, components, clock):
    entries = [dict(mark, component=row["label"]) for row in components for mark in row["pressure"]]
    first = min(entries, key=lambda mark: (mark["since_s"], mark["observed_s"]), default=None)
    if first:
        first = dict(first, components=sorted({entry["component"] for entry in entries
                                               if entry["since_s"] == first["since_s"]}))
    return dict(label=label, clock=clock, components=components, first_pressure=first)


def checked_host(report, manifest, pc, specs):
    expected = {spec.id: spec.clients for spec in specs}
    if (not isinstance(report, dict) or report.get("format") != FORMAT
            or (report.get("session"), report.get("digest"), report.get("pc")) != (manifest.session, manifest.digest, pc)
            or not isinstance(report.get("samples"), list)
            or any(not isinstance(row, dict) or not number(row.get("at")) for row in report["samples"])
            or not isinstance(report.get("processes"), dict)
            or any(not isinstance(value, dict) for value in report["processes"].values())
            or {key: value.get("assigned") for key, value in report["processes"].items() if isinstance(value, dict)} != expected):
        raise ValueError(f"Recursos de {pc}: sesión o procesos incompatibles con el manifiesto")


def read_resources(job):
    output = []
    reports = job / "reports"
    server = read(reports / "server/server.json")
    if server:
        output.append(timeline_domain("Servidor Docker", list(server_components(server)), "reloj del contenedor"))
    covered = set()
    manifest = None
    if (reports / "manifest.json").is_file():
        manifest = RunManifest.read(reports / "manifest.json")
    for path in sorted(reports.glob("pc*/resources.json")) + sorted(reports.glob("PC*/resources.json")):
        pc = path.parent.name.upper()
        host = read(path)
        if manifest is None or not pc.startswith("PC") or pc in covered:
            continue
        specs = topology(manifest).get(pc)
        if not specs:
            continue
        checked_host(host, manifest, pc, specs)
        components = list(host_components(host))
        for component in components[1:]:
            child = read(reports / component["id"] / "generator.json") or {}
            component["socket_errors"] = (child.get("counters") or {}).get("socket_errors")
        output.append(dict(timeline_domain(pc, components, "reloj del coordinador del equipo"),
                           sample_error=host.get("sample_error")))
        covered.add(pc)
    for path in sorted(reports.glob("*/generator.json")):
        report = read(path)
        if not report or not report.get("generator") or report["generator"].split("-")[0].upper() in covered:
            continue
        output.append(timeline_domain(report["generator"], [
            generator_component(report, read(path.parent / "usage.json"))],
            "reloj propio del proceso"))
    preflight = read(job / "preflight.json") or {}
    return dict(domains=output, shared_clock=False, preflight_memory=preflight.get("memory"))
