"""Recopilación offline de una campaña LAN, sin leer ni ejecutar comandos remotos."""
from collections import Counter
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
import re

import runner
from clock_sync import fit
from resource_report import checked_host, host_components
from core.distributed_config import RunManifest
from core.position_recording import RECORDING_FILE, layout
from lab import certify
from monitor.metrics import rtt_stats
from monitor.plan import topology


def checked_recording(folder, spec, manifest, producer_ids):
    metadata = runner.read(folder / "positions.json")
    if metadata is None:
        return False
    identity = (manifest.session, spec.id, manifest.n, manifest.v, manifest.i)
    if not isinstance(metadata, dict) or tuple(metadata.get(key) for key in ("session", "generator", "n", "v", "i")) != identity:
        raise ValueError(f"Grabación de otra sesión o productor: {spec.id}")
    producer = metadata.get("producer_id")
    rows = metadata.get("rows")
    if (not isinstance(producer, str) or not producer or producer in producer_ids
            or type(rows) is not int or not 0 <= rows <= spec.clients * manifest.i
            or metadata.get("expected_rows") != spec.clients * manifest.i):
        raise ValueError(f"Metadatos de captura inválidos: {spec.id}")
    if (folder / RECORDING_FILE).stat().st_size != rows * layout(metadata):
        raise ValueError(f"Grabación truncada: {spec.id}")
    producer_ids.add(producer)
    return True


def copy_recording(source, destination, spec, manifest, producer_ids, issues):
    try:
        if checked_recording(source, spec, manifest, producer_ids):
            for name in ("positions.json", RECORDING_FILE):
                copyfile(source / name, destination / name)
        elif (source / RECORDING_FILE).is_file():
            issues[spec.id] = "Falta el índice de posiciones"
    except (OSError, ValueError, TypeError, KeyError) as exc:
        issues[spec.id] = str(exc)
        for name in ("positions.json", RECORDING_FILE):
            path = destination / name
            if path.is_file():
                path.unlink()


def optional_trace(source, destination, session, owner, issues):
    try:
        copy_trace(source, destination, session, owner)
    except (OSError, ValueError, TypeError) as exc:
        issues[str(owner)] = str(exc)


def copy_trace(source, destination, session, owner):
    if not source.is_file():
        return
    report = runner.read(source) or {}
    if not isinstance(report, dict) or (report.get("session"), report.get("owner")) != (session, owner):
        raise ValueError(f"Traza de otro productor o sesión: {source.name}")
    copyfile(source, destination / source.name)


def optional_clock(source, destination, manifest, slot, issues):
    if not source.is_file():
        return
    try:
        report = runner.read(source) or {}
        identity = (manifest.session, manifest.digest, slot)
        if not isinstance(report, dict) or tuple(report.get(k) for k in ("session", "digest", "slot")) != identity:
            raise ValueError(f"Reloj ajeno a la sesión: {slot}")
        destination.mkdir(parents=True, exist_ok=True)
        copyfile(source, destination / "clock.json")
    except (OSError, ValueError, TypeError) as exc:
        issues[f"reloj {slot}"] = str(exc)


def gather(server, folders, reports, *, physical=None, recording_issues=None):
    manifest = RunManifest.read(server / "manifest.json")
    issues = {} if recording_issues is None else recording_issues
    topology_by_pc = topology(manifest)
    server_report = runner.read(server / "server.json") or {}
    if (server_report.get("session") != manifest.session
            or (server_report.get("distributed") or {}).get("manifest_sha256") != manifest.digest
            or tuple(server_report.get(key) for key in ("n", "v", "i")) != (manifest.n, manifest.v, manifest.i)):
        raise ValueError("El informe del servidor y el manifiesto no coinciden")
    workers = server_report.get("configured_workers")
    if workers not in runner.WORKER_COUNTS:
        raise ValueError("Workers del informe fuera del laboratorio")
    reports.mkdir()
    server_output = reports / "server"
    server_output.mkdir()
    copyfile(server / "server.json", server_output / "server.json")
    optional_clock(server / "clock.json", server_output, manifest, "server", issues)
    if (server / "preflight.json").is_file():
        copyfile(server / "preflight.json", server_output / "preflight.json")
    for trace in sorted(server.glob("ruta-worker-*.json")):
        match = re.fullmatch(r"ruta-worker-([0-9]+)\.json", trace.name)
        if not match or not 0 <= int(match[1]) < workers:
            raise ValueError("Identidad de worker inválida")
        optional_trace(trace, server_output, manifest.session, int(match[1]), issues)
    runner.write_json(reports / "manifest.json", manifest.document)
    runner.write_json(reports / "config.json", {"workers": workers})
    seen, producer_ids = set(), set()
    process_exits, readings = [], []
    physical = {} if physical is None else physical
    for folder in folders:
        snapshot = runner.read(folder / "snapshot.json") or {}
        pc = snapshot.get("pc")
        if (pc not in topology_by_pc or pc in seen or snapshot.get("session") != manifest.session
                or snapshot.get("digest") != manifest.digest or not snapshot.get("local", {}).get("final")
                or RunManifest.read(folder / "manifest.json").digest != manifest.digest):
            raise ValueError(f"Informe de equipo duplicado, inconcluso o ajeno a la sesión: {folder}")
        processes = snapshot.get("processes", [])
        exit_codes = {row.get("id"): row.get("exit_code") for row in processes if row.get("final")}
        if (len(processes) != len(topology_by_pc[pc]) or set(exit_codes) != {spec.id for spec in topology_by_pc[pc]}
                or any(type(code) is not int for code in exit_codes.values())):
            raise ValueError(f"Falta acreditar la salida de los procesos de {pc}")
        process_exits.extend(dict(State=dict(ExitCode=code)) for code in exit_codes.values())
        seen.add(pc)
        optional_clock(folder / "clock.json", reports / pc, manifest, pc, issues)
        local = snapshot["local"]
        specs = topology_by_pc[pc]
        physical[pc] = dict(clients=sum(spec.clients for spec in specs), processes=len(specs),
                            sockets=sum(manifest.socket_count(spec.clients) + 1 for spec in specs),
                            positions_per_s=local.get("rate"),
                            udp_drops=local.get("udp_buffer_drops_namespace"))
        if (folder / "preflight.json").is_file():
            runner.write_json(reports / pc / "preflight.json", runner.read(folder / "preflight.json"))
        if (folder / "resources.json").is_file():
            host = runner.read(folder / "resources.json")
            checked_host(host, manifest, pc, topology_by_pc[pc])
            runner.write_json(reports / pc / "resources.json", host)
            readings_pc = next(host_components(host))
            physical[pc]["cpu_capacity_percent"] = readings_pc["metrics"].get("cpu_capacity_pct", {}).get("mean")
            physical[pc]["host_used_peak_bytes"] = readings_pc["metrics"].get("host_used_bytes", {}).get("peak")
            physical[pc]["monitor_error"] = host.get("sample_error")
            if physical[pc]["udp_drops"] is None:
                physical[pc]["udp_drops"] = (host.get("udp") or {}).get("receive_buffer_drops")
        for spec in topology_by_pc[pc]:
            source = folder / spec.id
            report = runner.read(source / "generator.json") or {}
            if (report.get("session"), report.get("generator"), report.get("manifest_sha256")) != (
                    manifest.session, spec.id, manifest.digest):
                raise ValueError(f"Informe ausente o de otro productor: {spec.id}")
            destination = reports / spec.id
            destination.mkdir()
            copyfile(source / "generator.json", destination / "generator.json")
            optional_trace(source / "ruta-generador.json", destination, manifest.session, spec.id, issues)
            if (source / "monitor.json").is_file():
                copyfile(source / "monitor.json", destination / "monitor.json")
            copy_recording(source, destination, spec, manifest, producer_ids, issues)
            monitor = runner.read(source / "monitor.json") or {}
            if monitor.get("final"):
                readings.append(monitor)
                runner.write_json(destination / "usage.json", dict(cpu_percent=monitor.get("cpu_average"),
                                  peak_rss_kib=monitor.get("rss_peak_kib")))
    if seen != topology_by_pc.keys():
        raise ValueError("Faltan los informes de " + ", ".join(sorted(topology_by_pc.keys() - seen)))
    return manifest, workers, process_exits, readings


def latency_from_monitors(readings, completed):
    histogram = Counter()
    for row in readings:
        histogram.update(row.get("histogram") or {})
    if not histogram or sum(histogram.values()) != completed or any(row.get("rtt_sum") is None for row in readings):
        return None
    return rtt_stats(histogram, sum(row["rtt_sum"] for row in readings))


def import_session(server, folders, *, laboratory=None):
    server = Path(server).resolve()
    folders = [Path(folder).resolve() for folder in folders]
    with runner.exclusive(), TemporaryDirectory(dir=runner.RUNS, prefix=".import-") as temp:
        staged = Path(temp)
        reports = staged / "reports"
        physical, issues = {}, {}
        manifest, workers, exits, readings = gather(server, folders, reports, physical=physical, recording_issues=issues)
        destination = runner.job_path(manifest.session)
        if destination.exists():
            raise ValueError("Esta sesión ya existe en Studio")
        report = certify(reports, exits, lan=True)
        server_report = report.get("server") or {}
        report["wall_seconds"] = server_report.get("total_seconds")
        report["generator_usage"] = {spec.id: runner.read(reports / spec.id / "usage.json")
                                     for spec in manifest.generators}
        if len(readings) == len(manifest.generators):
            report["latency_histogram"] = latency_from_monitors(readings, server_report.get("completed_iterations"))
        # Los relojes de los PC no se usan para construir intervalos globales.
        row = dict(session=manifest.session, n=manifest.n, v=manifest.v, i=manifest.i,
                   mode="reproducción" if any(reports.glob("*/positions.json")) else "benchmark",
                   scope="distribuido", generators=len(manifest.generators), workers=workers,
                   detail=any(reports.glob("*/*ruta*.json")),
                   trace_groups=sorted({group for path in reports.glob("*/*ruta*.json")
                                        for group in (runner.read(path) or {}).get("groups", [])}))
        row["physical_resources"] = physical
        row["recording_issues"] = issues
        if laboratory:
            request = laboratory["request"]
            row.update(experiment=request["experiment"], mode=request["mode"])
            if capture := request.get("recording"):
                row.update(recording=capture, trace_groups=capture.get("groups", []), trace_clients=capture.get("clients", []))
            if lab := laboratory.get("lab"):
                row.update(lab=lab, started_at=lab["created_at"], git=lab["build"]["commit"])
        row["clock_quality"] = {}
        for slot in ("server", *physical):
            path = reports / slot / "clock.json"
            model = fit(runner.read(path) or {})
            row["clock_quality"][slot] = model.details() if model else None
            if row["mode"] == "reproducción" and model is None:
                issues.setdefault(f"reloj {slot}", "Sin muestras temporales compatibles" if path.is_file()
                                  else "Falta clock.json")
        runner.write_json(staged / "request.json", row)
        result = runner.collect(staged, row, report)
        staged.rename(destination)
        return result
