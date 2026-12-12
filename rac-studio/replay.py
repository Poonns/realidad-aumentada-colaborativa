"""Lectura paginada de grabaciones locales y observaciones detalladas."""
from collections import Counter
from heapq import merge
from itertools import chain

from runner import read
from clock_sync import compatible, fit, LIMIT_NS, projection
from core.distributed_config import RunManifest
from core.position_recording import RECORDING_FILE, STAMP, binary_rows, layout, read_rows


def catalog(job, *, metadata_only=False):
    entries = []
    for path in sorted((job / "reports").glob("*/positions.json")):
        try:
            meta = read(path)
            if not isinstance(meta, dict) or meta.get("session") != job.name:
                continue
            if metadata_only or (meta.get("rows", 0) > 0 and
                    (path.parent / RECORDING_FILE).stat().st_size == layout(meta) * meta["rows"]):
                entries.append((path.parent.name, path.parent, meta))
        except (OSError, KeyError, TypeError, ValueError):
            continue  # Un fragmento ilegible no impide abrir los otros.
    return entries


def clocks_share_boot(domains):
    return bool(domains) and all(d is not None and "offset_ns" in d for d in domains) and len({d["boot"] for d in domains}) == 1


def recorded_bounds(meta):
    blocks = meta.get("blocks") or []
    if blocks and all(type(b.get("first_ns")) is int and type(b.get("end_ns")) is int for b in blocks):
        return min(b["first_ns"] for b in blocks), max(b["end_ns"] for b in blocks)
    return tuple((meta.get(key) or {}).get("monotonic_ns") for key in ("clock_start", "clock_end"))


def lan_clocks(job, entries):
    reports = job / "reports"
    models = {}
    manifest = read(reports / "manifest.json")
    if manifest:
        try:
            digest = RunManifest.parse(manifest).digest
        except (KeyError, TypeError, ValueError):
            return True, {}, {}, False
    else:
        digest = None
    for file in reports.glob("*/clock.json"):
        record = read(file) or {}
        if (isinstance(record, dict) and record.get("session") == job.name
                and (digest is None or (record.get("digest"), record.get("slot")) == (digest, file.parent.name))
                and (model := fit(record))):
            models[file.parent.name] = model
    remote = (read(job / "request.json") or {}).get("scope") == "distribuido"
    exporters = {}
    if remote:
        for name, _, meta in entries:
            first, last = meta.get("clock_start") or {}, meta.get("clock_end") or {}
            model = projection(models.get(name.split("-")[0].upper()), meta, first, last)
            if compatible(model, *recorded_bounds(meta)):
                exporters[name] = model
    aligned = bool(exporters) and len(exporters) == len(entries) and len({m.reference for m in exporters.values()}) == 1
    return remote, models, exporters, aligned


def describe(job):
    entries = catalog(job)
    domains = [meta["clock_domain"] for _, _, meta in entries]
    remote, models, _, aligned = lan_clocks(job, entries)
    aligned = aligned if remote else clocks_share_boot(domains)
    request = read(job / "request.json") or {}
    sources = [dict(id=name, rows=meta["rows"], dropped=meta["dropped_rows"],
                    generated=meta.get("generated_rows", meta["rows"] + meta["dropped_rows"]),
                    expected=meta["expected_rows"], error=meta.get("error"), gaps=meta.get("gaps", []))
               for name, _, meta in entries]
    return dict(aligned=aligned, remote=remote, clocks={role: model.details() for role, model in models.items()},
                sources=sources, expected=request.get("n", 0) * request.get("i", 0),
                record_bytes=layout(entries[0][2]) if entries else None,
                detail=any((job / "reports").glob("*/*ruta*.json")))


def binary_stream(job, generator):
    if not (job / "studio-result.json").is_file():
        raise ValueError("La grabación estará disponible después de cerrar la ejecución")
    sources = catalog(job)
    remote, _, models, aligned = lan_clocks(job, sources)
    if generator == "all":
        if not (aligned if remote else clocks_share_boot([meta["clock_domain"] for _, _, meta in sources])):
            raise ValueError("Las fuentes no comparten un reloj monotónico comprobado")
    else:
        sources = [entry for entry in sources if entry[0] == generator]
    if not sources:
        raise ValueError("Grabación de generador ausente")
    stride = layout(sources[0][2])
    count = 0
    for _, folder, meta in sources:
        if layout(meta) != stride or (meta["n"], meta["v"], meta["i"]) != (
                sources[0][2]["n"], sources[0][2]["v"], sources[0][2]["i"]):
            raise ValueError("Las fuentes no tienen la misma topología")
        if meta["rows"] and (folder / RECORDING_FILE).stat().st_size != stride * meta["rows"]:
            raise ValueError("Grabación truncada")
        count += meta["rows"]

    def normalized(name, folder, meta):
        offset = (meta.get("clock_domain") or {}).get("offset_ns", 0) if not remote else 0
        model = models.get(name) if remote and generator == "all" else None
        if not meta["rows"]:
            return
        for raw in binary_rows(folder, meta):
            if offset or model:
                row = bytearray(raw)
                for column in range(16, 56, 8):
                    stamp, = STAMP.unpack_from(raw, column)
                    if stamp:
                        projected = model.at(stamp)[0] if model else stamp - offset
                        STAMP.pack_into(row, column, max(1, projected))
                yield row
            else:
                yield raw

    def chunks():
        rows = merge(*(normalized(name, folder, meta) for name, folder, meta in sources),
                     key=lambda row: STAMP.unpack_from(row, 16)[0])
        block = bytearray()
        for row in rows:
            block.extend(row)
            if len(block) >= 256 * 1024:
                yield block
                block = bytearray()
        if block:
            yield block

    return stride * count, chunks()


def page(job, generator, offset):
    final = read(job / "studio-result.json")
    if not final:
        raise ValueError("La grabación estará disponible después de cerrar la ejecución")
    for name, folder, meta in catalog(job):
        if name == generator:
            rows = list(read_rows(folder, meta, start=offset, limit=2000))
            offset_ns = (meta.get("clock_domain") or {}).get("offset_ns", 0)
            for row in rows:
                for stamp in ("generated_ns", "sent_ns", "timeout_ns", "retry_ns", "end_ns"):
                    if row[stamp] is not None:
                        row[stamp] -= offset_ns
            return dict(rows=rows, next=offset + len(rows) if offset + len(rows) < meta["rows"] else None)
    raise ValueError("Grabación de generador ausente")


TRACE_LIMIT = 6000
DRAWING_TRACE_LIMIT = 48_000
DRAWABLE_LANES = 8


def drawable_lane(process, phase, kind):
    """Agrupa observaciones alternativas sin quitar cupo a los reenvíos del servidor."""
    server = process.startswith("server/")
    if kind == "POSICION":
        if server and phase == "offer":
            return "position_offer"
        if not server and phase == "receive":
            return "position_receipt"
    elif kind == "ACK":
        if server and phase in ("receive", "offer"):
            return f"ack_{phase}"
        if not server and phase == "generate":
            return "ack_generate"
        if not server and phase in ("accept", "duplicate", "late"):
            return "ack_receipt"
    elif kind == "METRICAS":
        if server and phase == "receive":
            return "metrics_receipt"
        if not server and phase == "send":
            return "metrics_send"
    return None


class TraceWindows:
    """Conserva los extremos observados de ventanas temporales con memoria acotada."""

    def __init__(self, limit, width=1_000_000):
        self.limit = max(1, limit // 2)
        self.width = width
        self.windows = {}

    def _keep(self, event):
        stamp = event["at_ns"]
        slot = stamp // self.width
        if slot not in self.windows:
            self.windows[slot] = (event, event)
            return
        first, last = self.windows[slot]
        self.windows[slot] = (event if stamp < first["at_ns"] else first,
                              event if stamp > last["at_ns"] else last)

    def add(self, event):
        while len(self.windows) == self.limit and event["at_ns"] // self.width not in self.windows:
            windows, self.windows = self.windows, {}
            self.width *= 2
            for first, last in windows.values():
                self._keep(first)
                if last is not first:
                    self._keep(last)
        self._keep(event)

    def events(self):
        for first, last in self.windows.values():
            yield first
            if last is not first:
                yield last


def causal_overview(flows, metrics, limit):
    """Admit whole operation traces. A quota cannot cut just the ACK of a cycle."""
    rows = list(metrics.values())[:limit]
    # Spread admission across the complete interval even when a small view is requested.
    keys = sorted(flows, key=lambda key: min(row["at_ns"] for row in flows[key].values()))
    left, right = 0, len(keys) - 1
    while left <= right:
        for index in (left, right) if left < right else (left,):
            flow = flows[keys[index]]
            if len(rows) + len(flow) <= limit:
                rows.extend(flow.values())
        left, right = left + 1, right - 1
    return rows


def observations(job, client=None, iteration=None, *, overview=False, group=None, generator="all", drawing=False):
    request = read(job / "request.json") or {}
    size = request.get("v", 0)
    if group is not None and (not overview or client is not None or not size or not 1 <= group <= request["n"] // size):
        raise ValueError("Grupo fuera de la grabación")
    paths = sorted((job / "reports").glob("*/*ruta*.json"))
    entries = catalog(job)
    remote, models, exporters, common = lan_clocks(job, entries)
    metadata = catalog(job, metadata_only=True)
    domains = [meta.get("clock_domain") for _, _, meta in metadata]
    producer_domains = {name: meta.get("clock_domain") for name, _, meta in metadata}
    aligned = clocks_share_boot(domains) and request.get("scope") == "local"
    reference = next(iter(exporters.values())).reference if common else None
    shared = remote and generator == "all" and common
    isolated = remote and generator in producer_domains
    boot = domains[0]["boot"] if aligned else None
    sources = []
    events = []
    settlements = []
    planned = set()
    causal_closed = Counter()
    total = 0
    # Una cuota por fase y grupo seleccionado protege grupos pequeños y productores tardíos.
    selected = set(request.get("trace_groups") or [])
    if size:
        selected.update(1 + (cid - 1) // size for cid in request.get("trace_clients") or [])
    if group is not None:
        selected = {group}
    if not selected or len(selected) > 32:
        selected = {None}  # trazas antiguas sin selección explícita
    sampling = overview and client is None
    buckets = (DRAWING_TRACE_LIMIT if drawing else TRACE_LIMIT) // (DRAWABLE_LANES * len(selected))
    width = 125_000 if drawing else 1_000_000
    samples = {}
    flows, causal_metrics = {}, {}
    causal_v2 = False
    counts = Counter()
    uncorrelated = Counter()
    server_transform = None
    for file in paths:
        report = read(file)
        if not report or report.get("session") != job.name:
            continue
        domain = report.get("clock_domain") or {}
        detailed = report.get("format") == "rac-path-v2"
        source = file.parent.name
        owner = report.get("owner")
        if source == "server":
            source = f"server/W{owner}"
        local_comparable = boot is not None and domain.get("boot") == boot and "offset_ns" in domain
        offset = domain.get("offset_ns", 0) if local_comparable else 0
        slot = "server" if source.startswith("server/") else source.split("-")[0].upper()
        model = None
        if shared:
            if slot == "server" or (source == owner and source not in exporters):
                model = projection(models.get(slot), report, report.get("clock"), report.get("clock_end"))
            elif source == owner and producer_domains.get(source) == report.get("clock_domain"):
                # POSICION y su ACK aceptado se estampan en el mismo proceso.
                model = exporters[source]
        model = model if model and model.reference == reference else None
        comparable = local_comparable or model is not None or (isolated and source == generator)

        def project(stamp):
            if model:
                return model.at(stamp)
            return stamp - offset, 0
        messages = report.get("messages") or []
        metrics = report.get("metrics") or []
        start = report.get("start_ns") if detailed else report.get("start")
        start = start if detailed or start is None else round(start * 1e9)
        window = report.get("window")
        end = None if start is None or window is None else start + round(window * 1e9)
        if detailed and end is not None:
            end = min(end, report["stop_ns"])
        elif detailed and report.get("sampling") == "causal-v1":
            end = report.get("stop_ns")
        groups, clients = report.get("groups", []), report.get("clients", [])
        if detailed and client is not None:
            if (client - 1) // size + 1 not in groups and client not in clients:
                continue
        if detailed and group is not None and group not in groups and not any(
                (cid - 1) // size + 1 == group for cid in clients):
            continue
        if comparable and source.startswith("server/"):
            server_transform = lambda stamp, m=model, o=offset: m.at(stamp) if m else (stamp-o, 0)
        sources.append(dict(process=source, owner=owner, start_ns=None if start is None else project(start)[0],
                            end_ns=None if end is None else project(end)[0], window=window, detailed=detailed,
                            wire_count=len(report.get("wire") or []), message_count=len(messages),
                            cap=(report.get("logical_cap") or 0) + (report.get("metrics_cap") or 0), comparable=comparable, groups=groups, clients=clients,
                            outside_window=report.get("outside_window", 0),
                            producer_id=report.get("producer_id"), sampling=report.get("sampling")))
        version = report.get("sampling")
        is_causal_v2 = version == "causal-v2"
        causal_v2 |= is_causal_v2
        if version in ("causal-v1", "causal-v2"):
            planned.update((cid, it) for cid, it in report.get("operations", [])
                           if (group is None or (cid - 1) // size + 1 == group)
                           and (client is None or (cid, it) == (client, iteration)))
        if not source.startswith("server/"):
            for cid, gid, it, ended, sent, state, mask in report.get("settlements", []):
                if group is not None and gid != group:
                    continue
                if client is None:
                    causal_closed[slot if remote else source] += 1
                    continue
                if (cid, it) != (client, iteration):
                    continue
                closed, uncertainty = project(ended)
                timed = comparable and uncertainty <= LIMIT_NS and closed >= 0
                settlements.append(dict(process=source, client=cid, group=gid, iteration=it, state=state,
                                        sent_ns=project(sent)[0] if timed else sent, end_ns=closed if timed else ended,
                                        missing_ack_mask=mask, comparable=timed,
                                        uncertainty_ns=uncertainty if timed else None))
        include_metrics = client is None or iteration == request.get("i")
        for phase, at, kind, origin, target, it, urgent, *extra in chain(messages, metrics if include_metrics else ()):
            operation = target if kind == "ACK" else origin
            if client is not None and (operation != client or kind != "METRICAS" and it != iteration):
                continue
            lane = drawable_lane(source, phase, kind) if sampling else None
            if sampling and group is not None and kind == "POSICION" and phase == "receive" and source.startswith("server/"):
                lane = "position_at_server"
            if sampling and lane is None:
                continue
            observed_group = (operation - 1) // size + 1 if size and type(operation) is int and operation > 0 else None
            if group is not None and group != observed_group:
                continue
            original = at if detailed else round(at * 1e9)
            projected, uncertainty = project(original)
            timed = comparable and uncertainty <= LIMIT_NS and projected >= 0
            if sampling:
                partition = observed_group if None not in selected else None
                if partition not in selected:
                    continue
                if not timed:
                    uncorrelated[kind, phase] += 1
                    continue
                counts[kind, phase] += 1
            total += 1
            if not sampling and len(events) >= TRACE_LIMIT:
                continue
            event = dict(process=source, phase=phase, at_ns=projected if timed else original,
                         kind=kind, origin=origin, target=target, iteration=it, urgent=urgent,
                         group=extra[0] if extra else None, comparable=timed)
            if remote:
                event.update(original_ns=original, uncertainty_ns=uncertainty if timed else None)
            if len(extra) > 1 and extra[1] is not None:
                ordinal, members, byte_count = extra[1]
                event["datagram"] = dict(id=ordinal, members=members, bytes=byte_count)
            if sampling and is_causal_v2:
                destination = causal_metrics if kind == "METRICAS" else flows.setdefault((operation, it), {})
                key = (kind, phase, origin, target)
                if key not in destination or projected < destination[key]["at_ns"]:
                    destination[key] = event
            elif sampling:
                key = (partition, lane)
                if key not in samples:
                    samples[key] = TraceWindows(buckets, width)
                samples[key].add(event)
            else:
                events.append(event)
    if sampling:
        limit = (100_000 if group is not None else DRAWING_TRACE_LIMIT) if drawing else TRACE_LIMIT
        events = causal_overview(flows, causal_metrics, limit)
        extras = [event for sample in samples.values() for event in sample.events()]
        events.extend(extras[:limit - len(events)])
    closed_ns = None
    if sampling and group is None and server_transform is not None:
        server = read(job / "reports/server/server.json") or {}
        closed = (server.get("phase_clock") or {}).get("generators_done")
        if server.get("session") == job.name and server.get("administrative_complete") is True and closed is not None:
            projected, uncertainty = server_transform(round(closed * 1e9))
            if projected >= 0 and uncertainty <= LIMIT_NS:
                closed_ns = projected
    # Cross-machine clocks stay in independent tracks. The logical identity
    # connects observations without claiming an order within network hops.
    events.sort(key=lambda event: ("" if event["comparable"] else event["process"], event["at_ns"]))
    ambiguous = 0
    if shared:
        for earlier, later in zip(events, events[1:]):
            if (earlier["comparable"] and later["comparable"] and earlier["process"] != later["process"]
                    and later["at_ns"] - earlier["at_ns"] <= earlier["uncertainty_ns"] + later["uncertainty_ns"]):
                earlier["order_uncertain"] = later["order_uncertain"] = True
                ambiguous += 1
    return dict(session=job.name, events=events, sources=sources, settlements=settlements, closed_ns=closed_ns,
                causal=dict(planned=len(planned), closed_by_source=dict(causal_closed),
                            **({"operations": sorted(planned), "version": 2} if causal_v2 else {})) if planned else None,
                ambiguous_pairs=ambiguous,
                observed={f"{kind}/{phase}": count for (kind, phase), count in counts.items()},
                uncorrelated={f"{kind}/{phase}": count for (kind, phase), count in uncorrelated.items()},
                topology=dict(v=size, i=request.get("i")),
                approximate=shared,
                timed=(aligned or shared or isolated) and any(source["comparable"] for source in sources),
                matching=total, truncated=max(0, total - len(events)))


def reports(job):
    folder = job / "reports"
    if not (job / "studio-result.json").is_file():
        raise ValueError("Los informes finales aún no están disponibles")
    paths = [folder / "manifest.json", folder / "server/server.json", *sorted(folder.glob("*/generator.json"))]
    return [path for path in paths if path.is_file()]


def origins(job):
    """Return logical client IDs, without UDP addresses or other report fields."""
    folder = job / "reports"
    result = read(job / "studio-result.json") or {}
    n, v, i = (result.get(key) for key in ("n", "v", "i"))
    if type(n) is not int or n < 1:
        return dict(routes=[], generators=[])
    manifest_path = folder / "manifest.json"
    manifest = RunManifest.read(manifest_path) if manifest_path.is_file() else None
    owners = {item.id: item.clients for item in manifest.generators} if manifest else None
    if manifest and (manifest.session, manifest.n, manifest.v, manifest.i) != (job.name, n, v, i):
        raise ValueError("El manifiesto no coincide con la sesión")

    def matches(report, report_n, digest):
        return (report.get("session"), report_n, report.get("v"), report.get("i")) == (job.name, n, v, i) and (
            manifest is None or digest == manifest.digest)

    def valid_client(client):
        return type(client) is int and 1 <= client <= n

    routes = {}
    seen = set()
    server = read(folder / "server/server.json") or {}
    distributed = server.get("distributed") or {}
    if matches(server, server.get("n"), distributed.get("manifest_sha256", server.get("manifest_sha256"))):
        for row in distributed.get("endpoints", server.get("endpoints")) or ():
            owner, client = row.get("generator"), row.get("id")
            if isinstance(owner, str) and (owners is None or owner in owners) and valid_client(client):
                routes.setdefault(owner, []).append(client)
                seen.add(client)
    generators = []
    if len(seen) < n:
        for path in sorted(folder.glob("*/generator.json")):
            report = read(path) or {}
            owner = report.get("generator")
            if (owner != path.parent.name or (owners is not None and owners.get(owner) != report.get("n_local"))
                    or not matches(report, report.get("n_global"), report.get("manifest_sha256"))):
                continue
            clients = {row.get("id") for row in report.get("endpoints") or () if valid_client(row.get("id"))}
            clients.update(row.get("client") for row in report.get("expired_positions") or ()
                           if valid_client(row.get("client")) and type(row.get("iteration")) is int
                           and type(i) is int and 1 <= row["iteration"] <= i)
            generators.append(dict(id=owner, clients=sorted(clients - seen)))
    return dict(routes=[dict(id=owner, clients=clients) for owner, clients in routes.items()],
                generators=generators)
