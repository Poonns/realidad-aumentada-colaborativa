"""Colector LAN autenticado y coordinador de una campaña preparada en Studio."""
from datetime import datetime, timezone
from hashlib import sha256
import hmac
from pathlib import Path
from http.server import BaseHTTPRequestHandler
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import threading
import time
from uuid import uuid4

import runner
from lan_import import copy_recording, import_session, optional_clock, optional_trace
from core.position_recording import clock_domain
from monitor.config import UDP_PORT, route_ip
from monitor.http import HTTPServer
from monitor.plan import make_plan
from monitor.registration_progress import RegistrationProgress
from monitor.studio_link import CHUNK, artifacts, digest_file
from core.runtime import write_json
from core.distributed_config import RunManifest

STATES = {"Desconectado", "Conectado", "Preparado", "Ejecutando", "Finalizado",
          "Recopilando resultados", "Importado", "Fallido"}
MAX_FILE = 512 * CHUNK
LIVE = 12


def studio_epoch():
    domain = clock_domain()
    if domain:
        return domain
    if sys.platform == "darwin":
        try:
            # La identidad de la sesión de arranque basta para reutilizar perf_counter.
            return subprocess.check_output(["sysctl", "-n", "kern.bootsessionuuid"],
                                           text=True, timeout=1).strip() or None
        except (OSError, subprocess.SubprocessError):
            return None
    return None


class Session:
    def __init__(self, folder, state, *, recovering=False):
        self.folder, self.state = folder, state
        self.plan = state["plan"]
        self.id = self.plan["manifest"]["session"]
        self.peers = state["tickets"]
        self.locks = {slot: threading.RLock() for slot in self.peers}
        self.local_lock = threading.RLock()
        self.live = {}
        self.children = {}
        self.recovering = recovering
        self.receiver_error = None
        self.contacts = state.get("contacts")
        self.stop_receipts = set(state.get("stopped", ()))
        epoch, now = studio_epoch(), time.perf_counter_ns()
        previous = state.get("clock_reference") or {}
        if epoch and previous.get("epoch") == epoch and 0 <= previous.get("origin", -1) <= now:
            self.reference, self.origin = previous["id"], previous["origin"]
        else:
            self.reference, self.origin = uuid4().hex, now
        state["clock_reference"] = dict(id=self.reference, origin=self.origin, epoch=epoch)
        self.importing = False
        self.import_error = None
        self.registration = RegistrationProgress()
        try:
            self.http = HTTPServer((state["listen"], state.get("port", 0)), self.handler())
        except OSError as exc:
            if not recovering:
                raise
            self.http = None
            self.receiver_error = f"No se pudo restaurar el receptor LAN: {exc}"
        if self.http:
            state["port"] = self.http.server_port
            self.save()
            self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
            self.thread.start()

    def save(self):
        write_json(self.folder / "session.json", self.state)

    @classmethod
    def prepare(cls, row, *, local_pc=0, local_server=False):
        command_plan = runner.distributed_plan(row)
        if type(local_pc) is not int or not 0 <= local_pc <= len(command_plan["participants"]) or type(local_server) is not bool:
            raise ValueError("Equipo local inválido")
        try:
            host = route_ip(row["host"], 8766)
        except (OSError, ValueError) as exc:
            raise ValueError(f"Studio no encuentra una IPv4 LAN local hacia {row['host']}. "
                             "Comprueba la ruta Ethernet y las rutas de VPN.") from exc
        if local_server:
            with socket.socket() as probe:
                probe.bind((row["host"], 0))
        session = uuid4().hex
        slots = {f"PC{j}": (pc["clients"], pc["processes"])
                 for j, pc in enumerate(command_plan["participants"], 1)}
        manifest = make_plan(row["n"], row["v"], row["i"], session, slots, runner.REGISTRATION_SECONDS)
        tickets = {slot: secrets.token_urlsafe(32) for slot in ("server", *slots)}
        selection = runner.recording_selection(row) if row["mode"] == "reproducción" else {}
        plan = dict(manifest=manifest.document, digest=manifest.digest, workers=row["workers"],
                    groups=selection.get("trace_groups", []), trace_clients=selection.get("trace_clients", []),
                    trace_limit=selection.get("trace_limit", 6000),
                    allocations=slots, server_host=row["host"], udp_port=UDP_PORT,
                    request={key: row[key] for key in ("experiment", "mode", "n", "v", "i", "workers", "generators", "scope")}
                    | {"teams": row.get("teams")})
        if row.get("lab"):
            plan.update(lab=row["lab"] | {"created_at": datetime.now(timezone.utc).isoformat()},
                        approval_required=True)
        root = runner.RUNS.parent / "studio-lan"
        folder = root / session
        folder.mkdir(parents=True, mode=0o700)
        return cls(folder, dict(listen=host, tickets=tickets, plan=plan, command_plan=command_plan,
                                 local_pc=local_pc, local_server=local_server, contacts={}))

    @classmethod
    def restore(cls, session):
        folder = runner.RUNS.parent / "studio-lan" / session
        return cls(folder, json.loads((folder / "session.json").read_text(encoding="utf-8")), recovering=True)

    def commands(self):
        template = self.state["command_plan"]
        base = [self.state["listen"], str(self.state["port"]), self.id]
        commands = dict(template)
        commands["server"] = [*template["server"], "--studio", *base, self.peers["server"]]
        commands["participants"] = [
            dict(pc, id=slot, local=self.state["local_pc"] == index, command=[*pc["command"],
                 "--studio-slot", slot, "--studio", *base, self.peers[slot]])
            for index, (slot, pc) in enumerate(zip(self.plan["allocations"], template["participants"]), 1)
        ]
        commands["server_local"] = self.state["local_server"]
        return commands

    def handler(self):
        managed = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, code, payload):
                body = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (ConnectionError, TimeoutError):
                    pass

            def handle_request(self, method):
                entered = time.perf_counter_ns() - managed.origin
                parts = self.path.split("/")
                if len(parts) != 5 or parts[1] != "session" or parts[2] != managed.id or parts[3] not in managed.peers:
                    return self.reply(404, {})
                slot, verb = parts[3:]
                supplied = self.headers.get("Authorization", "").removeprefix("Bearer ")
                if not supplied.isascii() or not hmac.compare_digest(managed.peers[slot], supplied):
                    return self.reply(403, {"error": "Credencial de sesión inválida"})
                try:
                    if method == "GET" and verb == "clock":
                        reply = dict(reference=managed.reference, receive_ns=entered,
                                     send_ns=time.perf_counter_ns() - managed.origin)
                    elif method == "GET" and verb in ("plan", "preflight-plan", "upload-plan"):
                        build = (managed.plan.get("lab") or {}).get("build")
                        if build and any(self.headers.get(f"X-RAC-{key}") != str(value) for key, value in build.items()):
                            raise ValueError("Commit, código Python o versión de protocolo incompatibles con Studio")
                        reply = managed.plan_for(slot, verb)
                        if slot == "server":
                            reply["admission"] = {pc: sha256(managed.peers[pc].encode()).hexdigest()
                                                  for pc in managed.plan["allocations"]}
                    elif method == "GET" and verb == "decision":
                        reply = {"decision": managed.state.get("decision", "wait")}
                    elif method == "POST":
                        length = self.headers.get("Content-Length", "")
                        if not length.isdecimal() or len(length) > 7 or not 0 < int(length) <= CHUNK:
                            return self.reply(413, {"error": "Tamaño no admitido"})
                        raw = self.rfile.read(int(length))
                        if len(raw) != int(length):
                            return self.reply(400, {"error": "Cuerpo incompleto"})
                        if verb == "chunk":
                            reply = managed.chunk(slot, self.headers.get("X-RAC-File"),
                                                  int(self.headers.get("X-RAC-Offset", "-1")), raw)
                        elif verb in ("inventory", "status", "done", "stopped"):
                            reply = getattr(managed, verb)(slot, json.loads(raw))
                        else:
                            return self.reply(404, {})
                    else:
                        return self.reply(404, {})
                except (ValueError, TypeError, KeyError) as exc:
                    return self.reply(400, {"error": str(exc)})
                except OSError as exc:
                    return self.reply(503, {"error": str(exc)})
                self.reply(200, reply)

            def do_GET(self):
                self.handle_request("GET")

            def do_POST(self):
                self.handle_request("POST")

        return Handler

    def directory(self, slot):
        return self.folder / "bundles" / slot

    def plan_for(self, slot, intent):
        with self.local_lock:
            if intent != "upload-plan":
                if self.state.get("decision") == "cancel":
                    raise ValueError("Sesión cancelada en RAC Studio")
                if self.stop_confirmed(slot):
                    raise ValueError("Este puesto ya terminó en esta sesión de RAC Studio")
                if intent == "plan":
                    self.note_contact(slot)
            return dict(self.plan)

    def note_contact(self, slot, state="Comando recibido"):
        if self.contacts is not None and self.contacts.get(slot) != state:
            self.contacts[slot] = state
            self.save()

    def status(self, slot, data):
        if not isinstance(data, dict) or data.get("state") not in STATES - {"Importado", "Desconectado"}:
            raise ValueError("Estado de participante inválido")
        with self.local_lock:
            if self.complete(slot):
                return {"ok": True}
            previous = self.live.get(slot, (0, {}))[1]
            self.live[slot] = (time.monotonic(), previous | data)
            self.note_contact(slot, data["state"])
        if slot == "server" and data["state"] in {"Conectado", "Preparado", "Ejecutando"}:
            self.start_local()
        return {"ok": True}

    def stopped(self, slot, _):
        with self.local_lock:
            if slot not in self.stop_receipts:
                self.stop_receipts.add(slot)
                self.state["stopped"] = sorted(self.stop_receipts)
                self.save()
        return {"ok": True}

    def inventory(self, slot, declared):
        if not isinstance(declared, dict) or not declared or set(declared) - set(artifacts(self.folder, self.plan, slot)):
            raise ValueError("Inventario de artefactos inválido")
        for value in declared.values():
            if (not isinstance(value, dict) or type(value.get("size")) is not int or not 0 <= value["size"] <= MAX_FILE
                    or not re.fullmatch(r"[a-f0-9]{64}", str(value.get("sha256")))):
                raise ValueError("Tamaño o huella inválidos")
        destination = self.directory(slot)
        with self.locks[slot]:
            path = destination / ".inventory.json"
            earlier = runner.read(path)
            if earlier and earlier != declared:
                raise ValueError("El inventario anunciado ya no coincide")
            positions = {}
            for name, meta in declared.items():
                file = destination / name
                partial = file.with_name(file.name + ".part")
                if not meta["size"] and not file.is_file():
                    if meta["sha256"] != sha256(b"").hexdigest():
                        raise ValueError("Huella inválida de un archivo vacío")
                    file.parent.mkdir(parents=True, exist_ok=True)
                    file.touch()
                if not file.exists() and partial.exists() and partial.stat().st_size >= meta["size"]:
                    if partial.stat().st_size == meta["size"] and digest_file(partial) == meta["sha256"]:
                        os.replace(partial, file)
                    else:
                        partial.unlink()
                positions[name] = meta["size"] if file.exists() else partial.stat().st_size if partial.exists() else 0
            if sum(meta["size"] - positions[name] for name, meta in declared.items()) + 256 * CHUNK > shutil.disk_usage(self.folder).free:
                raise ValueError("Espacio insuficiente para la transferencia")
            if not earlier:
                write_json(path, declared)
            if not self.complete(slot):
                self.status(slot, dict(self.live.get(slot, (0, {}))[1], state="Recopilando resultados"))
            return positions

    def chunk(self, slot, name, offset, data):
        folder = self.directory(slot)
        with self.locks[slot]:
            meta = (runner.read(folder / ".inventory.json") or {}).get(name)
            if meta is None or offset < 0 or offset + len(data) > meta["size"]:
                raise ValueError("Bloque fuera del inventario")
            file = folder / name
            if file.exists():
                return {"offset": meta["size"]}
            partial = file.with_name(file.name + ".part")
            file.parent.mkdir(parents=True, exist_ok=True)
            current = partial.stat().st_size if partial.exists() else 0
            if current != offset:
                raise OSError("Offset cambió; reanuda desde el inventario")
            end = offset + len(data)
            with partial.open("ab") as stream:
                stream.write(data)
                if end == meta["size"]:
                    stream.flush()
                    os.fsync(stream.fileno())
            if end == meta["size"]:
                if digest_file(partial) != meta["sha256"]:
                    partial.unlink()
                    raise OSError("SHA-256 del archivo incorrecto; reintentando")
                os.replace(partial, file)
            self.status(slot, dict(self.live.get(slot, (0, {}))[1], state="Recopilando resultados"))
            return {"offset": end}

    def done(self, slot, _):
        folder = self.directory(slot)
        with self.locks[slot]:
            inventory = runner.read(folder / ".inventory.json") or {}
            if not inventory or any(not (folder / name).is_file() for name in inventory):
                raise ValueError("Transferencia incompleta")
            manifest = runner.read(folder / "manifest.json")
            if manifest != self.plan["manifest"]:
                raise ValueError("El manifiesto recibido difiere del plan")
            snapshot = runner.read(folder / "snapshot.json") or {}
            if snapshot.get("session") != self.id or snapshot.get("digest") != self.plan["digest"]:
                raise ValueError("Snapshot ajeno a la sesión")
            write_json(folder / ".complete.json", {"state": "Fallido" if self.live.get(slot, (0, {}))[1].get("failed") else "Finalizado"})
        self.schedule_import()
        return {"ok": True}

    def complete(self, slot):
        return runner.read(self.directory(slot) / ".complete.json")

    def schedule_import(self, retry=False):
        with self.local_lock:
            if self.importing or (self.import_error and not retry) or runner.job_path(self.id).exists() or self.state.get("decision") == "cancel":
                return
            if not all(self.complete(slot) for slot in self.peers):
                return
            self.import_error = None
            self.importing = True
            threading.Thread(target=self.finish_import, daemon=True).start()

    def finish_import(self):
        try:
            options = {"laboratory": self.plan} if self.plan.get("lab") or self.plan.get("recording") else {}
            import_session(self.directory("server"), [self.directory(pc) for pc in self.plan["allocations"]], **options)
        except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
            self.import_error = str(exc)
        finally:
            with self.local_lock:
                self.importing = False

    def start_local(self):
        with self.local_lock:
            if not self.http or self.recovering or self.state.get("decision") == "cancel":
                return
            commands = self.commands()
            slots = [("server", commands["server"])] if commands["server_local"] else []
            if self.connected("server") and self.live["server"][1]["state"] in {"Conectado", "Preparado", "Ejecutando"}:
                slots.extend((row["id"], row["command"]) for row in commands["participants"] if row["local"])
            for slot, command in slots:
                marker = self.folder / (slot + ".started.json")
                if marker.exists() or self.complete(slot):
                    continue
                write_json(marker, {"started": True})
                try:
                    with (self.folder / (slot + ".log")).open("ab") as log:
                        self.children[slot] = subprocess.Popen([sys.executable, "-u", "-B", *command[1:]],
                            cwd=runner.ROOT, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
                except OSError as exc:
                    self.status(slot, dict(state="Fallido", error=str(exc)))

    def connected(self, slot):
        at, _ = self.live.get(slot, (0, {}))
        return bool(at and time.monotonic() - at < LIVE)

    def stop_confirmed(self, slot):
        receipt = self.complete(slot) or {}
        return slot in self.stop_receipts or receipt.get("state") == "Finalizado"

    def pending_stops(self):
        possible = set(self.peers if self.contacts is None else self.contacts) | self.live.keys()
        return [slot for slot in self.peers if (slot in possible or (self.folder / (slot + ".started.json")).is_file())
                and not self.stop_confirmed(slot)]

    def local_running(self):
        return any(process.poll() is None for process in self.children.values())

    def start_allowed(self):
        at, server = self.live.get("server", (0, {}))
        control = server.get("control", {})
        slots = set(self.plan["allocations"])
        return (self.plan.get("approval_required") and self.state.get("decision", "wait") == "wait"
                and time.monotonic() - at < LIVE and server.get("state") in {"Conectado", "Preparado"}
                and (server.get("preflight") or {}).get("ok") is True
                and control.get("phase") == "esperando" and set(control.get("prepared", [])) == slots
                and all(time.monotonic() - self.live.get(pc, (0, {}))[0] < LIVE
                        and self.live[pc][1].get("state") == "Preparado"
                        and (self.live[pc][1].get("preflight") or {}).get("ok") is True for pc in slots))

    def decide(self, decision):
        with self.local_lock:
            if self.state.get("decision") == decision:
                return
            if decision == "start" and not self.start_allowed():
                raise ValueError("Falta el preflight vigente del servidor o de algún generador")
            if decision not in ("start", "cancel"):
                raise ValueError("Acción inválida para esta sesión")
            if runner.read(runner.job_path(self.id) / "studio-result.json"):
                return
            self.state["decision"] = decision
            self.save()

    def resume(self):
        with self.local_lock:
            self.recovering = False

    def archive_failure(self, *, discard=False, confirmed=False):
        with self.local_lock:
            job = runner.job_path(self.id)
            if result := runner.read(job / "studio-result.json"):
                return result
            pending = self.pending_stops()
            if self.importing or self.local_running() or (discard and any(self.connected(slot) for slot in pending)):
                raise ValueError("Todavía hay participantes activos o se están recopilando los resultados")
            if pending and not (discard and confirmed):
                raise ValueError("Detención sin confirmar: " + ", ".join(pending))
            if not discard and self.state.get("decision") != "cancel":
                raise ValueError("Solicita primero la cancelación")
            self.decide("cancel")
            outcome = "abandonada" if discard else "cancelada"
            reason = "Sesión abandonada por el usuario" if discard else "Sesión cancelada por el usuario"
            if pending:
                reason += ". Detención remota sin confirmar: " + ", ".join(pending)
            manifest = self.plan["manifest"]
            row = self.plan.get("request", dict(scope="distribuido", experiment="certification",
                n=manifest["n"], v=manifest["v"], i=manifest["i"], workers=self.plan["workers"],
                generators=len(manifest["generators"]), mode="reproducción" if self.plan["groups"] else "benchmark"))
            row = dict(row, session=self.id, unconfirmed_stops=pending, lifecycle_outcome=outcome,
                       lan_artifacts=str(self.folder.relative_to(runner.RUNS.parent)))
            if lab := self.plan.get("lab"):
                row.update(lab=lab, started_at=lab.get("created_at"))
            server = runner.read(self.directory("server") / "server.json")
            generators = {spec["id"]: runner.read(self.directory(spec["id"].split("-")[0].upper()) /
                spec["id"] / "generator.json") for spec in manifest["generators"]}
            with runner.exclusive():
                job.mkdir(exist_ok=True)
                write_json(job / "request.json", row)
                reports = job / "reports"
                write_json(reports / "manifest.json", manifest)
                if server:
                    write_json(reports / "server/server.json", server)
                layout = RunManifest.parse(manifest)
                issues, producers = {}, set()
                for slot in self.peers:
                    source = self.directory(slot)
                    optional_clock(source / "clock.json", reports / slot, layout, slot, issues)
                    if slot == "server":
                        for path in source.glob("ruta-worker-*.json"):
                            owner = path.stem.rsplit("-", 1)[-1]
                            if owner.isdecimal() and int(owner) < self.plan["workers"]:
                                (reports / "server").mkdir(parents=True, exist_ok=True)
                                optional_trace(path, reports / "server", self.id, int(owner), issues)
                for spec in layout.generators:
                    source = self.directory(spec.id.split("-")[0].upper()) / spec.id
                    target = reports / spec.id
                    if report := generators[spec.id]:
                        write_json(target / "generator.json", report)
                    if (source / "positions.json").is_file() or (source / "ruta-generador.json").is_file():
                        target.mkdir(parents=True, exist_ok=True)
                        copy_recording(source, target, spec, layout, producers, issues)
                        optional_trace(source / "ruta-generador.json", target, self.id, spec.id, issues)
                # Las capturas recibidas sobreviven aunque falte el cierre global.
                row["recording_issues"] = issues
                write_json(job / "request.json", row)
                result = runner.collect(job, row, dict(server=server, generators=generators), reason)
            return result

    def snapshot(self, *, commands=False):
        with self.local_lock:
            return self.snapshot_locked(commands)

    def snapshot_locked(self, commands):
        job = runner.job_path(self.id)
        result = runner.read(job / "studio-result.json")
        if not result:
            self.start_local()
            self.schedule_import()
        pending = self.pending_stops()
        cancelling = self.state.get("decision") == "cancel"
        if cancelling and not result and not pending and not self.importing and not self.local_running():
            try:
                result = self.archive_failure()
            except (OSError, RuntimeError) as exc:
                self.import_error = str(exc)
        teams = []
        for slot in self.peers:
            _, live = self.live.get(slot, (0, {}))
            complete = self.complete(slot)
            state = live.get("state", "Desconectado")
            if self.children.get(slot) and self.children[slot].poll() not in (None, 0) and not complete:
                state = "Fallido"
            elif not self.connected(slot) and state != "Fallido":
                state = "Desconectado"
            if complete:
                state = "Importado" if result and not cancelling else complete["state"]
            if slot in self.stop_receipts and cancelling:
                state = "Detenido"
            teams.append(dict(live, id=slot, state=state, uploaded=bool(complete),
                              stop_unconfirmed=cancelling and slot in pending))
        connected = [slot for slot in self.peers if self.connected(slot) and not self.stop_confirmed(slot)]
        server = self.live.get("server", (0, {}))[1]
        server_phase = server.get("server", {}).get("state")
        if result:
            phase = {"abandonada": "Abandonada", "cancelada": "Cancelada",
                     "cierre válido": "Finalizada"}.get(result.get("outcome"), "Fallida")
            if not cancelling and result.get("outcome") is None:
                phase = "Finalizada"
        elif cancelling:
            phase = "Cancelando simulación"
        elif self.importing or any(team["uploaded"] for team in teams):
            phase = "Recopilando resultados"
        elif any(team["state"] == "Fallido" for team in teams):
            phase = "Fallida · seguimiento disponible"
        elif self.connected("server") and server.get("state") == "Ejecutando":
            phase = server_phase or "Registrando"
        elif not connected and pending:
            phase = "Participantes desconectados · seguimiento disponible"
        else:
            phase = "Esperando participantes"
        registration = None
        reading = server.get("server", {}).get("registration")
        if not result and (reading or server.get("state") == "Ejecutando"):
            registration = self.registration.update(
                reading or dict(expected=self.plan["manifest"]["n"], global_timeout_disabled=True),
                stale=bool(server.get("server", {}).get("stale")) or (
                    server.get("state") == "Ejecutando" and not self.connected("server")),
                failed=cancelling or any(team["state"] == "Fallido" for team in teams))
        response = dict(session=self.id, teams=teams, result=result, error=self.import_error or self.receiver_error,
                        registration=registration, recording=self.plan.get("recording"),
                        phase=phase, recovering=self.recovering, connected=connected, pending_stops=pending,
                        n=self.plan["manifest"]["n"], i=self.plan["manifest"]["i"], v=self.plan["manifest"]["v"],
                        lab=self.plan.get("lab"), can_start=not result and bool(self.start_allowed()),
                        decision=self.state.get("decision"), can_discard=not result and not self.importing
                        and not self.local_running() and not any(self.connected(slot) for slot in pending))
        if commands and self.http and not cancelling and not result:
            response["plan"] = self.commands()
        return response

    def close(self):
        if self.http:
            self.http.shutdown()
            self.http.server_close()
