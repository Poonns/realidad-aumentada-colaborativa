"""API loopback de RAC Studio. Únicamente lanza configuraciones RAC validadas."""
import argparse
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import select
import signal
import subprocess
import sys
from threading import RLock
from urllib.parse import parse_qs, urlsplit

import lab_campaigns
import replay
from resource_report import read_resources
import runner
import storage
from monitor.config import UDP_PORT
from shutil import copyfileobj

STUDIO = Path(__file__).resolve().parent


class StudioServer(ThreadingHTTPServer):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.child_lock = RLock()
        self.stopping = False
        self.lan = self.active = None
        self.local_recovery_error = None
        saved = runner.read(runner.RUNS / "active-local.json") or {}
        self.session = storage.session_id(saved["session"]) if saved.get("session") else None

    @staticmethod
    def lan_pointer():
        return runner.RUNS.parent / "studio-lan/active.json"

    def restore_lan(self):
        from lan_session import Session
        saved = runner.read(self.lan_pointer()) or {}
        if session := saved.get("session"):
            job = runner.job_path(session)
            if (job / "studio-result.json").is_file():
                runner.write_json(self.lan_pointer(), {"session": None})
            else:
                self.lan = Session.restore(job.name)

    def retire_lan(self, session):
        with self.child_lock:
            saved = runner.read(self.lan_pointer()) or {}
            if saved.get("session") == session:
                runner.write_json(self.lan_pointer(), {"session": None})

    def local_pending(self):
        if self.active is not None and self.active.poll() is None:
            return True
        if not self.session:
            return False
        job = runner.job_path(self.session)
        if not (job / "request.json").is_file():
            return False
        result = runner.read(job / "studio-result.json")
        return not result or (result.get("cleanup_errors") and not (job / "cleanup-confirmed.json").is_file())

    def ensure_idle(self):
        if (self.stopping or self.local_pending()
                or self.lan and not (runner.job_path(self.lan.id) / "studio-result.json").is_file()):
            raise ValueError("Ya hay una campaña pendiente. Reanuda el seguimiento o cierra esa sesión.")
        with runner.exclusive():
            pass

    def spawn(self, row):
        with self.child_lock:
            self.ensure_idle()
            job = runner.new_job(row)
            runner.write_json(runner.RUNS / "active-local.json", {"session": job.name})
            self.session = job.name
            self.local_recovery_error = None
            with (job / "studio.log").open("w") as log:
                self.active = subprocess.Popen([sys.executable, "-B", str(Path(__file__)), "_run", job.name],
                                               stdout=log, stderr=subprocess.STDOUT)
            return job.name

    def cancel_local(self, session):
        with self.child_lock:
            job = runner.job_path(session)
            result = runner.read(job / "studio-result.json")
            if result and (not result.get("cleanup_errors") or (job / "cleanup-confirmed.json").is_file()):
                return {"cancelling": False}
            if session != self.session or not (job / "request.json").is_file():
                raise ValueError("La campaña no pertenece a este supervisor")
            runner.request_cancel(job)
            self.local_recovery_error = None
            self.recover_cancel(job)
            return {"cancelling": self.local_pending()}

    def recover_cancel(self, job):
        if self.local_recovery_error or self.active is not None and self.active.poll() is None:
            return
        try:
            with runner.exclusive():
                # Once the supervisor has finished, recover only this job's Compose project.
                result = runner.read(job / "studio-result.json")
                if not result or result.get("cleanup_errors"):
                    runner.cleanup_cancelled_job(job)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            if str(exc) != "Otra campaña local está activa":
                self.local_recovery_error = str(exc)
                raise


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kw):
        super().__init__(*args, directory=str(STUDIO / "dist"), **kw)

    def valid_host(self):
        port = self.server.server_port
        return self.headers.get("Host") in (f"127.0.0.1:{port}", f"localhost:{port}")

    def reply(self, result, status=200):
        data = json.dumps(result, ensure_ascii=False, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def replay_lock(self, job):
        with storage.use(job, recording=True):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(b"data: locked\n\n")
                self.wfile.flush()
                while not self.server.stopping:
                    readable, _, _ = select.select([self.connection], [], [], 1)
                    if readable:
                        return  # la pestaña cerró el flujo
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
            except (ConnectionError, OSError):
                pass

    def result_file(self, job, index):
        report = replay.reports(job)[index]
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(report.stat().st_size))
        self.end_headers()
        with report.open("rb") as stream:
            self.copyfile(stream, self.wfile)

    def do_GET(self):
        if not self.valid_host():
            return self.reply({"error": "Host local inválido"}, 403)
        path = urlsplit(self.path)
        parts = path.path.strip("/").split("/")
        query = parse_qs(path.query)
        number = lambda key, default=None: int(query[key][0]) if key in query else default
        if not path.path.startswith("/api/"):
            return super().do_GET()
        try:
            if parts == ["api", "storage"]:
                return self.reply(storage.inventory(runner.RUNS))
            if parts == ["api", "history"]:
                return self.reply(runner.history())
            if parts == ["api", "lab"]:
                return self.reply(lab_campaigns.results(lab_campaigns.settings()))
            if parts == ["api", "lab.csv"]:
                data = lab_campaigns.export_csv(lab_campaigns.results(lab_campaigns.settings())["results"])
                self.send_response(200)
                self.send_header("Content-Type", "text/csv; charset=utf-8")
                self.send_header("Content-Disposition", "attachment; filename=rac-laboratorio.csv")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if parts == ["api", "study.csv"]:
                ledger = runner.RUNS / "study.csv"
                if not ledger.is_file():
                    raise ValueError("El CSV se genera al finalizar la primera ejecución")
                self.send_response(200)
                self.send_header("Content-Type", "text/csv; charset=utf-8")
                self.send_header("Content-Length", str(ledger.stat().st_size))
                self.end_headers()
                with ledger.open("rb") as stream:
                    copyfileobj(stream, self.wfile)
                return
            if parts == ["api", "active"]:
                lan = self.server.lan
                if lan and not (runner.job_path(lan.id) / "studio-result.json").is_file():
                    return self.reply({"session": lan.id, "lan": True, "recovering": lan.recovering})
                if self.server.local_pending():
                    return self.reply({"session": self.server.session, "recovering": self.server.active is None})
                return self.reply({"session": None})
            if parts[:2] != ["api", "runs"] or len(parts) < 3:
                raise ValueError("Ruta API inexistente")
            job = runner.job_path(parts[2])
            tail = parts[3:]
            if not tail:
                lan = self.server.lan
                if lan and lan.id == job.name:
                    response = lan.snapshot(commands=query.get("commands") == ["1"])
                    if response["result"]:
                        self.server.retire_lan(lan.id)
                    return self.reply(response)
                state = runner.state(job)
                if self.server.session == job.name:
                    if (job / "cancel.json").is_file() and self.server.local_pending():
                        try:
                            with self.server.child_lock:
                                self.server.recover_cancel(job)
                                state = runner.state(job)
                        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                            state.pop("result", None)
                            state.update(phase="Limpieza pendiente", error=str(exc))
                        else:
                            if self.server.local_pending():
                                state.pop("result", None)
                                if self.server.local_recovery_error:
                                    state.update(phase="Limpieza pendiente", error=self.server.local_recovery_error)
                                else:
                                    state["phase"] = "Cancelando simulación"
                    if not state.get("result") and self.server.active is not None and self.server.active.poll() is not None:
                        state.update(phase="Supervisión interrumpida",
                                     error="El supervisor terminó sin informe final. Puedes solicitar la limpieza de esta sesión.")
                    if not state.get("result") and self.server.active is None:
                        state["recovering"] = True
                return self.reply(state)
            if tail == ["lease"]:
                return self.replay_lock(job)
            if tail and tail[0] in ("replay", "positions.racbin", "rows", "trace", "reports", "resources", "origins"):
                with storage.use(job, recording=tail[0] not in ("reports", "resources", "origins")):
                    return self.run_file(job, tail, query, number)
            raise ValueError("Ruta API inexistente")
        except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.SubprocessError) as exc:
            return self.reply({"error": str(exc)}, 400)

    def run_file(self, job, tail, query, number):
        generator = query.get("generator", [""])[0]
        if tail == ["replay"]:
            return self.reply(replay.describe(job))
        if tail == ["positions.racbin"]:
            length, chunks = replay.binary_stream(job, generator)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(length))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                for chunk in chunks:
                    self.wfile.write(chunk)
            except (ConnectionError, ValueError, OSError) as exc:
                self.log_error("Grabación interrumpida: %s", exc)
            return
        if tail == ["rows"]:
            return self.reply(replay.page(job, generator, max(0, number("offset", 0))))
        if tail == ["trace"]:
            return self.reply(replay.observations(job, number("client"), number("iteration"),
                                                  overview=query.get("overview") == ["1"], group=number("group"),
                                                  generator=generator or "all", drawing=query.get("drawing") == ["1"]))
        if tail == ["resources"]:
            return self.reply(read_resources(job))
        if tail == ["origins"]:
            return self.reply(replay.origins(job))
        if tail == ["reports"]:
            return self.reply([p.name for p in replay.reports(job)])
        if len(tail) == 2 and tail[0] == "reports" and tail[1].isascii() and tail[1].isdigit():
            return self.result_file(job, int(tail[1]))
        raise ValueError("Ruta API inexistente")

    def prepare_lan(self, row, local_pc, local_server):
        from lan_session import Session
        with self.server.child_lock:
            self.server.ensure_idle()
            current = self.server.lan
            new = Session.prepare(row, local_pc=local_pc, local_server=local_server)
            if current:
                current.close()
            self.server.lan = new
            runner.write_json(self.server.lan_pointer(), {"session": new.id})
            return self.reply(new.snapshot(commands=True), 202)

    def do_POST(self):
        origin = f"http://{self.headers.get('Host')}"
        if (not self.valid_host() or self.headers.get("Origin") not in (None, origin)
                or self.headers.get_content_type() != "application/json"):
            return self.reply({"error": "Solicitud local no autorizada"}, 403)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 65536:
                raise ValueError("Tamaño de solicitud inválido")
            data = json.loads(self.rfile.read(length))
            if self.path in ("/api/storage/preview", "/api/storage/delete") and isinstance(data, dict):
                action, session = data.get("action"), data.get("session")
                if self.path.endswith("/preview"):
                    return self.reply(storage.preview(runner.RUNS, action, session))
                with self.server.child_lock:
                    if self.server.active is not None and self.server.active.poll() is None:
                        raise ValueError("Espera a que finalice la campaña activa")
                    with runner.exclusive():
                        return self.reply(storage.delete(runner.RUNS, action, session, data.get("receipt")))
            if self.path == "/api/lab/settings":
                config = lab_campaigns.settings(data)
                runner.write_json(lab_campaigns.settings_path(), config)
                return self.reply(lab_campaigns.results(config))
            if self.path == "/api/lab/prepare":
                if not isinstance(data, dict) or set(data) != {"case"}:
                    raise ValueError("Selecciona un nivel guardado")
                return self.prepare_lan(lab_campaigns.launch(data["case"]), 1, False)
            if self.path in ("/api/lan/start", "/api/lan/cancel", "/api/lan/archive", "/api/lan/discard", "/api/lan/resume"):
                with self.server.child_lock:
                    if not isinstance(data, dict):
                        raise ValueError("Identificador de sesión inválido")
                    lan = self.server.lan
                    session = storage.session_id(data.get("session"))
                    action = self.path.rsplit("/", 1)[1]
                    if not lan or session != lan.id:
                        result = runner.read(runner.job_path(session) / "studio-result.json")
                        if result and action in ("cancel", "archive", "discard") and result.get("outcome") in ("cancelada", "abandonada"):
                            return self.reply({"result": result})
                        raise ValueError("Sesión Studio desconocida")
                    if action == "resume":
                        lan.resume()
                    elif action in ("archive", "discard"):
                        lan.archive_failure(discard=action == "discard", confirmed=data.get("confirmed") is True)
                    else:
                        lan.decide(action)
                    response = lan.snapshot()
                    if response["result"]:
                        self.server.retire_lan(lan.id)
                    return self.reply(response)
            if self.path == "/api/lan/retry":
                lan = self.server.lan
                if not isinstance(data, dict) or not lan or data.get("session") != lan.id:
                    raise ValueError("Sesión Studio desconocida")
                lan.schedule_import(retry=True)
                return self.reply(lan.snapshot())
            if self.path == "/api/runs":
                managed = data.pop("managed", False) if isinstance(data, dict) else False
                local_pc = data.pop("local_pc", 0) if isinstance(data, dict) else 0
                local_server = data.pop("local_server", False) if isinstance(data, dict) else False
                row = runner.launch_config(data) if isinstance(data, dict) and "profile" in data else runner.config(data)
                if row["scope"] == "distribuido":
                    if not managed:
                        return self.reply({"plan": runner.distributed_plan(row)})
                    return self.prepare_lan(row, local_pc, local_server)
                return self.reply({"session": self.server.spawn(row)}, 202)
            if self.path == "/api/cancel" and isinstance(data, dict):
                return self.reply(self.server.cancel_local(storage.session_id(data.get("session"))), 202)
            raise ValueError("Ruta API inexistente")
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            return self.reply({"error": str(exc)}, 400)


def serve(port):
    if not (STUDIO / "dist/index.html").exists():
        raise ValueError("Compila la interfaz con npm --prefix rac-studio run build")
    with StudioServer(("127.0.0.1", port), Handler) as httpd:
        try:
            httpd.restore_lan()
        except (ValueError, KeyError, OSError) as exc:
            print(f"RAC Studio · Estado LAN no legible: {exc}", file=sys.stderr)
        def interrupt(*_):
            raise KeyboardInterrupt

        signal.signal(signal.SIGTERM, interrupt)
        print(f"RAC Studio disponible en http://127.0.0.1:{port}/", flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            httpd.stopping = True
            if httpd.lan:
                httpd.lan.close()
            if httpd.active and httpd.active.poll() is None:
                runner.request_cancel(runner.job_path(httpd.session))
                httpd.active.wait()  # Compose ejecuta su finally antes de devolver el control.


def run_batch(file, *, saturation=False):
    rows = json.loads(Path(file).read_text())
    if not isinstance(rows, list) or not rows:
        raise ValueError("La batería debe ser una lista no vacía de configuraciones")
    configs = [runner.config(dict(row, experiment="saturation") if saturation else row) for row in rows]
    if any(row["experiment"] == "saturation" for row in configs) and not saturation:
        raise ValueError("Usa batch --saturation para autorizar una serie de saturación")
    if any(row["scope"] != "local" for row in configs):
        raise ValueError("La batería solo ejecuta casos locales")
    if saturation:
        settings = ("v", "i", "workers", "generators")
        if any(any(row[key] != configs[0][key] for key in settings) for row in configs):
            raise ValueError("Saturación requiere los mismos V, I, workers y generadores en toda la serie")
        if any(b["n"] < a["n"] for a, b in zip(configs, configs[1:])):
            raise ValueError("Ordena los niveles de saturación por N")
    previous = {}
    for row in configs:
        key = (row["v"], row["i"], row["workers"], row["generators"], row["mode"], row["detail"])
        baseline = previous.get(key)
        if not saturation and baseline and row["n"] > baseline["n"] and (baseline["rtt_p99_ms"] or 0) >= 2500:
            print("Escalado detenido: p99 del nivel anterior alcanzó el RTO de POSICION.", file=sys.stderr)
            return 1
        job = runner.new_job(row)
        result = runner.run_job(job)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        if saturation:
            # Un resultado degradado con cierre válido es una medición. Un
            # fallo de recursos, proceso o protocolo corta la serie.
            if result["outcome"] != "cierre válido":
                return 1
            if runner.all_expired(result):
                print("100 % de iteraciones expiradas", file=sys.stderr)
                break
            continue
        if result["classification"] != "superada":
            lower = baseline["n"] if baseline else None
            gap = (row["n"] - lower) if lower else 0
            # Only an integrity result with a valid shutdown permits testing an intermediate point.
            if (result["classification"] == "no superada" and result["reason"] == "integridad inferior al 99 %"
                    and result["administrative_close"] and gap >= 2 * row["v"]):
                middle = ((lower + row["n"]) // (2 * row["v"])) * row["v"]
                trial = runner.run_job(runner.new_job(dict(row, n=middle)))
                print(json.dumps(trial, ensure_ascii=False), flush=True)
            return 1
        previous[key] = result
    return 0


def preflight_session_udp(session, pc, udp_port, ports):
    from core.distributed_config import RunManifest
    from monitor.config import route_ip
    from monitor.plan import preflight

    folder = runner.RUNS.parent / "studio-lan" / storage.session_id(session)
    state = runner.read(folder / "session.json")
    if not state:
        raise ValueError("No se encontró el plan guardado de la sesión Studio")
    try:
        plan = state["plan"]
        manifest = RunManifest.parse(plan["manifest"])
        digest, host = plan["digest"], plan["server_host"]
    except (KeyError, TypeError) as exc:
        raise ValueError("El plan guardado de Studio está incompleto") from exc
    if manifest.session != session or manifest.digest != digest:
        raise ValueError("El manifiesto guardado no coincide con la sesión Studio")
    if not 1 <= udp_port <= 65535:
        raise ValueError("puerto servidor fuera de 1–65535")
    return preflight(manifest, pc, host, udp_port, ports, local_host=route_ip(host, udp_port))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    subs.add_parser("images")
    subs.add_parser("audit")
    ui = subs.add_parser("serve")
    ui.add_argument("--port", type=int, default=5174)
    batch = subs.add_parser("batch")
    batch.add_argument("file")
    batch.add_argument("--saturation", action="store_true")
    preflight = subs.add_parser("preflight", help="comprobar un caso local sin ejecutar RAC")
    preflight.add_argument("file")
    udp = subs.add_parser("preflight-udp", help="reservar y liberar los sockets de un PC de una sesión Studio guardada")
    udp.add_argument("session")
    udp.add_argument("pc", help="puesto asignado al equipo actual, por ejemplo PC1")
    udp.add_argument("--ports", type=int, nargs=2, metavar=("DESDE", "HASTA"))
    udp.add_argument("--udp-port", type=int, default=UDP_PORT)
    lan = subs.add_parser("import-lan", help="recopilar una sesión RAC de sus carpetas finales")
    lan.add_argument("server")
    lan.add_argument("generators", nargs="+")
    child = subs.add_parser("_run")
    child.add_argument("session")
    args = parser.parse_args()
    try:
        if args.action == "images":
            with runner.exclusive():
                print(json.dumps(runner.build_images(), indent=2))
        elif args.action == "audit":
            print(json.dumps({v: runner.audit_wire(250000, v, 5) for v in runner.VS}, indent=2))
        elif args.action == "serve":
            serve(args.port)
        elif args.action == "batch":
            return run_batch(args.file, saturation=args.saturation)
        elif args.action == "preflight":
            row = runner.config(json.loads(Path(args.file).read_text()))
            if row["scope"] != "local":
                raise ValueError("El preflight solo comprueba el laboratorio local")
            with runner.exclusive():
                try:
                    print(json.dumps(runner.preflight(row, runner.prepared_images()), indent=2))
                except runner.MemoryPreflightError as exc:
                    print(json.dumps({"memory": exc.diagnostics, "error": str(exc)}, ensure_ascii=False, indent=2))
                    return 1
        elif args.action == "preflight-udp":
            report = preflight_session_udp(args.session, args.pc.upper(), args.udp_port, args.ports)
            print(json.dumps(report, ensure_ascii=False, indent=2))
        elif args.action == "import-lan":
            from lan_import import import_session
            print(json.dumps(import_session(args.server, args.generators), ensure_ascii=False))
        else:
            result = runner.run_job(runner.job_path(args.session))
            successful = (result["outcome"] == "cierre válido" if result["experiment"] == "saturation"
                          else result["classification"] == "superada")
            return 0 if successful else 1
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        print(f"RAC Studio: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
