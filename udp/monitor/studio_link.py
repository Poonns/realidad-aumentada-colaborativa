"""Cliente TCP del colector Studio. Independiente del protocolo UDP."""
from hashlib import sha256
import http.client
import json
from pathlib import Path
import sys
import subprocess
import threading
import time

from core.position_recording import clock_domain, host_clock_ns
from core.runtime import write_json
from core.protocol import MULTIPLEXED_VERSION
from monitor.config import lan_ip

CHUNK = 1024 * 1024
MAX_CONTROL = CHUNK
CLOCK_PERIOD = 15
PROBES = 5
CANCELLATION = 'Sesión cancelada en RAC Studio'


class StudioCancelled(ValueError):
    pass


def project_identity(root=Path(__file__).resolve().parents[2]):
    try:
        commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True,
                                         stderr=subprocess.DEVNULL, timeout=5).strip()
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError("Se necesita un checkout Git de RAC para verificar la versión del laboratorio") from exc
    udp = root / "udp"
    sources = [root / "run.py", root / "server_run.py", udp / "Dockerfile",
               *udp.glob("*.py"), *udp.glob("core/*.py"), *udp.glob("monitor/*.py"), *udp.glob("demo/*.py")]
    fingerprint = sha256()
    for path in sorted(sources):
        fingerprint.update(path.relative_to(root).as_posix().encode() + b"\0")
        # Git con autocrlf en Windows debe producir la misma huella.
        fingerprint.update(path.read_bytes().replace(b"\r\n", b"\n"))
    return dict(commit=commit, source=fingerprint.hexdigest(), wire=MULTIPLEXED_VERSION)


def capture_flags(groups, recording=None, *, clients=(), limit=6000):
    if recording:
        mode = recording["mode"]
        if mode == "off":
            return []
        flags = ["--trace-paths", "--trace-causal", "--trace-events", str(recording["limit"])]
        if mode == "full":
            return flags + ["--trace-full"]
        return flags + ["--trace-sample-only",
                         *[value for group in recording["groups"] for value in ("--trace-group", str(group))],
                         *[value for client in recording["clients"] for value in ("--trace-client", str(client))]]
    if not groups:
        return []
    return ["--trace-paths", "--trace-causal", "--trace-events", str(limit),
            *[value for group in groups for value in ("--trace-group", str(group))],
            *[value for client in clients for value in ("--trace-client", str(client))]]


def artifacts(folder, plan, slot):
    if plan.get("lab"):
        extra = ["preflight.json"]
    else:
        extra = []
    if slot == "server":
        names = ["manifest.json", "snapshot.json", "server.json", "clock.json"]
        names += [f"ruta-worker-{j}.json" for j in range(plan["workers"])]
    else:
        names = ["manifest.json", "snapshot.json", "resources.json", "clock.json"]
        for spec in plan["manifest"]["generators"]:
            producer = spec["id"]
            if producer.split("-")[0].upper() == slot:
                names.extend(f"{producer}/{name}" for name in ("generator.json", "monitor.json",
                             "positions.json", "positions.racbin", "ruta-generador.json"))
    return names + extra


def digest_file(path):
    digest = sha256()
    with path.open("rb") as stream:
        while data := stream.read(CHUNK):
            digest.update(data)
    return digest.hexdigest()


class StudioLink:
    def __init__(self, fields):
        self.fields = {key: fields[key] for key in ("host", "port", "session", "slot", "ticket")}
        self.fields["host"] = lan_ip(self.fields["host"])
        self.base = f'/session/{self.fields["session"]}/{self.fields["slot"]}'

    def request(self, verb, payload=None, *, path="", offset=None, timeout=4, identity=None):
        connection = http.client.HTTPConnection(self.fields["host"], self.fields["port"], timeout=timeout)
        headers = {"Authorization": "Bearer " + self.fields["ticket"]}
        if identity:
            headers.update({f"X-RAC-{key}": str(value) for key, value in identity.items()})
        if offset is not None:
            headers.update({"X-RAC-File": path, "X-RAC-Offset": str(offset)})
        elif payload is not None:
            payload = json.dumps(payload, allow_nan=False).encode()
        try:
            connection.request("POST" if payload is not None else "GET", self.base + "/" + verb, payload, headers)
            response = connection.getresponse()
            raw = response.read(MAX_CONTROL + 1)
            if len(raw) > MAX_CONTROL:
                raise ValueError("Respuesta Studio demasiado grande")
            data = json.loads(raw)
            if response.status == 400 and data.get('error') == CANCELLATION:
                raise StudioCancelled(CANCELLATION)
            if response.status >= 500:
                raise OSError(data.get("error", "Studio no disponible"))
            if response.status != 200:
                raise ValueError(data.get("error", f"Studio HTTP {response.status}"))
            return data
        except (http.client.HTTPException, json.JSONDecodeError) as exc:
            raise OSError(f"Conexión con Studio: {exc}") from exc
        finally:
            connection.close()

    def plan(self, intent="plan"):
        try:
            identity = project_identity()
        except ValueError:
            identity = None
        return self.request(intent, identity=identity)

    def cancelled(self):
        try:
            return self.request("decision", timeout=.5).get("decision") == "cancel"
        except StudioCancelled:
            return True
        except (OSError, ValueError):
            return False

    def confirm_stop(self):
        try:
            self.request("stopped", {}, timeout=2)
        except (OSError, ValueError):
            pass

    def clock(self):
        samples, rejected = [], 0
        for _ in range(PROBES):
            try:
                local_sent = host_clock_ns()
                reply = self.request("clock", timeout=.5)
                local_received = host_clock_ns()
                samples.append(dict(a=local_sent, b=reply["receive_ns"], c=reply["send_ns"],
                                    d=local_received, reference=reply["reference"]))
            except (OSError, ValueError, KeyError):
                rejected += 1
        return dict(domain=clock_domain(), platform=sys.platform,
                    shared=True, basis="host" if sys.platform in ("darwin", "win32") else "perf",
                    samples=samples, failed=rejected)

    def upload(self, folder, plan):
        files = {}
        for name in artifacts(folder, plan, self.fields["slot"]):
            path = folder / name
            if path.is_file():
                files[name] = dict(size=path.stat().st_size, sha256=digest_file(path))
        for attempt in range(3):
            try:
                offsets = self.request("inventory", files)
                for name, start in offsets.items():
                    with (folder / name).open("rb") as stream:
                        stream.seek(start)
                        sent = start
                        while data := stream.read(CHUNK):
                            sent = self.request("chunk", data, path=name, offset=sent)["offset"]
                return self.request("done", {})
            except OSError:
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)


class Publisher:
    """Toma muestras y publica estado sin bloquear bucles RAC ni su TUI."""
    def __init__(self, link, plan, folder, state, clock=None):
        self.link, self.plan, self.folder, self.state = link, plan, folder, state
        self.clock = clock or link.clock
        self.stop = threading.Event()
        self.cancelled = threading.Event()
        self.rounds = []
        self.thread = threading.Thread(target=self.watch, name="rac-studio-link", daemon=True)

    def watch(self):
        next_state = 0.
        next_clock = 0.
        phase = None
        while not self.stop.is_set():
            now = time.monotonic()
            if now >= next_state:
                try:
                    snapshot = self.state()
                    target = (snapshot["state"], snapshot.get("server", {}).get("state"))
                    if target != phase:
                        phase = target
                        next_clock = now
                    self.link.request("status", dict(snapshot, clock_rounds=sum(bool(b["samples"]) for b in self.rounds)))
                except StudioCancelled:
                    self.cancelled.set()
                    return
                except (OSError, ValueError):
                    pass
                next_state = now + 2
            if now >= next_clock:
                try:
                    burst = self.clock()
                    if burst is not None:
                        self.rounds.append(burst)
                    next_clock = now + (CLOCK_PERIOD if burst and burst["samples"] else 2)
                except (OSError, ValueError):
                    next_clock = now + 2
            self.stop.wait(.25)

    def start(self):
        write_json(self.folder / "studio-transfer.json", self.link.fields)
        self.thread.start()

    def finish(self, *, final_clock=True, failed=False):
        self.stop.set()
        self.thread.join(timeout=12)
        if final_clock and not self.thread.is_alive() and not self.cancelled.is_set():
            try:
                burst = self.clock()
                if burst:
                    self.rounds.append(burst)
            except (OSError, ValueError):
                pass
        write_json(self.folder / "clock.json", dict(session=self.link.fields["session"],
                   digest=self.plan["digest"], slot=self.link.fields["slot"], bursts=list(self.rounds)))
        if self.cancelled.is_set():
            return False
        try:
            self.link.request("status", dict(self.state(), state="Recopilando resultados", failed=failed))
            self.link.upload(self.folder, self.plan)
        except StudioCancelled:
            self.cancelled.set()
            return False
        except (OSError, ValueError) as exc:
            print(f"RAC Studio · {exc}. Reintenta con --upload-results {self.folder}", file=sys.stderr)
            return False
        return True


def arguments(parser, *, server=False):
    parser.add_argument("--studio", nargs=4, metavar=("IP", "PUERTO", "SESIÓN", "TICKET"))
    if not server:
        parser.add_argument("--studio-slot", help="identidad de equipo asignada por Studio")
    parser.add_argument("--upload-results", type=Path, help="reanudar la transferencia de esta carpeta")


def link_from_args(config, slot):
    values = getattr(config, "studio", None)
    if not values:
        return None
    host, port, session, ticket = values
    return StudioLink(dict(host=host, port=int(port), session=session, slot=slot, ticket=ticket))


def connect(config, slot):
    link = link_from_args(config, slot)
    if not link:
        return None, None
    return link, link.plan("preflight-plan" if getattr(config, "preflight", False) else "plan")


def report_failure(config, slot, error):
    try:
        link = link_from_args(config, slot)
        if link:
            link.request("status", dict(state="Fallido", error=str(error)), timeout=.5)
    except (OSError, ValueError):
        pass


def resume(folder):
    link = StudioLink(json.loads((folder / "studio-transfer.json").read_text(encoding="utf-8")))
    link.upload(folder, link.plan("upload-plan"))
    print("Resultados verificados en RAC Studio.")
    return 0


def docker_clock(session, link):
    import subprocess
    try:
        probe = subprocess.run(["docker", "exec", "-i", session, "python3.14t", "-B", "-m", "monitor.studio_link"],
                               input=json.dumps(link.fields), capture_output=True, text=True, check=True, timeout=9)
        return json.loads(probe.stdout)
    except (subprocess.SubprocessError, json.JSONDecodeError):
        return None


if __name__ == "__main__":
    print(json.dumps(StudioLink(json.load(sys.stdin)).clock()))
