"""Política ARQ, pacing, instrumentación y resultados; solo biblioteca estándar."""
from __future__ import annotations

import asyncio
import csv
from dataclasses import asdict, dataclass, field
import json
import math
import os
from pathlib import Path
import random
import socket
import tempfile
from typing import Optional


# Sin plazo global de REGISTRO: la fase dura hasta que todos los clientes confirman.
# Los RTO individuales, la tasa de registro y las ventanas siguen limitando el envío.
# Un valor numérico explícito solo se admite para pruebas de laboratorio dirigidas.
DEFAULT_REGISTRATION_TIMEOUT = None


@dataclass(frozen=True)
class RetryPolicy:
    timeout: float = 0.25
    max_timeout: float = 2.0
    max_attempts: int = 8  # incluye el envío inicial
    jitter: float = 0.2

    def __post_init__(self):
        if not (math.isfinite(self.timeout) and self.timeout > 0
                and math.isfinite(self.max_timeout) and self.max_timeout >= self.timeout):
            raise ValueError("RTO debe ser positivo y max-rto >= rto")
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 64:
            raise ValueError("max-attempts debe estar entre 1 y 64")
        if not math.isfinite(self.jitter) or not 0 <= self.jitter < 1:
            raise ValueError("jitter debe estar en [0,1)")

    def delay(self, attempt: int, rng: random.Random) -> float:
        return min(self.max_timeout, self.timeout * 2 ** (attempt - 1)) * rng.uniform(
            1 - self.jitter, 1)


class RetryExhausted(RuntimeError):
    pass


class RateLimiter:
    """Pacing compartido sin ráfaga acumulada; un consumidor despierto cada vez."""
    def __init__(self, rate: float, observe: bool = False):
        if not math.isfinite(rate) or rate <= 0:
            raise ValueError("la tasa debe ser positiva y finita")
        self.interval = 1 / rate
        self.next_at = 0.0
        self.lock = asyncio.Lock()
        self.observation = (dict(grants=0, queued_seconds=0., requested_sleep_seconds=0.,
            actual_sleep_seconds=0., oversleep_max_seconds=0., first_grant=None, last_grant=None)
            if observe else None)

    async def acquire(self):
        observation = self.observation
        queued = asyncio.get_running_loop().time() if observation is not None else None
        async with self.lock:
            loop = asyncio.get_running_loop()
            entered = loop.time() if observation is not None else None
            delay = self.next_at - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            self.next_at = loop.time() + self.interval
            if observation is not None:
                granted = self.next_at-self.interval
                observation['grants'] += 1
                observation['queued_seconds'] += entered-queued
                observation['requested_sleep_seconds'] += max(0, delay)
                observation['actual_sleep_seconds'] += granted-entered
                observation['oversleep_max_seconds'] = max(observation['oversleep_max_seconds'], granted-entered-max(0,delay))
                if observation['first_grant'] is None:
                    observation['first_grant'] = granted
                observation['last_grant'] = granted


@dataclass
class Counters:
    datagrams_sent: int = 0
    datagrams_received: int = 0
    ack_duplicates: int = 0
    ack_unique: int = 0
    position_duplicates: int = 0
    positions_unique: int = 0
    registration_duplicates: int = 0
    metrics_duplicates: int = 0
    retransmissions: int = 0
    timeouts: int = 0
    protocol_errors: int = 0
    socket_errors: int = 0
    failures: int = 0
    late_acks: int = 0
    tx_by_type: dict = field(default_factory=dict)
    rx_by_type: dict = field(default_factory=dict)

    def sent(self, kind: str):
        self.datagrams_sent += 1
        self.tx_by_type[kind] = self.tx_by_type.get(kind, 0) + 1

    def received(self, kind: str):
        self.rx_by_type[kind] = self.rx_by_type.get(kind, 0) + 1

    def report(self) -> dict:
        return asdict(self)


def configure_socket(transport, receive: int, send: int) -> dict:
    sock = transport.get_extra_info("socket")
    if sock is None:
        return {}
    for value in (receive, send):
        if type(value) is not int or value < 4096:
            raise ValueError("buffers UDP: mínimo 4096 bytes")
    # Un error se propaga: no anunciar un buffer que no se ha podido configurar.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, send)
    return {"receive_requested": receive, "send_requested": send,
            "receive_effective": sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF),
            "send_effective": sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)}


def percentiles(samples: list[float]) -> dict:
    ordered = sorted(samples)
    def rank(p: float, minimum: int) -> Optional[float]:
        return ordered[math.ceil(p * len(ordered)) - 1] if len(ordered) >= minimum else None
    return {"samples": len(ordered),
            "mean_ms": math.fsum(ordered) / len(ordered) if ordered else None,
            "p95_ms": rank(0.95, 20), "p99_ms": rank(0.99, 100)}


def write_json(path, data: dict) -> None:
    """Publicación atómica: el lector nunca ve un JSON a medio escribir."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(data, stream, ensure_ascii=False, allow_nan=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def default_server_result(session: str) -> Path:
    return Path("resultados") / session / "servidor.json"


def append_csv(path, fieldnames: list[str], row: dict) -> None:
    """Agrega una fila de métricas a un archivo CSV, creando la cabecera si no existe."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    exists = path.exists() and path.stat().st_size > 0
    with path.open("a", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fieldnames)
        if not exists:
            writer.writeheader()
        writer.writerow({k: row.get(k) for k in fieldnames})
        stream.flush()


def export_metrics_csv(report: dict, csv_dir=None) -> dict[str, str]:
    """Exporta los resultados consolidados del servidor a los 3 CSVs de métricas."""
    base_dir = Path(csv_dir) if csv_dir is not None else Path("resultados") / "csv"
    n = report.get("n")
    v = report.get("v")
    i = report.get("i")
    session = report.get("session", "")
    num_grupos = (n // v) if (n and v) else None
    acks_por_ciclo = (v - 1) if v else None
    sim_s = report.get("simulation_seconds")
    lat_global = report.get("latency_mean_ms")

    group_means = report.get("group_means_ms") or {}
    group_vals = list(group_means.values())
    grupo_min = min(group_vals) if group_vals else None
    grupo_max = max(group_vals) if group_vals else None
    grupo_1 = group_means.get("1") if "1" in group_means else group_means.get(1)

    counters = report.get("counters") or {}
    tx_by_type = counters.get("tx_by_type") or {}
    rx_by_type = counters.get("rx_by_type") or {}
    data_tx = tx_by_type.get("POSICION", 0) + tx_by_type.get("ACK", 0)
    data_rx = rx_by_type.get("POSICION", 0) + rx_by_type.get("ACK", 0)
    if not data_tx and n and v and i:
        data_tx = 2 * n * i * (v - 1)
    if not data_rx and n and v and i:
        data_rx = n * i * v

    tp_app = (n * i / sim_s) if (n and i and sim_s and sim_s > 0) else None
    tp_tx = report.get("data_tx_per_second") or ((data_tx / sim_s) if (sim_s and sim_s > 0) else None)
    tp_rx = report.get("data_rx_per_second") or ((data_rx / sim_s) if (sim_s and sim_s > 0) else None)

    fmt = lambda val: round(val, 4) if isinstance(val, float) else val

    # 1. CSV Métrica 1: Latencia vs N (Clientes)
    path_lat_n = base_dir / "latencia_vs_n.csv"
    fields_lat_n = [
        "sesion", "n", "v", "i", "num_grupos",
        "latencia_media_global_ms", "latencia_grupo_min_ms",
        "latencia_grupo_max_ms", "latencia_grupo_1_ms", "simulation_seconds",
    ]
    append_csv(path_lat_n, fields_lat_n, {
        "sesion": session,
        "n": n,
        "v": v,
        "i": i,
        "num_grupos": num_grupos,
        "latencia_media_global_ms": fmt(lat_global),
        "latencia_grupo_min_ms": fmt(grupo_min),
        "latencia_grupo_max_ms": fmt(grupo_max),
        "latencia_grupo_1_ms": fmt(grupo_1),
        "simulation_seconds": fmt(sim_s),
    })

    # 2. CSV Métrica 2: Latencia vs V (Tamaño de grupo / vecinos)
    path_lat_v = base_dir / "latencia_vs_v.csv"
    fields_lat_v = [
        "sesion", "v", "n", "i", "num_grupos", "acks_por_iteracion",
        "latencia_media_global_ms", "latencia_grupo_min_ms",
        "latencia_grupo_max_ms", "simulation_seconds",
    ]
    append_csv(path_lat_v, fields_lat_v, {
        "sesion": session,
        "v": v,
        "n": n,
        "i": i,
        "num_grupos": num_grupos,
        "acks_por_iteracion": acks_por_ciclo,
        "latencia_media_global_ms": fmt(lat_global),
        "latencia_grupo_min_ms": fmt(grupo_min),
        "latencia_grupo_max_ms": fmt(grupo_max),
        "simulation_seconds": fmt(sim_s),
    })

    # 3. CSV Métrica 3: Throughput vs N (Productividad de aplicación y de servidor)
    path_tp = base_dir / "throughput_vs_n.csv"
    fields_tp = [
        "sesion", "n", "v", "i", "simulation_seconds",
        "throughput_app_posicion_s", "throughput_servidor_tx_datagramas_s",
        "throughput_servidor_rx_datagramas_s", "datagramas_conmutados_tx",
    ]
    append_csv(path_tp, fields_tp, {
        "sesion": session,
        "n": n,
        "v": v,
        "i": i,
        "simulation_seconds": fmt(sim_s),
        "throughput_app_posicion_s": fmt(tp_app),
        "throughput_servidor_tx_datagramas_s": fmt(tp_tx),
        "throughput_servidor_rx_datagramas_s": fmt(tp_rx),
        "datagramas_conmutados_tx": data_tx,
    })

    return {
        "latencia_vs_n": str(path_lat_n),
        "latencia_vs_v": str(path_lat_v),
        "throughput_vs_n": str(path_tp),
    }


def positive(value: float, name: str) -> None:
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} debe ser positivo y finito")


def optional_registration_timeout(value, name='plazo global de registro'):
    """None desactiva el plazo global; cualquier otro valor debe ser positivo y finito."""
    if value is not None:
        positive(value, name)
    return value


def add_common_arguments(parser):
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8888)
    parser.add_argument("-N", "--clients", type=int, default=100)
    parser.add_argument("-V", "--neighbors", type=int, default=25)
    parser.add_argument("-I", "--iterations", type=int, default=5)
    parser.add_argument("--rto", type=float, default=0.25)
    parser.add_argument("--max-rto", type=float, default=2.0)
    parser.add_argument("--max-attempts", type=int, default=8,
                        help="máximo de envíos por operación, incluido el inicial")
    parser.add_argument("--jitter", type=float, default=0.2)
    parser.add_argument("--deadline", type=float, default=120.0,
                        help="límite administrativo en segundos; empieza al completarse REGISTRO")
    parser.add_argument("--benchmark", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--result", help="resultado JSON del proceso")


def policy_from(args) -> RetryPolicy:
    return RetryPolicy(args.rto, args.max_rto, args.max_attempts, args.jitter)
