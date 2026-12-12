"""Plan persistente del laboratorio. Preparar un nivel nunca ejecuta DATA."""
import csv
from hashlib import sha256
from io import StringIO
import json
from ipaddress import IPv4Address

import runner
from monitor.plan import make_plan
from monitor.studio_link import project_identity

LEVELS = (10_000, 25_000, 50_000, 75_000, 100_000, 125_000, 150_000,
          200_000, 250_000, 300_000, 350_000)
WEIGHTS = (25, 20, 20, 20, 15)
DEFAULT = dict(host="", processes=[2, 2, 2, 2, 2], quotas={}, repeats=1,
               workers_n=100_000, lower=150_000, upper=200_000, increment=10_000)


def settings_path():
    return runner.RUNS.parent / "studio-laboratorio.json"


def settings(data=None):
    if data is None:
        return DEFAULT | (runner.read(settings_path()) or {})
    if not isinstance(data, dict) or set(data) - DEFAULT.keys():
        raise ValueError("Ajustes desconocidos del laboratorio")
    row = DEFAULT | data
    address = IPv4Address(row["host"])
    if not address.is_private or address.is_loopback or address.is_unspecified or address.is_link_local:
        raise ValueError("Indica la IPv4 privada del servidor de hoy")
    if (not isinstance(row["processes"], list) or len(row["processes"]) != 5
            or any(type(p) is not int or p not in runner.TEAM_PROCESSES for p in row["processes"])):
        raise ValueError("Elige cinco valores de procesos entre 1, 2, 4 y 8")
    if type(row["repeats"]) is not int or not 1 <= row["repeats"] <= 20:
        raise ValueError("Repeticiones entre 1 y 20")
    for field in ("workers_n", "lower", "upper", "increment"):
        value = row[field]
        if type(value) is not int or not 100 <= value <= LEVELS[-1] or value % 50:
            raise ValueError(f"{field}: indica un múltiplo de 50 entre 100 y 350.000")
    if row["lower"] >= row["upper"] or (row["upper"] - row["lower"] - 1) // row["increment"] > 100:
        raise ValueError("El refinamiento requiere límites ordenados y como máximo 100 niveles")
    if not isinstance(row["quotas"], dict):
        raise ValueError("Cuotas inválidas")
    for n, quotas in row["quotas"].items():
        if (not n.isdecimal() or not 100 <= int(n) <= LEVELS[-1] or not isinstance(quotas, list)
                or len(quotas) != 5 or any(type(q) is not int or q < p for q, p in zip(quotas, row["processes"]))
                or sum(quotas) != int(n)):
            raise ValueError(f"Cuotas de N={n}: cinco enteros que cubran los procesos y sumen N")
    return row


def proposed_quotas(n, v):
    # Reparte grupos como unidad de redondeo. El servidor asigna los IDs al registrar.
    units = n // v
    quotas = [units * w // 100 for w in WEIGHTS]
    remainder = sorted(range(5), key=lambda j: (-(units * WEIGHTS[j] % 100), j))
    for j in remainder[:units - sum(quotas)]:
        quotas[j] += 1
    return [q * v for q in quotas]


def catalog(config):
    suites = {
        "A": [(1000, 50, 1, 6), (10_000, 50, 5, 6)],
        "B": [(n, 50, 5, 6) for n in LEVELS],
        "C": [(n, v, 5, 6) for n in (100_000, 200_000) for v in (25, 50, 100)],
        "D": [(100_000, 50, i, 6) for i in (1, 3, 5, 10)],
        "E": [(config["workers_n"], 50, 5, workers) for workers in (4, 6, 8)],
        "F": [(n, 50, 5, 6) for n in range(config["lower"] + config["increment"], config["upper"], config["increment"])],
    }
    return [dict(id=f"{suite}{index}", suite=suite, n=n, v=v, i=i, workers=workers,
                 record=suite == "A" and index == 2,
                 quotas=config["quotas"].get(str(n), proposed_quotas(n, v)))
            for suite, entries in suites.items() for index, (n, v, i, workers) in enumerate(entries, 1)]


def launch(case_id, configuration=None, *, identity=None):
    config = settings(settings() if configuration is None else configuration)
    case = next((case for case in catalog(config) if case["id"] == case_id), None)
    if case is None:
        raise ValueError("Nivel experimental desconocido")
    quotas = case["quotas"]
    if any(q % case["v"] for q in quotas):
        raise ValueError(f"{case_id}: usa cuotas múltiplos de V={case['v']} para este perfil de laboratorio")
    build = project_identity() if identity is None else identity
    payload = dict(profile="replay" if case["record"] else "saturation",
                   **{key: case[key] for key in ("n", "v", "i", "workers")},
                   host=config["host"], scope="distribuido", machines=5,
                   teams=[dict(clients=q, processes=p) for q, p in zip(quotas, config["processes"])])
    row = runner.launch_config(payload)
    allocations = {f"PC{j}": (team["clients"], team["processes"]) for j, team in enumerate(row["teams"], 1)}
    plan = make_plan(row["n"], row["v"], row["i"], "laboratorio", allocations)
    actual = plan.document.copy()
    actual.pop("session")
    actual.update(workers=row["workers"], record=case["record"], host=config["host"], build=build)
    signature = sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest()
    row["lab"] = dict(case=case_id, suite=case["suite"], signature=signature, build=build, host=config["host"])
    return row


def results(config):
    cases = catalog(config)
    history = [run for run in runner.history() if isinstance(run.get("lab"), dict)]
    if config["host"]:
        build = project_identity()
        for case in cases:
            try:
                signature = launch(case["id"], config, identity=build)["lab"]["signature"]
            except ValueError as exc:
                case["error"] = str(exc)
                continue
            case["results"] = [run["session"] for run in history
                               if run["lab"].get("signature") == signature and run.get("outcome") == "cierre válido"
                               and (case["suite"] != "A" or run.get("strict") is True)
                               and (not case["record"] or (run.get("replay") is True
                                    and (run.get("instrumentation") or {}).get("partial") is False))]
    return dict(settings=config, cases=cases, results=history)


def export_csv(history):
    pc_fields = ("clients", "processes", "sockets", "positions_per_s", "cpu_capacity_percent",
                 "host_used_peak_bytes", "udp_drops", "monitor_error")
    pcs = [f"PC{j}" for j in range(1, 6)]
    fields = (*runner.SUMMARY_FIELDS, "case", "suite", "signature", "revision", "server_tx_bytes",
              "server_rx_bytes", "server_tx_datagrams", "server_rx_datagrams", "server_rx_queue_bytes",
              "metrics_confirmed", "instrumentation_json",
              *(f"{pc}_{field}" for pc in pcs for field in pc_fields))
    output = StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for row in history:
        lab = row["lab"]
        physical = row.get("physical_resources") or {}
        data = dict(row, **{key: lab.get(key) for key in ("case", "suite", "signature")},
                    revision=(lab.get("build") or {}).get("commit"),
                    instrumentation_json=json.dumps(row.get("instrumentation")))
        data.update((f"{pc}_{field}", physical.get(pc, {}).get(field)) for pc in pcs for field in pc_fields)
        writer.writerow(data)
    return output.getvalue().encode()
