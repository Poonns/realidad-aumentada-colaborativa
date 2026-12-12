"""Presupuesto preventivo y comparación con la envolvente de memoria medida."""
from core.client import _POSITION_SLOT_BYTES
from core.position_recording import BLOCK_COUNT, BLOCK_ROWS, PREFIX

MIB = 1024**2
GIB = 1024**3


class MemoryPreflightError(RuntimeError):
    def __init__(self, diagnostics):
        super().__init__("RAM insuficiente para la estimación conservadora y la reserva de 1 GiB")
        self.diagnostics = diagnostics


def memory_plan(row, available, ports, *, total=None, nofile=65536):
    n, v, i, generators = (row[key] for key in ("n", "v", "i", "generators"))
    compact_payload = v * i * _POSITION_SLOT_BYTES
    row_size = PREFIX.size + (v + 7) // 8
    recording = BLOCK_COUNT * BLOCK_ROWS * row_size if row["mode"] == "reproducción" else 0
    trace = row["trace_limit"] * 400 if row["detail"] else 0
    guard = n * (100 * 1024 + compact_payload) + 384 * MIB + generators * (recording + trace) + row["workers"] * trace

    # Planning only. The role estimates envelope the N20k/N50k/N100k V50
    # Linux measurements and include socket allocations in the empirical term.
    # The independent 1 GiB reserve and the existing gate still apply.
    server_estimate = 128 * MIB + 4 * 1024 * n + row["workers"] * trace
    groups = []
    for index in range(generators):
        clients = n // generators + (index < n % generators)
        sockets = (clients + 4) // 5 + 1
        groups.append(dict(id=f"g{index+1}", clients=clients, sockets=sockets,
                           socket_buffer_request_bytes=sockets * 2 * 64 * 1024,
                           estimated_bytes=64 * MIB + clients * (32 * 1024 + compact_payload) + recording + trace,
                           container_limit_bytes=4 * GIB))
    largest = max(g["sockets"] for g in groups)
    return dict(
        available_bytes=available, total_bytes=total, reserve_bytes=GIB, estimated_bytes=guard,
        required_bytes=guard + GIB, margin_bytes=available - guard - GIB if available is not None else None,
        base_bytes=384 * MIB, generic_per_client_bytes=100 * 1024, history_per_client_bytes=compact_payload,
        recording_per_process_bytes=recording, trace_per_producer_bytes=trace,
        estimate=dict(server_bytes=server_estimate, server_limit_bytes=2 * GIB, generators=groups,
                      total_bytes=server_estimate + sum(g["estimated_bytes"] for g in groups),
                      server_socket_buffer_request_bytes=row["workers"] * 2 * 256 * 1024,
                      socket_resident_bytes=None, supported_reference="Linux Docker, V=50, I=5, hasta 100.000 medidos"),
        sockets_per_generator=largest, ephemeral_ports=ports, socket_margin=128,
        port_budget_ok=largest + 128 <= ports, nofile_per_container=nofile, fd_budget_ok=largest + 128 <= nofile,
        port_reservation_verified=False,
    )
