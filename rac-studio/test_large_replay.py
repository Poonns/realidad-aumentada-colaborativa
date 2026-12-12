"""Historial sintético de escala para el lector y la escena. No utiliza UDP."""
from argparse import ArgumentParser
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter, perf_counter_ns, sleep
from uuid import uuid4

from runner import RUNS
from replay import binary_stream
from core.position_recording import PREFIX, RECORDING_FILE, RECORDING_META, STAMP, PositionRecording
from core.runtime import write_json


N, V, I = 250_000, 50, 5
STRIDE = PREFIX.size + (V + 7) // 8
ORIGIN = 10_000_000_000


def create_fixture(job):
    job.mkdir(parents=True)
    case = dict(session=job.name, n=N, v=V, i=I, workers=6, generators=2,
                scope="local", mode="reproducción", synthetic=True)
    write_json(job / "request.json", case)
    for process in range(2):
        folder = job / "reports" / f"g{process + 1}"
        folder.mkdir(parents=True)
        count = 0
        blocks = []
        buffer = bytearray()
        with (folder / RECORDING_FILE).open("wb") as output:
            for it in range(1, I + 1):
                for client in range(process + 1, N + 1, 2):
                    begin = ORIGIN + (it - 1) * 1_250_000_000 + (client - 1) * 1_000
                    expired = client == 2 and it == I
                    end = begin + (5_000_001_000 if expired else 12_000_000)
                    buffer.extend(PREFIX.pack(client, 1 + (client - 1) // V, it, 2 if expired else 1,
                        begin, begin + 1000, begin + 2_500_001_000 if expired else 0,
                        begin + 2_500_201_000 if expired else 0, end,
                        10.0 * it, 20.0 * it, 0.0, 0.0 if expired else 11.999))
                    buffer.extend((4 if expired else 0).to_bytes(STRIDE - PREFIX.size, "little"))
                    count += 1
                    if len(buffer) >= 1024 * STRIDE:
                        blocks.append(dict(row=count - 1024, rows=1024, first_ns=STAMP.unpack_from(buffer, 16)[0]))
                        output.write(buffer)
                        buffer.clear()
            if buffer:
                rows = len(buffer) // STRIDE
                blocks.append(dict(row=count - rows, rows=rows, first_ns=STAMP.unpack_from(buffer, 16)[0]))
                output.write(buffer)
        write_json(folder / RECORDING_META, dict(format="rac-positions-v2", session=job.name,
            generator=folder.name, producer_id=uuid4().hex, n=N, v=V, i=I, clock_domain=dict(
            boot="synthetic-fixture-clock", offset_ns=0), record_bytes=STRIDE, rows=count,
            dropped_rows=0, expected_rows=count, generated_rows=count, blocks=blocks))
    write_json(job / "studio-result.json", dict(case, classification="fixture sintética",
        recorded=N * I, recorder_drops=0, replay=True, strict=None))


def validate_fixture(job):
    length, chunks = binary_stream(job, "all")
    assert length == N * I * STRIDE
    count = seen_bytes = 0
    for block in chunks:
        assert len(block) % STRIDE == 0
        seen_bytes += len(block)
        for slot in range(0, len(block), STRIDE):
            cid, group, it, _, generated, *_ = PREFIX.unpack_from(block, slot)
            assert cid == count % N + 1 and it == count // N + 1
            assert group == (cid - 1) // V + 1
            assert generated == ORIGIN + (it - 1) * 1_250_000_000 + (cid - 1) * 1_000
            count += 1
    assert count == N * I and seen_bytes == length
    return length


def validate_writer(folder):
    """El escritor reutiliza el pool y supera el límite histórico sin simular carga."""
    recorder = PositionRecording("fixture", "writer", N, V, I, N)
    recorder.start(folder)
    count = N * I
    for index in range(count):
        if recorder.current is None:
            while recorder.free.empty() and not recorder.error:
                sleep(0.001)  # solo en el productor sintético de esta prueba
        it, offset = divmod(index, N)
        row = recorder.generate(offset + 1, offset // V + 1, it + 1, (10.0 * (it + 1), 20.0 * (it + 1), 0.0))
        recorder.finish(row, False, perf_counter_ns(), rtt=1.0)
    meta = recorder.write()
    assert meta["rows"] == count and meta["dropped_rows"] == 0
    assert (Path(folder) / RECORDING_FILE).stat().st_size == count * STRIDE
    return count * STRIDE


def run(job):
    begin = perf_counter()
    create_fixture(job)
    created = perf_counter()
    length = validate_fixture(job)
    print(f"Fixture {job.name}: {N * I} operaciones, {length} bytes; "
          f"escritura {created - begin:.3f} s, lectura y validación {perf_counter() - created:.3f} s")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--browser-fixture", action="store_true")
    options = parser.parse_args()
    with TemporaryDirectory() as directory:
        started = perf_counter()
        size = validate_writer(directory)
        print(f"Escritor por bloques validado: {N * I} operaciones, {size} bytes, 0 omisiones, "
              f"{perf_counter() - started:.3f} s")
        run(RUNS / uuid4().hex if options.browser_fixture else Path(directory) / uuid4().hex)

