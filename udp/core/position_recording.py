"""Registro binario optativo de operaciones. Los bloques se vuelcan fuera del event loop."""
from pathlib import Path
from queue import Empty, SimpleQueue
from threading import Thread
from uuid import uuid4
import os
import struct
import sys
import time

from core.runtime import write_json

BLOCK_ROWS = 1024
BLOCK_COUNT = 8
MAX_GAPS = 128
STAMP = struct.Struct("<Q")
# ID, grupo, iteración, estado, cinco instantes monotónicos, xyz y RTT.
PREFIX = struct.Struct("<IIIB3xQQQQQdddd")
CLOCK_FIELDS = {"sent_ns": 24, "timeout_ns": 32, "retry_ns": 40, "end_ns": 48}
RECORDING_FILE = "positions.racbin"
RECORDING_META = "positions.json"
STATES = ("pendiente", "completa", "expirada")


def clock_domain():
    try:
        offsets = Path("/proc/self/timens_offsets").read_text().splitlines()
        _, seconds, ns = next(line.split() for line in offsets if line.split()[0] == "monotonic")
        return {
            "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "namespace": os.readlink("/proc/self/ns/time"),
            "offset_ns": int(seconds) * 10**9 + int(ns),
        }
    except (OSError, StopIteration, ValueError):
        return None


def host_clock_ns():
    if sys.platform == "darwin":
        return time.clock_gettime_ns(time.CLOCK_MONOTONIC)
    if sys.platform == "win32":
        return time.monotonic_ns()
    return time.perf_counter_ns()


def clock_reference():
    lo = time.perf_counter_ns()
    shared = host_clock_ns()
    wall = time.time_ns()
    hi = time.perf_counter_ns()
    return dict(monotonic_ns=(lo + hi) // 2, host_monotonic_ns=shared, epoch_ns=wall, bracket_ns=hi - lo)


class Block:
    def __init__(self, size):
        self.data = bytearray(size)


class PositionRecording:
    """Cada bloque pertenece al productor o al escritor, nunca a ambos."""

    def __init__(self, session, generator, n, v, iterations, local_n, *,
                 block_rows=BLOCK_ROWS, block_count=BLOCK_COUNT):
        self.mask_size = (v + 7) // 8
        self.stride = PREFIX.size + self.mask_size
        self.block_rows = block_rows
        self.capacity = block_rows * block_count
        if block_rows < 1 or block_count < 1:
            raise ValueError("El grabador necesita un pool no vacío")
        self.metadata = dict(format="rac-positions-v2", session=session, generator=generator,
                             producer_id=uuid4().hex, n=n, v=v, i=iterations, clock_domain=clock_domain(),
                             clock_start=clock_reference(), expected_rows=local_n * iterations,
                             record_bytes=self.stride)
        self.selection = None
        self.free = SimpleQueue()
        self.ready = SimpleQueue()
        for _ in range(block_count):
            self.free.put(Block(block_rows * self.stride))
        self.by_id = {}
        self.current = None
        self.sequence = 0
        self.generated = self.omitted = self.rows = self.peak_blocks = 0
        self.index = []
        self.error = None
        self.gaps = []
        self.last_was_gap = False

    def start(self, folder):
        self.folder = Path(folder)
        self.writer = Thread(target=self._drain, name="rac-position-writer")
        self.writer.start()

    def _gap(self, now):
        self.omitted += 1
        if self.gaps and (self.last_was_gap or len(self.gaps) == MAX_GAPS):
            gap = self.gaps[-1]
            if not self.last_was_gap:
                gap["merged"] = True
            gap["last_ns"] = now
            gap["rows"] += 1
        else:
            self.gaps.append(dict(first_ns=now, last_ns=now, rows=1))
        self.last_was_gap = True

    def generate(self, client, group, iteration, coords):
        if self.selection is not None and (client, iteration) not in self.selection:
            return None
        now = time.perf_counter_ns()
        self.generated += 1
        block = self.current
        if block is None:
            try:
                block = self.free.get_nowait()
            except Empty:
                self._gap(now)
                return None
            block.id = self.sequence
            self.sequence += 1
            block.used = block.pending = 0
            block.first_ns = now
            block.end_ns = now
            self.by_id[block.id] = self.current = block
            self.peak_blocks = max(self.peak_blocks, len(self.by_id))
        self.last_was_gap = False
        slot = block.used
        offset = slot * self.stride
        PREFIX.pack_into(block.data, offset, client, group, iteration, 0, now, 0, 0, 0, 0, *coords, 0)
        block.last_ns = now
        block.end_ns = max(block.end_ns, now)
        block.used += 1
        block.pending += 1
        if block.used == self.block_rows:
            self.current = None
        return block.id * self.block_rows + slot

    def _location(self, handle):
        index, slot = divmod(handle, self.block_rows)
        return self.by_id[index], slot * self.stride

    def mark(self, handle, field, instant_ns):
        if handle is not None:
            block, offset = self._location(handle)
            STAMP.pack_into(block.data, offset + CLOCK_FIELDS[field], instant_ns)
            block.end_ns = max(block.end_ns, instant_ns)

    def finish(self, handle, expired, instant_ns, *, rtt=0, mask=0):
        if handle is None:
            return
        block, offset = self._location(handle)
        block.data[offset + 12] = 2 if expired else 1
        self.mark(handle, "end_ns", instant_ns)
        struct.pack_into("<d", block.data, offset + PREFIX.size - 8, rtt)
        if expired:
            start = offset + PREFIX.size
            block.data[start:start + self.mask_size] = mask.to_bytes(self.mask_size, "little")
        self.abandon(handle)

    def abandon(self, handle):
        if handle is not None:
            block, _ = self._location(handle)
            block.pending -= 1
            if block is not self.current and not block.pending:
                self._publish(block)

    def _publish(self, block):
        del self.by_id[block.id]
        self.ready.put(block)

    def _drain(self):
        temporary = self.folder / (RECORDING_FILE + ".tmp")
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            with temporary.open("wb", buffering=0) as stream:
                while (block := self.ready.get()) is not None:
                    data = memoryview(block.data)[:block.used * self.stride]
                    while data:
                        written = stream.write(data)
                        if not written:
                            raise OSError("Escritura incompleta de posiciones")
                        data = data[written:]
                    self.index.append(dict(row=self.rows, rows=block.used, first_ns=block.first_ns,
                                           last_ns=block.last_ns, end_ns=block.end_ns))
                    self.rows += block.used
                    self.free.put(block)
            os.replace(temporary, self.folder / RECORDING_FILE)
        except OSError as exc:
            self.error = str(exc)
            # Conserva solo el prefijo de bloques cuya escritura se verificó.
            try:
                with temporary.open("r+b") as stream:
                    stream.truncate(self.rows * self.stride)
                os.replace(temporary, self.folder / RECORDING_FILE)
            except OSError:
                self.rows = 0
                self.index.clear()

    def write(self):
        self.current = None
        for block in list(self.by_id.values()):
            self._publish(block)  # las operaciones interrumpidas conservan el estado pendiente
        self.ready.put(None)
        self.writer.join()
        report = dict(self.metadata, rows=self.rows, generated_rows=self.generated,
                      dropped_rows=self.generated - self.rows, omitted_pool=self.omitted,
                      unwritten_rows=self.generated - self.omitted - self.rows, error=self.error,
                      capacity_rows=self.capacity, peak_producer_blocks=self.peak_blocks, gaps=self.gaps,
                      blocks=sorted(self.index, key=lambda block: block["first_ns"]), clock_end=clock_reference())
        write_json(self.folder / RECORDING_META, report)
        return report


def layout(metadata):
    stride = PREFIX.size + (metadata["v"] + 7) // 8
    if metadata["format"] not in ("rac-positions-v1", "rac-positions-v2") or metadata["record_bytes"] != stride:
        raise ValueError("Formato de grabación incompatible")
    return stride


def binary_rows(folder, metadata, *, start=0, limit=None):
    stride = layout(metadata)
    remaining = max(0, metadata["rows"] - start)
    take = remaining if limit is None else min(remaining, limit)
    blocks = metadata.get("blocks", [{"row": 0, "rows": metadata["rows"]}])
    if not take:
        return
    with (Path(folder) / RECORDING_FILE).open("rb") as stream:
        for block in blocks:
            if start >= block["rows"]:
                start -= block["rows"]
                continue
            stream.seek((block["row"] + start) * stride)
            count = min(take, block["rows"] - start)
            for _ in range(count):
                row = stream.read(stride)
                if len(row) != stride:
                    raise ValueError("Grabación truncada")
                yield row
            take -= count
            if not take:
                return
            start = 0
    raise ValueError("Índice de bloques incompleto")


def read_rows(folder, metadata, *, start=0, limit=None):
    for row in binary_rows(folder, metadata, start=start, limit=limit):
        cid, group, iteration, status, generated, sent, timeout, retry, end, x, y, z, rtt = PREFIX.unpack_from(row)
        yield dict(client=cid, group=group, iteration=iteration, state=STATES[status],
                   generated_ns=generated, sent_ns=sent or None, timeout_ns=timeout or None,
                   retry_ns=retry or None, end_ns=end or None, coords=[x, y, z],
                   rtt_ms=rtt if status == 1 else None,
                   missing_ack_mask=hex(int.from_bytes(row[PREFIX.size:], "little")) if status == 2 else None)
