"""Auxiliares optativos para preparar copias POSICION de W0."""

from collections import deque
from dataclasses import dataclass
import socket
import threading
import time

from core.protocol import forward_data


@dataclass(frozen=True)
class PositionJob:
    msg: dict
    raw: bytes
    targets: tuple
    sender: int
    routes: object
    queued_at: float


def prepare_position(job):
    """Lee rutas inmutables. No lee estado vivo de W0 ni envía datagramas."""
    copies = []
    for target in job.targets:
        if target != job.sender:
            route = job.routes.clients[target]
            copies.append((route.addr, forward_data(job.msg, job.raw, target, route.token)))
    return copies


class PositionHelper:
    """Un hilo y un buzón local; W0 es el único productor y emisor UDP."""

    CAPACITY = 32  # incluye trabajo en curso y resultados pendientes
    RESULT_SLICE = 4

    def __init__(self, index, loop, emit, on_error):
        self.loop, self.emit, self.on_error = loop, emit, on_error
        self.signal_rx, self.signal_tx = socket.socketpair()
        self.signal_rx.setblocking(False)
        self.signal_tx.setblocking(False)
        self.condition = threading.Condition()
        self.requests, self.results = deque(), deque()
        self.stopped = self.armed = False
        self.pending = self.peak = self.result_peak = self.completed = 0
        self.enqueued = self.sent = self.fallback = 0
        self.copy_count = 0
        self.max_queue_ms = self.max_ready_ms = 0.
        self.wait_queue_ns = self.wait_ready_ns = 0
        self.cpu_ns = self.prepare_cpu_ns = self.owner_queue_cpu_ns = self.owner_send_cpu_ns = 0
        self.kernel_tid = None
        self.thread = threading.Thread(target=self._work, name=f'rac-w0-fanout-{index}')
        self.loop.add_reader(self.signal_rx, self._readable)
        self.thread.start()

    def submit(self, msg, raw, targets, sender, routes):
        started = time.thread_time_ns()
        try:
            with self.condition:
                if self.stopped or self.pending >= self.CAPACITY:
                    self.fallback += 1
                    return False
                self.requests.append(PositionJob(msg, raw, tuple(targets), sender, routes, time.perf_counter()))
                self.pending += 1
                self.enqueued += 1
                self.peak = max(self.peak, self.pending)
                self.condition.notify()
                return True
        finally:
            self.owner_queue_cpu_ns += time.thread_time_ns() - started

    def _work(self):
        self.kernel_tid = threading.get_native_id()
        started = time.thread_time_ns()
        try:
            while True:
                with self.condition:
                    self.condition.wait_for(lambda: self.requests or self.stopped)
                    if self.stopped:
                        break
                    job = self.requests.popleft()
                waited = time.perf_counter() - job.queued_at
                self.wait_queue_ns += round(waited * 1e9)
                self.max_queue_ms = max(self.max_queue_ms, waited * 1000)
                prepare_at = time.thread_time_ns()
                try:
                    result = prepare_position(job)
                    error = None
                except Exception as exc:
                    result = ()
                    error = f'{type(exc).__name__}: {exc}'
                self.prepare_cpu_ns += time.thread_time_ns() - prepare_at
                self.completed += 1
                self.copy_count += len(result)
                with self.condition:
                    if self.stopped:
                        break
                    self.results.append((result, 'pendientes' not in job.msg['datos'],
                                         error, time.perf_counter()))
                    self.result_peak = max(self.result_peak, len(self.results))
                    wake = not self.armed
                    self.armed = True
                if wake:
                    # Una señal como máximo hasta que W0 vacíe el buzón.
                    self.signal_tx.send(b'\x01')
        finally:
            self.cpu_ns = time.thread_time_ns() - started

    def _readable(self):
        self.signal_rx.recv(1)
        self._drain()

    def _drain(self):
        started = time.thread_time_ns()
        with self.condition:
            if self.stopped:
                return
            ready = [self.results.popleft() for _ in range(min(len(self.results), self.RESULT_SLICE))]
            more = bool(self.results)
            self.armed = more
        self.owner_queue_cpu_ns += time.thread_time_ns() - started
        for copies, batchable, error, ready_at in ready:
            delay = time.perf_counter() - ready_at
            self.wait_ready_ns += round(delay * 1e9)
            self.max_ready_ms = max(self.max_ready_ms, delay * 1000)
            self.pending -= 1
            if error is not None:
                self.on_error(error)
                return
            cpu = time.thread_time_ns()
            for addr, data in copies:
                self.emit(addr, data, batchable)
            self.owner_send_cpu_ns += time.thread_time_ns() - cpu
            self.sent += 1
        if more:
            self.loop.call_soon(self._drain)

    def close(self):
        self.loop.remove_reader(self.signal_rx)
        with self.condition:
            self.stopped = True
            self.condition.notify()
        self.thread.join()
        self.signal_rx.close()
        self.signal_tx.close()

    def report(self):
        return dict(tid=self.kernel_tid, capacity=self.CAPACITY, peak=self.peak, result_peak=self.result_peak,
                    enqueued=self.enqueued, completed=self.completed, sent=self.sent, unsent=self.pending,
                    prepared_copies=self.copy_count, full=self.fallback,
                    cpu_ns=self.cpu_ns, prepare_cpu_ns=self.prepare_cpu_ns,
                    owner_queue_cpu_ns=self.owner_queue_cpu_ns, owner_send_cpu_ns=self.owner_send_cpu_ns,
                    wait_queue_ns=self.wait_queue_ns, wait_ready_ns=self.wait_ready_ns,
                    max_queue_ms=self.max_queue_ms, max_ready_ms=self.max_ready_ms)
