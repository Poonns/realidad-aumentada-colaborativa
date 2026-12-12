"""Envío de control y reparto DATA dentro de un único proceso."""
from collections import deque
from threading import Lock
import time


class ControlSender:
    """Escribe por un descriptor del socket que W0 lee tras el registro."""

    LIMIT = 256

    def __init__(self, loop, sock, on_error):
        self.loop = loop
        self.sock = sock
        self.on_error = on_error
        self.pending = deque()
        self.peak = 0

    def sendto(self, data, addr):
        if not self.pending:
            try:
                self.sock.sendto(data, addr)
                return
            except BlockingIOError:
                self.loop.add_writer(self.sock, self._write_ready)
        if len(self.pending) >= self.LIMIT:
            raise OSError('cola de envío de control agotada')
        self.pending.append((data, addr))
        self.peak = max(self.peak, len(self.pending))

    def _write_ready(self):
        for _ in range(min(len(self.pending), 32)):
            try:
                self.sock.sendto(*self.pending[0])
            except BlockingIOError:
                return
            except OSError as exc:
                self.on_error(exc)
                return
            self.pending.popleft()
        if not self.pending:
            self.loop.remove_writer(self.sock)

    def get_write_buffer_size(self):
        return sum(len(data) for data, _ in self.pending)

    def close(self):
        if self.sock.fileno() >= 0:
            self.loop.remove_writer(self.sock)
            self.sock.close()


class DataInbox:
    """Un buzón por ejecutor. El coste incluye trabajo tomado por su loop."""

    LIMIT = 128
    SLICE = 16

    def __init__(self, worker):
        self.worker = worker
        self.lock = Lock()
        self.queue = deque()
        self.pending_cost = 0
        self.active_cost = 0
        self.armed = False
        self.closed = False
        self.peak = self.external = self.local = self.executed = 0
        self.enqueued_cost = self.executed_cost = 0
        self.cpu_ns = self.dispatch_cpu_ns = self.wait_ns = self.wait_max_ns = 0

    def cost(self):
        with self.lock:
            return self.pending_cost + self.active_cost

    def put(self, messages, raw, addr, cost, received, external):
        with self.lock:
            if self.closed or len(self.queue) >= self.LIMIT:
                return False
            self.queue.append((messages, raw, addr, cost, received))
            self.pending_cost += cost
            self.enqueued_cost += cost
            self.peak = max(self.peak, len(self.queue))
            self.external += external
            self.local += not external
            wake = not self.armed
            self.armed = True
        if wake:
            if external:
                self.worker.loop.call_soon_threadsafe(self.drain)
            else:
                self.worker.loop.call_soon(self.drain)
        return True

    def drain(self):
        start = time.thread_time_ns()
        with self.lock:
            count = min(len(self.queue), self.SLICE)
            work = [self.queue.popleft() for _ in range(count)]
            self.active_cost = sum(item[3] for item in work)
            self.pending_cost -= self.active_cost
        for messages, raw, addr, cost, received in work:
            delay = int((time.perf_counter()-received)*1e9)
            self.wait_ns += delay
            self.wait_max_ns = max(self.wait_max_ns, delay)
            start_dispatch = time.thread_time_ns()
            self.worker.process_messages(messages, raw, addr, received=received)
            self.dispatch_cpu_ns += time.thread_time_ns() - start_dispatch
            self.executed += 1
            self.executed_cost += cost
        with self.lock:
            self.active_cost = 0
            again = bool(self.queue)
            self.armed = again
        if again:
            self.worker.loop.call_soon(self.drain)
        self.cpu_ns += time.thread_time_ns()-start

    def close(self):
        with self.lock:
            self.closed = True

    def report(self):
        with self.lock:
            return dict(limit=self.LIMIT, peak=self.peak, external=self.external, local=self.local,
                        executed=self.executed, enqueued_cost=self.enqueued_cost,
                        executed_cost=self.executed_cost, pending=len(self.queue),
                        cpu_ns_including_dispatch=self.cpu_ns, dispatch_cpu_ns=self.dispatch_cpu_ns,
                        wait_ns=self.wait_ns, wait_max_ns=self.wait_max_ns)
