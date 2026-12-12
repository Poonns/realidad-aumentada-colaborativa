"""Telemetría agregada de generadores y del servidor, sin IDs de clientes."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import math
import os
import sys
import time


COUNT_FIELDS = ('registered', 'started', 'data_clients', 'finished_clients', 'complete_clients',
                'client_errors', 'active_sockets', 'complete', 'expired', 'ack', 'metrics',
                'retries', 'timeouts', 'tx', 'rx', 'errors')
LIVE_PERIOD = 5
STALE_AFTER = 20


def peak_rss_kib():
    if sys.platform == 'win32':
        import ctypes
        from ctypes import wintypes

        class Memory(ctypes.Structure):
            _fields_ = [('cb', ctypes.c_uint32), ('faults', ctypes.c_uint32)] + [
                (field, ctypes.c_size_t) for field in
                ('peak', 'working', 'peak_paged', 'paged', 'peak_nonpaged',
                 'nonpaged', 'pagefile', 'peak_pagefile')]
        values = Memory()
        values.cb = ctypes.sizeof(values)
        try:
            process = ctypes.windll.kernel32.GetCurrentProcess
            process.argtypes = ()
            process.restype = wintypes.HANDLE
            memory_info = ctypes.windll.psapi.GetProcessMemoryInfo
            # Win32 usa HANDLE del ancho del puntero, DWORD y BOOL de 32 bits.
            memory_info.argtypes = (wintypes.HANDLE, ctypes.POINTER(Memory), ctypes.c_uint32)
            memory_info.restype = ctypes.c_int32
            if memory_info(process(), ctypes.byref(values), values.cb):
                return values.peak / 1024
        except (AttributeError, OSError, OverflowError, ctypes.ArgumentError):
            pass
        return None
    import resource
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss / 1024 if sys.platform == 'darwin' else rss


def rtt_stats(hist, total):
    n = sum(hist.values())
    result = dict(samples=n, mean_ms=total / n if n else None)
    for name, p, minimum in (('p95_ms', .95, 20), ('p99_ms', .99, 100), ('p999_ms', .999, 1000)):
        remaining = math.ceil(n * p)
        result[name] = None
        if n >= minimum:
            for value, count in sorted(hist.items(), key=lambda item: int(item[0])):
                remaining -= count
                if remaining <= 0:
                    result[name] = int(value) / 10
                    break
    return result


class GeneratorMonitor:
    """Escanea contadores cada cinco segundos, con RTT incremental por posición."""

    def __init__(self, path):
        self.path = path
        self.last = self.started = time.perf_counter()
        self.last_cpu = self.initial_cpu = time.process_time()
        self.last_complete = 0
        self.hist = Counter()
        self.total_rtt = 0.
        self.writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix='rac-monitor')
        self.pending = None

    def record_rtt(self, ms):
        self.hist[round(ms * 10)] += 1
        self.total_rtt += ms

    def publish(self, gen, final=False):
        from core.runtime import write_json

        stamp = time.perf_counter()
        elapsed = stamp - self.last
        if not final and elapsed < LIVE_PERIOD:
            return
        if self.pending is not None and not final:
            if not self.pending.done():
                return  # omite muestras si el disco se retrasa
            self.pending.result()
        counts = dict.fromkeys(COUNT_FIELDS, 0)
        first, last = None, None
        acked = registration_attempts = 0
        for client in gen.clients:
            counts['registered'] += client.registration_confirmed_at is not None
            acked += client.registered_at is not None
            registration_attempts += client.registration_attempts + client.registration_confirmation_attempts
            start = client.simulation_at
            end = client.iterations_finished_at
            if start is not None:
                first = start if first is None else min(first, start)
            if end is not None:
                last = end if last is None else max(last, end)
            counts['started'] += start is not None
            counts['data_clients'] += start is not None and end is None and not client.error
            counts['finished_clients'] += end is not None
            counts['complete_clients'] += client.completed_iterations == gen.i
            counts['client_errors'] += bool(client.error)
            counts['complete'] += client.completed_iterations
            counts['expired'] += len(client.expired_positions or ())
            counts['ack'] += client.stats.ack_unique
            counts['metrics'] += client.metrics_ack_received
            counts['retries'] += client.position_retransmissions
            counts['timeouts'] += client.position_timeouts
            counts['errors'] += client.stats.protocol_errors + client.stats.socket_errors
        counts['errors'] += sum(ep.stats.protocol_errors + ep.stats.socket_errors
                                for ep in gen.shared_sockets)
        control = gen.controller
        if control:
            counts['errors'] += control.stats.protocol_errors + control.stats.socket_errors
            counts['tx'] += control.stats.datagrams_sent
            counts['rx'] += control.stats.datagrams_received
        if gen.batch_sender:
            counts['tx'] += gen.batch_sender.stats.physical_tx
            counts['rx'] += gen.batch_sender.stats.physical_rx
        if not final:
            counts['active_sockets'] = sum(r.transport is not None and not r.transport.is_closing()
                                          for r in [*gen.shared_sockets, control] if r is not None)
        data_s = max(0., (last if counts['finished_clients'] == gen.local_n and last else stamp) - first) if first else None
        cpu = time.process_time()
        rate = (counts['complete'] - self.last_complete) / elapsed if elapsed > 0 else None
        reg_s = None
        if counts['registered'] == gen.local_n:
            reg_s = max(c.registration_confirmed_at for c in gen.clients) - gen.created_at
        # Los relojes de distintos PCs no se restan. Estos offsets solo se usan dentro del PC.
        row = dict(id=gen.generator_id, pid=os.getpid(), assigned=gen.local_n, **counts,
                   state=('finalizado' if gen.success else 'fallido') if final else (
                       'registro' if counts['registered'] < gen.local_n else
                       'espera de INICIO' if not counts['started'] else
                       'cierre' if counts['finished_clients'] == gen.local_n else 'DATA'),
                   udp_connected=bool(control and control.instance),
                   lag_ms=gen.loop_lag_max*1000, elapsed_s=stamp-gen.created_at, data_s=data_s,
                   start_mono=first, end_mono=last, registration_s=reg_s,
                   inflight=gen.position_meter.inflight if gen.position_meter and not final else 0,
                   cpu_percent=100*(cpu-self.last_cpu)/elapsed if elapsed > 0 else None,
                   cpu_average=100*(cpu-self.initial_cpu)/max(stamp-self.started, .001),
                   rss_peak_kib=peak_rss_kib(), rate=(counts['complete']/data_s if data_s else None) if final else rate,
                   histogram=dict(self.hist), rtt_sum=self.total_rtt, error=gen.error,
                   administrative=bool(gen.success and gen.certificate),
                   strict=bool(gen.success and gen.certificate and gen.certificate['simulation_complete']),
                   instance=control.instance if control else None, final=final,
                   registration=dict(expected=gen.local_n, confirmed=counts['registered'], acked=acked,
                                     pending=gen.local_n - counts['registered'], attempts=registration_attempts,
                                     global_timeout_seconds=gen.registration_timeout,
                                     global_timeout_disabled=gen.registration_timeout is None))
        if writer := getattr(gen, "position_recording", None):
            trace = gen.path_trace
            written = writer.rows
            row["recording"] = dict(positions=written, bytes=written * writer.stride, omitted=writer.omitted,
                                    error=writer.error,
                                    observations=(len(trace.messages) + len(trace.metrics)
                                                  + len(getattr(trace, "control_events", ()))) if trace else None,
                                    trace_omitted=(trace.logical_cap + trace.metrics_cap + trace.outside_window)
                                                  if trace else None)
        if final and gen.result:
            row['udp_buffer_drops_namespace'] = gen.result['udp_namespace_delta'].get('RcvbufErrors')
        if final:
            self.writer.shutdown()
            write_json(self.path, row)
        else:
            self.pending = self.writer.submit(write_json, self.path, row)
        self.last, self.last_cpu, self.last_complete = stamp, cpu, counts['complete']


def aggregate(rows, n, v, i, *, combine_local_clock=False):
    totals = {key: sum(row.get(key, 0) for row in rows) for key in COUNT_FIELDS}
    expected = n*i
    ack_expected = expected*(v-1)
    hist = Counter()
    total_rtt = sum(row.get('rtt_sum', 0) for row in rows)
    for row in rows:
        hist.update({str(k): c for k,c in row.get('histogram', {}).items()})
    states = [row.get('final', False) for row in rows]
    duration = None
    if combine_local_clock and rows and all(row.get('data_s') is not None for row in rows):
        first = min(row['start_mono'] for row in rows)
        starts_through_end = [row['start_mono'] + row['data_s'] for row in rows]
        duration = max(starts_through_end) - first
    rates = [row['rate'] for row in rows if row.get('rate') is not None]
    final = bool(states and all(states) and sum(row['assigned'] for row in rows) == n)
    ru = [row.get('rss_peak_kib') for row in rows if row.get('rss_peak_kib') is not None]
    cpu = [row.get('cpu_average' if row.get('final') else 'cpu_percent') for row in rows]
    regs = [row.get('registration_s') for row in rows]
    return dict(**totals, assigned=n, expected=expected, ack_expected=ack_expected,
                ack_pending=max(0, ack_expected-totals['ack']),
                percent=100*totals['complete']/expected, rtt=rtt_stats(hist, total_rtt),
                rate=(totals['complete']/duration if duration else None) if final and combine_local_clock
                    else sum(rates) if rates else None, data_s=duration,
                elapsed_s=max((row.get('elapsed_s', 0) for row in rows), default=0),
                registration_s=max(regs) if regs and all(r is not None for r in regs) else None,
                rtt_sum=total_rtt, histogram=dict(hist), inflight=sum(r.get('inflight', 0) for r in rows),
                cpu_percent=sum(x for x in cpu if x is not None) if any(x is not None for x in cpu) else None,
                rss_peak_kib=sum(ru) if ru else None, final=final,
                administrative=all(r.get('administrative') for r in rows) if final else None,
                strict=all(r.get('strict') for r in rows) if final else None,
                campaign=(all(r.get('administrative') for r in rows)
                          and totals['complete']*100 >= expected*99) if final else None)
