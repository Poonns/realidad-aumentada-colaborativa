"""Diagnóstico posterior a la ejecución con los relojes locales de cada informe."""
from __future__ import annotations

import math

from benchmark import cpu_generator, cpu_window
from core.protocol import MSG_ACK, MSG_METRICS, MSG_METRICS_ACK, MSG_POSITION


def interval(start, end):
    if not all(type(value) in (int, float) and math.isfinite(value) for value in (start, end)):
        return None
    return end - start if end >= start else None


def server_diagnostics(report):
    clock = report.get('phase_clock') or {}
    created, listening = clock.get('created'), clock.get('listening')
    registered, published = clock.get('registered'), clock.get('published')
    activation = (report.get('routing_publication') or {}).get('activation_seconds')
    all_ready = clock.get('all_workers_ready')
    if all_ready is None and interval(0, activation) is not None and interval(0, created) is not None:
        # Informes previos: la activación se midió desde el arranque del proceso.
        all_ready = created + activation
    first_start, last_metrics = clock.get('first_start'), clock.get('last_metrics')
    simulation = report.get('simulation_clock') or {}
    active_start = simulation.get('start', first_start)
    active_end = simulation.get('end', last_metrics)
    telemetry = report.get('telemetry') or {}
    samples = telemetry.get('samples') or []
    first_worker_observation = min((w['at'] for s in samples for w in s.get('workers', ())
                                    if w.get('worker') == 0 and 'at' in w), default=None)
    timings = dict(
        server_to_listening_seconds=interval(created, listening),
        server_to_first_worker_observation_seconds=interval(created, first_worker_observation),
        listening_to_first_registration_seconds=interval(listening, clock.get('first_registration')),
        server_to_first_registration_seconds=interval(created, clock.get('first_registration')),
        registration_seconds=interval(clock.get('first_registration'), registered),
        route_publication_seconds=interval(registered, published),
        worker_activation_seconds=interval(published, all_ready),
        all_ready_to_first_start_seconds=interval(all_ready, first_start),
        start_spread_seconds=interval(first_start, clock.get('last_start')),
        simulation_seconds=interval(active_start, active_end),
        last_metrics_to_group_close_seconds=interval(last_metrics, clock.get('data_done')),
        group_close_to_generator_fin_seconds=interval(clock.get('data_done'), clock.get('generators_done')),
        generator_fin_to_server_exit_seconds=interval(clock.get('generators_done'), clock.get('finished')),
        configured_terminal_linger_seconds=report.get('terminal_linger_seconds'))

    active = interval(active_start, active_end)
    lag_by_worker = {}
    if active is not None:
        for sample in samples:
            for observation in sample.get('workers', ()):
                if ('at' in observation and 'lag_seconds' in observation and 'worker' in observation
                        and active_start <= observation['at'] <= active_end):
                    worker = observation['worker']
                    lag_by_worker[worker] = max(lag_by_worker.get(worker, 0), observation['lag_seconds'])
    cpu_samples = [s for s in samples if 'thread_cpu_percent' in s]
    workers = []
    for worker in report.get('workers') or []:
        tid = str(worker.get('native_thread_id'))
        # cpu_window espera el reloj del servidor y los intervalos de muestreo de Linux.
        cpu = (cpu_window(cpu_samples, active_start, active_end, {tid})
               if any(tid in s['thread_cpu_percent'] for s in cpu_samples) else None)
        workers.append(dict(worker=worker['worker'], data_rx=worker.get('data_received'),
            data_rx_percent=worker.get('data_rx_percent'), data_forwarded=worker.get('data_forwarded'),
            cpu_simulation_percent=cpu, loop_lag_simulation_sampled_max_seconds=lag_by_worker.get(worker['worker']),
            loop_lag_run=worker.get('event_loop_lag'), socket_run_max=worker.get('socket_observed'),
            transport_queue_run_peak_bytes=worker.get('transport_queue_max_bytes'),
            control_inbox_peak=worker.get('control_inbox_maximum'),
            startup_deferred_peak=worker.get('startup_deferred_maximum'),
            startup_deferred_drops=worker.get('startup_deferred_drops'),
            start_grant_application=worker.get('grant_application')))
    return dict(timing=timings, workers=workers,
        start_authorization_publication=report.get('start_authorization_publication'),
        control_notice_max_delay_seconds=report.get('control_notice_max_delay_seconds'),
        udp_namespace_run_delta=telemetry.get('udp_namespace_delta'),
        cgroup_cpu_run_delta=telemetry.get('cgroup_cpu_delta'))


def generator_diagnostics(report):
    clock = report.get('phase_clock') or {}
    simulation = report.get('simulation_clock') or {}
    start, end = simulation.get('start'), simulation.get('end')
    observations = report.get('observations') or []
    active_lag = (max((row['lag_seconds'] for row in observations
                       if start <= row['at'] <= end and 'lag_seconds' in row), default=None)
                  if interval(start, end) is not None else None)
    limits = report.get('limiter_observations') or {}
    retry = limits.get('retry') or {}
    grants = retry.get('grants')
    wait_keys = ('queued_seconds', 'actual_sleep_seconds')
    retry_wait = (sum(retry[key] for key in wait_keys) / grants
                  if grants and all(key in retry for key in wait_keys) else None)
    counters = report.get('counters') or {}
    sent = counters.get('tx_by_type') or {}
    return dict(timing=dict(
        generator_to_registered_seconds=interval(clock.get('created'), clock.get('registered')),
        start_spread_seconds=interval(clock.get('first_start'), clock.get('last_start')),
        simulation_seconds=interval(start, end),
        local_done_to_certificate_seconds=interval(clock.get('local_done'), clock.get('certificate')),
        certificate_to_endpoints_closed_seconds=interval(clock.get('certificate'), clock.get('endpoints_closed')),
        endpoints_closed_to_exit_seconds=interval(clock.get('endpoints_closed'), clock.get('finished'))),
        cpu_simulation_percent=cpu_generator([row for row in observations if 'cpu_seconds' in row], start, end),
        loop_lag_simulation_sampled_max_seconds=active_lag, loop_lag_run=report.get('event_loop_lag'),
        pacing=limits or None, retry_wait_per_grant_seconds=retry_wait,
        position_sent=sent.get('POSICION'), metrics_sent=sent.get('METRICAS'),
        register_sent=sent.get('REGISTRO'), late_acks=counters.get('late_acks'),
        control_counters=report.get('control_counters'))


def application_datagram_balance(server, generators):
    """Compara contadores de aplicación de una sesión ya verificada."""
    def counts(endpoint_reports, counter, kind):
        rows = [(report.get('counters') or {}).get(counter) for report in endpoint_reports]
        if not rows or any(row is None for row in rows):
            return None
        return sum(row.get(kind, 0) for row in rows)

    rows = []
    server_reports = (server,)
    for name, senders, receivers, kinds in (
            ('G→S', generators, server_reports, (MSG_POSITION, MSG_ACK, MSG_METRICS)),
            ('S→G', server_reports, generators, (MSG_POSITION, MSG_ACK, MSG_METRICS_ACK))):
        for kind in kinds:
            sent = counts(senders, 'tx_by_type', kind)
            received = counts(receivers, 'rx_by_type', kind)
            rows.append(dict(direction=name, message=kind, sent=sent, received=received,
                difference=sent-received if sent is not None and received is not None else None))
    return rows
