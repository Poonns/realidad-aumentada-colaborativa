import unittest

from lan_diagnostics import application_datagram_balance, generator_diagnostics, server_diagnostics


class LanDiagnosticsTest(unittest.TestCase):
    def test_legacy_activation_excludes_wait_even_without_listening_stamp(self):
        report = dict(phase_clock=dict(created=10, first_registration=217, registered=217.1,
            published=217.101, first_start=217.11, last_metrics=219.5),
            routing_publication=dict(activation_seconds=207.105))
        timing = server_diagnostics(report)['timing']
        self.assertEqual(timing['server_to_first_registration_seconds'], 207)
        self.assertAlmostEqual(timing['worker_activation_seconds'], .004)
        self.assertIsNone(timing['server_to_listening_seconds'])
        report['phase_clock'].update(listening=10.01, all_workers_ready=217.106)
        timing = server_diagnostics(report)['timing']
        self.assertAlmostEqual(timing['listening_to_first_registration_seconds'], 206.99)
        self.assertAlmostEqual(timing['worker_activation_seconds'], .005)

    def test_diagnostics_use_active_window_and_keep_application_counts_separate(self):
        generator = dict(simulation_clock=dict(start=1000, end=1001), observations=[
            dict(at=999, cpu_seconds=0, lag_seconds=.5),
            dict(at=1000, cpu_seconds=.1, lag_seconds=.001),
            dict(at=1001, cpu_seconds=.4, lag_seconds=.002)],
            limiter_observations=dict(retry=dict(grants=2, queued_seconds=.20, actual_sleep_seconds=.02)),
            counters=dict(tx_by_type={'POSICION': 20, 'ACK': 30}, rx_by_type={'POSICION': 42}))
        diagnostics = generator_diagnostics(generator)
        self.assertAlmostEqual(diagnostics['cpu_simulation_percent'], 30)
        self.assertEqual(diagnostics['loop_lag_simulation_sampled_max_seconds'], .002)
        self.assertAlmostEqual(diagnostics['retry_wait_per_grant_seconds'], .11)
        server = dict(counters=dict(tx_by_type={'POSICION': 45}, rx_by_type={'POSICION': 20, 'ACK': 31}))
        counts = {(row['direction'], row['message']): row['difference']
                  for row in application_datagram_balance(server, [generator])}
        self.assertEqual(counts['G→S', 'ACK'], -1)
        self.assertEqual(counts['S→G', 'POSICION'], 3)
        self.assertIsNone(server_diagnostics({})['timing']['worker_activation_seconds'])
        self.assertIsNone(application_datagram_balance({}, [generator])[0]['difference'])
