"""El experimento cambia la continuidad de la serie, nunca la certificación RAC."""
import csv
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import runner
from studio import main, run_batch


class SaturationTests(unittest.TestCase):
    def test_profile_and_distributed_workers(self):
        row = runner.launch_config(dict(profile="saturation", n=250050, v=50, i=5, generators=4))
        self.assertEqual((row["experiment"], row["mode"], row["detail"], row["generators"]),
                         ("saturation", "benchmark", False, 4))
        for workers in (1, 2, 4, 6, 8, 16):
            row = runner.launch_config(dict(profile="replay", scope="distribuido",
                                            n=300, machines=3, host="192.168.1.20", workers=workers))
            plan = runner.distributed_plan(row)
            self.assertEqual(plan["server"][plan["server"].index("--workers") + 1], str(workers))
            self.assertEqual(sum(sum(p["windows"]) for p in plan["participants"]), 64)

    def test_never_started_is_separate_from_expired_and_unresolved(self):
        g = [dict(position_observation=dict(started=70, complete=20, expired=30, cancelled=10, inflight=10))]
        counts = runner.iteration_counts(g, 100, 1, False, None, None)
        self.assertEqual(counts["iterations_not_started"], 30)
        self.assertEqual(counts["iterations_unresolved"], 20)
        self.assertEqual(counts["expired"], 30)
        self.assertAlmostEqual(counts["expiry_percent_started"], 100 * 30 / 70)
        self.assertIsNone(runner.iteration_counts(g, 100, 2, False, None, None)["iterations_started"])
        self.assertIsNone(runner.iteration_counts(
            [dict(position_observation=dict(started=0, expired=0, complete=0))],
            100, 1, False, None, None)["expiry_percent_started"])

    def test_collect_keeps_certificates_and_csv_on_degraded_close(self):
        with TemporaryDirectory() as directory, patch.object(runner, "RUNS", Path(directory)):
            root = Path(directory)
            (root / "study.csv").write_text("session,n,historic\nold,25,preserved\n")
            job = root / "job"
            job.mkdir()
            row = runner.config(dict(n=100, experiment="saturation"))
            server = dict(completed_iterations=91, expired_iterations=9, ack_unique=4800)
            g = dict(position_observation=dict(started=100, complete=91, expired=9))
            result = runner.collect(job, row, dict(server=server, generators={"g1": g},
                                                  administrative_complete=True, valid=False))
            self.assertIsNone(result["classification"])
            self.assertIsNone(result["reason"])
            self.assertEqual(result["outcome"], "cierre válido")
            self.assertEqual(result["expiry_percent_started"], 9)
            self.assertEqual(result["acks_pending"], 100)
            self.assertFalse(result["strict"])
            with (root / "study.csv").open() as stream:
                old, current = list(csv.DictReader(stream))
            self.assertEqual(old["historic"], "preserved")
            self.assertEqual(current["iterations_started"], "100")
            self.assertEqual(current["expiry_percent_started"], "9.0")

    def test_saturation_continues_through_degradation_then_stops_on_safety(self):
        rows = [dict(n=n, i=5, v=50, generators=2) for n in (100, 200, 300, 400)]
        completed = {"classification": "superada", "outcome": "cierre válido",
                     "n": 100, "rtt_p99_ms": 3000}
        degraded = {"classification": None, "outcome": "cierre válido",
                    "integrity": 91, "strict": False, "rtt_p99_ms": 3100,
                    "iterations_started": 100, "complete": 91, "expired": 9, "iterations_unresolved": 0,
                    "administrative_close": True}
        # Nothing requests a fourth run after the controlled stop.
        stopped = {"classification": "inconclusa", "outcome": "parada preventiva"}
        with TemporaryDirectory() as directory:
            plan = Path(directory) / "plan.json"
            plan.write_text(json.dumps(rows))
            with patch("studio.print"), patch.object(runner, "new_job", side_effect=lambda row: row["n"]), \
                    patch.object(runner, "run_job", side_effect=[completed, degraded, stopped]) as launch:
                self.assertEqual(run_batch(plan, saturation=True), 1)
                self.assertEqual([call.args[0] for call in launch.call_args_list], [100, 200, 300])
            with patch("studio.print"), patch.object(runner, "new_job", return_value=100), \
                    patch.object(runner, "run_job", return_value=completed) as launch:
                self.assertEqual(run_batch(plan), 1)
                launch.assert_called_once_with(100)
            rows[1]["generators"] = 4
            plan.write_text(json.dumps(rows))
            with self.assertRaisesRegex(ValueError, "mismos"):
                run_batch(plan, saturation=True)

    def test_cancellation_is_not_a_degraded_closed_result(self):
        row = runner.config(dict(n=100, experiment="saturation"))
        with TemporaryDirectory() as directory, patch.object(runner, "RUNS", Path(directory)):
            result = runner.collect(Path(directory), row, {"errors": ["RuntimeError: Cancelación solicitada"]},
                                    "Campaña cancelada")
            self.assertIsNone(result["classification"])
            self.assertEqual(result["outcome"], "cancelada")
            self.assertIsNone(result["iterations_started"])
            self.assertIsNone(result["expired"])

    def test_stops_after_all_started_iterations_expire_and_close_validates(self):
        results = dict(experiment="saturation", classification=None, strict=False, integrity=0,
                       iterations_expected=1000, complete=0, iterations_started=800, expired=800,
                       iterations_unresolved=0, outcome="cierre válido", administrative_close=True)
        self.assertTrue(runner.all_expired(results))
        for invalid in (dict(iterations_started=0, expired=0), dict(iterations_started=None),
                        dict(expired=799, iterations_unresolved=1),
                        dict(administrative_close=False), dict(outcome="interrumpida")):
            with self.subTest(invalid=invalid):
                self.assertFalse(runner.all_expired(results | invalid))
        with TemporaryDirectory() as directory:
            plan = Path(directory) / "plan.json"
            plan.write_text(json.dumps([dict(n=200), dict(n=300), dict(n=400)]))
            preceding = results | dict(iterations_unresolved=1, expired=799)
            with patch("studio.print") as output, patch.object(runner, "new_job", side_effect=lambda row: row["n"]), \
                    patch.object(runner, "run_job", side_effect=[preceding, results]) as launch:
                self.assertEqual(run_batch(plan, saturation=True), 0)
                self.assertEqual([call.args[0] for call in launch.call_args_list], [200, 300])
                output.assert_any_call("100 % de iteraciones expiradas", file=sys.stderr)

    def test_partial_failure_keeps_known_counters_and_does_not_use_client_start_count(self):
        row = runner.config(dict(n=100, generators=3, experiment="saturation"))
        with TemporaryDirectory() as directory, patch.object(runner, "RUNS", Path(directory)):
            folder = Path(directory)
            latest = folder / "reports/g2/monitor.json"
            latest.parent.mkdir(parents=True)
            latest.write_text(json.dumps(dict(started=25, complete=6, expired=2)))
            generator = dict(position_observation=dict(started=12, complete=3, expired=4),
                             udp_namespace_delta=dict(RcvbufErrors=7))
            result = runner.collect(folder, row, dict(generators={"g1": generator, "g2": None, "g3": None},
                                          errors=["contenedor falló; ver inspect y diagnóstico parcial"],
                                          generator_usage={"g1": dict(peak_rss_kib=4000, cpu_percent=8)}))
            self.assertEqual(result["outcome"], "interrumpida")
            self.assertIsNone(result["iterations_started"])
            self.assertIsNone(result["expiry_percent_started"])
            self.assertIsNone(result["expired"])
            self.assertIsNone(result["generator_udp_drops"])
            self.assertEqual(result["generator_resources"]["g1"]["udp_drops"], 7)
            self.assertEqual(result["partial_iterations"],
                             dict(generators=2, started=None, complete=9, expired=6))

    def test_saturation_supervisor_exit_code_follows_operational_close(self):
        outcome = dict(experiment="saturation", classification=None, outcome="cierre válido")
        with patch("sys.argv", ["studio.py", "_run", "session"]), patch.object(runner, "job_path"):
            with patch.object(runner, "run_job", return_value=outcome):
                self.assertEqual(main(), 0)
            with patch.object(runner, "run_job", return_value=outcome | dict(outcome="cancelada")):
                self.assertEqual(main(), 1)

    def test_supervisor_interruption_recovers_existing_reports_without_duplicate_csv_row(self):
        with TemporaryDirectory() as directory, patch.object(runner, "RUNS", Path(directory)):
            job = runner.RUNS / ("a" * 32)
            row = dict(runner.config(dict(n=100, experiment="saturation")), session=job.name)
            job.mkdir()
            (job / "request.json").write_text(json.dumps(row))
            generator = dict(position_observation=dict(started=18, complete=5, expired=6))
            folder = job / "reports/g1"
            folder.mkdir(parents=True)
            (folder / "generator.json").write_text(json.dumps(generator))
            runner.append_summary(runner.RUNS / "study.csv", dict(session=job.name))
            runner.collect_interrupted_saturation(job, row, "El supervisor terminó sin informe final.")
            result = runner.state(job)["result"]
            self.assertEqual((result["outcome"], result["iterations_started"], result["iterations_unresolved"]),
                             ("interrumpida", 18, 7))
            self.assertEqual(result["expired"], 6)
            with (runner.RUNS / "study.csv").open() as stream:
                self.assertEqual([r["session"] for r in csv.DictReader(stream)], [job.name])
