"""RAC Studio sin plazo global de REGISTRO: progreso en vivo, avisos y cancelación manual."""
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import types
import unittest
from unittest.mock import Mock, patch

import runner
from lab import registration_complete
from monitor.plan import make_plan


def live(confirmed, registered, *, n=100, opened=1000., at=1400., closed=None, started=False):
    return {"at": at, "workers": [{"worker": 0, "confirmed": confirmed, "registered": registered,
                                   "expected": n, "registration_opened": opened,
                                   "registration_closed": closed,
                                   "first_start": closed if started else None, "data_received": 0}]}


class RegistrationStudioTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        runs = patch.object(runner, "RUNS", Path(temporary.name).resolve() / "studio")
        runs.start()
        self.addCleanup(runs.stop)

    def test_studio_has_no_global_registration_limit(self):
        self.assertIsNone(runner.REGISTRATION_SECONDS)
        plan = make_plan(100, 50, 1, "sin-plazo", {"PC1": (100, 1)})
        self.assertIsNone(plan.registration_timeout)
        self.assertNotIn("registration_timeout", plan.document)
        job = runner.new_job(runner.config(dict(n=100, i=1)))
        path = runner.start_case(job, runner.read(job / "request.json"),
                                 {"server": "rac-s", "generator": "rac-g"})
        self.assertNotIn("registration_timeout", runner.read(path / "manifest.json"))

    def test_live_state_reports_registration_progress_beyond_360_s(self):
        job = runner.new_job(runner.config(dict(n=100, i=1)))
        runner.write_json(job / "reports/server/ready.json", {"event": "ready"})
        runner.write_json(job / "reports/server/live.json", live(40, 55, at=1400.))
        reg = runner.state(job)["registration"]
        self.assertEqual((reg["expected"], reg["confirmed"], reg["pending"], reg["unassigned"]), (100, 40, 60, 45))
        self.assertEqual(reg["percent"], 40)
        self.assertEqual(reg["elapsed_s"], 400.)  # más que los antiguos 360 s, sin error
        self.assertTrue(reg["global_timeout_disabled"])
        self.assertFalse(reg["complete"])
        self.assertNotIn("error", runner.state(job))

    def test_registration_completion_is_read_from_the_server(self):
        with TemporaryDirectory() as root:
            folder = Path(root)
            (folder / "server").mkdir()
            self.assertFalse(registration_complete(folder))
            runner.write_json(folder / "server/live.json", live(40, 55))
            self.assertFalse(registration_complete(folder))
            runner.write_json(folder / "server/live.json", live(100, 100, closed=1450.))
            self.assertTrue(registration_complete(folder))

    def test_inactive_registration_is_never_stopped_but_manual_cancel_works(self):
        job = runner.new_job(runner.config(dict(n=100, i=1, experiment="saturation")))
        runner.write_json(job / "reports/server/ready.json", {"event": "ready"})
        clock = [0.]
        fake_time = types.SimpleNamespace(monotonic=lambda: clock[0], time=time.time, sleep=time.sleep)
        decisions = []

        def registration_phase(folder, *, stop_check, cancelled):
            runner.write_json(folder / "server/live.json", live(40, 55))
            for minute in range(1, 11):  # diez minutos sin progreso en REGISTRO
                clock[0] = 60. * minute
                decisions.append(stop_check(folder, clock[0], []))
            runner.request_cancel(job)
            decisions.append(stop_check(folder, clock[0], []))
            return {"cancelled": True}

        with patch.multiple(runner, time=fake_time, prepared_images=Mock(), preflight=Mock(return_value={}),
                            start_case=Mock(return_value=job / "reports"), ResourceGuard=Mock(return_value=Mock(return_value=None)),
                            run=registration_phase):
            result = runner.run_job(job)
        self.assertEqual(decisions[:-1], [None] * 10)
        self.assertEqual(decisions[-1], "Cancelación solicitada")
        self.assertEqual(result["outcome"], "cancelada")

    def test_data_phase_keeps_the_existing_inactivity_guard(self):
        job = runner.new_job(runner.config(dict(n=100, i=1, experiment="saturation")))
        clock = [0.]
        fake_time = types.SimpleNamespace(monotonic=lambda: clock[0], time=time.time, sleep=time.sleep)
        decisions = []

        def data_phase(folder, *, stop_check, cancelled):
            runner.write_json(folder / "server/live.json", live(100, 100, closed=1100., started=True))
            for second in (10, 40, 140):
                clock[0] = float(second)
                decisions.append(stop_check(folder, clock[0], []))
            return {}

        with patch.multiple(runner, time=fake_time, prepared_images=Mock(), preflight=Mock(return_value={}),
                            start_case=Mock(return_value=job / "reports"), ResourceGuard=Mock(return_value=Mock(return_value=None)),
                            run=data_phase):
            runner.run_job(job)
        self.assertEqual(decisions[:2], [None, None])
        self.assertEqual(decisions[2], "Parada preventiva: 90 s sin progreso observado")


if __name__ == "__main__":
    unittest.main()
