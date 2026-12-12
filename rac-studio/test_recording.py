from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from clock_sync import compatible, fit
from core.path_trace import FullPathTrace
from core.position_recording import PREFIX, RECORDING_FILE
from lan_import import copy_recording
from replay import binary_stream, describe, observations
from runner import write_json


def burst(stamp, offset, reference="studio"):
    return dict(shared=True, samples=[
        dict(a=stamp + delta, b=stamp + delta + offset + 200, c=stamp + delta + offset + 300,
             d=stamp + delta + 500, reference=reference)
        for delta in (0, 1000)
    ])


class RecordingTests(unittest.TestCase):
    def test_full_keeps_duplicate_observations_control_and_omissions(self):
        trace = FullPathTrace(n=2, v=2, i=1, groups=[], clients=[], limit=62, seconds=1)
        register = dict(tipo="REGISTRO", origen=0, grupo=0, datos=dict(token="sensible"))
        trace.control("receive", register)
        trace.control("receive", register)
        position = dict(tipo="POSICION", origen=2, grupo=1, datos=dict(iteracion=1))
        trace.logical("generate", position)
        trace.logical("generate", position, urgent=True)
        trace.settle(2, 1, 1, 6_000_000_000, 1., 1, expired=True)
        for _ in range(60):
            trace.logical("offer", position, destination=1)
        report = trace.report("session", "generator")
        self.assertEqual(report["capture_mode"], "full")
        self.assertEqual(len(report["control_events"]), 2)
        self.assertNotIn("sensible", str(report["control_events"]))
        self.assertEqual(report["settlements"][0][-2:], ("expirada", "0x1"))
        self.assertEqual(report["logical_cap"], 2)

    def test_late_clock_outlier_keeps_earlier_interval_only(self):
        start = 10_000_000_000
        model = fit(dict(bursts=[burst(start + 5_000_000_000*j, 30) for j in range(3)]
                                + [burst(start + 15_000_000_000, 9_000_000)]))
        stop = start + 10_000_000_000
        self.assertTrue(compatible(model, start + 1000, stop))
        self.assertFalse(compatible(model, start + 1000, model.valid_before + 1))
        self.assertEqual(model.details()["rejected"], 1)

    def test_joint_replay_requires_compatible_clocks_for_all_recorded_sources(self):
        with TemporaryDirectory() as folder:
            job = Path(folder)
            write_json(job / "request.json", dict(scope="distribuido", n=4, v=2, i=1))
            write_json(job / "studio-result.json", {})
            for cid in range(1, 5):
                source = job / "reports" / f"pc{cid}-p1"
                at = cid * 10_000_000_000
                write_json(source / "positions.json", dict(session=job.name, n=4, v=2, i=1, rows=1,
                           format="rac-positions-v2", record_bytes=PREFIX.size+1, dropped_rows=0,
                           expected_rows=1, blocks=[dict(first_ns=at, end_ns=at + 500)],
                           clock_domain=None, clock_start=dict(monotonic_ns=1),
                           clock_end=dict(monotonic_ns=at + 60_000_000_000)))
                path = source / RECORDING_FILE
                path.write_bytes(PREFIX.pack(cid, (cid-1)//2+1, 1, 1, at, at+100, 0, 0, at+500, 1., 2., 0., 1.) + bytes(1)
                                 if cid < 4 else bytes(1))
                write_json(job / "reports" / f"PC{cid}" / "clock.json", dict(session=job.name,
                           bursts=[burst(at, cid*1_000_000-at, "other" if cid == 3 else "studio")]))
            catalog = describe(job)
            self.assertEqual(len(catalog["sources"]), 3)
            self.assertFalse(catalog["aligned"])
            with self.assertRaisesRegex(ValueError, "reloj"):
                binary_stream(job, "all")
            self.assertEqual(binary_stream(job, "pc3-p1")[0], PREFIX.size+1)

    def test_native_trace_and_position_use_same_process_projection(self):
        with TemporaryDirectory() as directory:
            job = Path(directory)
            write_json(job / "request.json", dict(scope="distribuido", n=2, v=2, i=1))
            write_json(job / "studio-result.json", {"session": job.name})
            source = job / "reports/pc1-p1"
            local, host = 1_000_000_000, 30_000_000_000
            def reference(t, noise=0):
                return dict(monotonic_ns=t, host_monotonic_ns=t-local+host+noise, bracket_ns=1000)
            sample = dict(burst(host, 0), basis="host")
            write_json(job / "reports/PC1/clock.json", dict(session=job.name, bursts=[sample]))
            write_json(source / "positions.json", dict(session=job.name, n=2, v=2, i=1, rows=1,
                       record_bytes=PREFIX.size+1, format="rac-positions-v2", clock_domain=None,
                       clock_start=reference(local), clock_end=reference(local+100_000)))
            end = local + 80_000
            raw = PREFIX.pack(1, 1, 1, 1, local, local+100, 0, 0, end, 1., 2., 0., 1.) + bytes(1)
            (source / RECORDING_FILE).write_bytes(raw)
            trace = source / "ruta-generador.json"
            write_json(trace, dict(session=job.name, owner=source.name, format="rac-path-v2", groups=[1],
                       clock=reference(local, 400), clock_end=reference(local+100_000, 400),
                       messages=[["accept", end, "ACK", 2, 1, 1, False, 1]]))
            original_trace = trace.read_bytes()
            row = PREFIX.unpack_from(b"".join(binary_stream(job, "all")[1]))
            event, = observations(job, 1, 1)["events"]
            self.assertEqual(event["original_ns"], end)
            self.assertEqual(event["at_ns"], row[8])
            self.assertGreater(event["uncertainty_ns"], 0)
            self.assertEqual(trace.read_bytes(), original_trace)
            self.assertEqual((source / RECORDING_FILE).read_bytes(), raw)

    def test_truncated_fragment_is_optional(self):
        with TemporaryDirectory() as folder:
            source, target = Path(folder) / "in", Path(folder) / "out"
            target.mkdir()
            spec = SimpleNamespace(id="pc1-p1", clients=2)
            manifest = SimpleNamespace(session="session", n=2, v=2, i=1)
            write_json(source / "positions.json", dict(generator=spec.id, session="session", n=2, v=2, i=1,
                       rows=2, expected_rows=2, format="rac-positions-v2", record_bytes=PREFIX.size+1, producer_id="a"))
            (source / RECORDING_FILE).write_bytes(bytes(1))
            issues = {}
            copy_recording(source, target, spec, manifest, set(), issues)
            self.assertIn("truncada", issues[spec.id])
            self.assertFalse(list(target.iterdir()))
