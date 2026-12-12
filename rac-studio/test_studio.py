"""Contratos del lanzador y del formato binario sin Docker."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from runner import LOAD, VS, audit_wire, config, distributed_plan, launch_config
from lan_import import gather, latency_from_monitors
from monitor.plan import make_plan, topology
from core.runtime import write_json
from replay import TraceWindows, causal_overview, clocks_share_boot, observations, origins
from core.position_recording import PositionRecording, read_rows
from core.path_trace import SelectedPathTrace


class StudioTests(unittest.TestCase):
    def test_origins_use_session_routes_and_fill_gaps_from_generator_reports(self):
        with TemporaryDirectory() as root:
            job = Path(root) / "origins"
            for name in ("server", "pc1-p1", "pc4-p1", "pc4-p2"):
                (job / "reports" / name).mkdir(parents=True)
            session = dict(session=job.name, v=50, i=5)
            write_json(job / "studio-result.json", dict(session, n=100))
            write_json(job / "reports/server/server.json", dict(session, n=100, distributed=dict(endpoints=[
                dict(id=2, generator="pc4-p1", endpoint=["192.0.2.1", 9000]),
                dict(id=101, generator="pc1-p1"),
            ])))
            write_json(job / "reports/pc1-p1/generator.json", dict(session, n_global=100, generator="pc1-p1",
                endpoints=[dict(id=1), dict(id=2)], expired_positions=[dict(client=8, iteration=5)]))
            write_json(job / "reports/pc4-p1/generator.json", dict(session, n_global=100, generator="pc4-p1",
                endpoints=[dict(id=5), dict(id=True)]))
            write_json(job / "reports/pc4-p2/generator.json", dict(session, n_global=100, generator="pc4-p2") |
                       dict(session="otra", endpoints=[dict(id=7)]))
            self.assertEqual(origins(job), dict(routes=[dict(id="pc4-p1", clients=[2])],
                generators=[dict(id="pc1-p1", clients=[1, 8]), dict(id="pc4-p1", clients=[5])]))

    def test_options_and_localhost(self):
        for row in ({"argv": ["sh"]}, {"host": "192.168.1.20"}, {"n": 101}, {"workers": 12},
                    {"detail": True}, {"n": 10000, "mode": "reproducción", "detail": True, "trace_groups": [201]}):
            with self.assertRaises(ValueError):
                config(row)
        plan = distributed_plan(config({"scope": "distribuido", "host": "192.168.1.20"}))
        self.assertEqual(plan["server"][:2], ["python", "server_run.py"])
        self.assertIn("192.168.1.20", plan["generator"])

    def test_launch_profiles_and_distributed_budget(self):
        local = launch_config(dict(profile="replay", n=100, v=50, i=5))
        self.assertEqual((local["workers"], local["generators"], local["detail"]), (6, 2, True))
        wide = launch_config(dict(profile="replay", n=1000, v=50, i=5))
        self.assertEqual(wide["trace_groups"], [1, 7, 13, 20])
        self.assertEqual(wide["trace_clients"], list(range(1, 51)))
        self.assertLessEqual(wide["trace_limit"], 60_000)
        bench = launch_config(dict(profile="benchmark"))
        self.assertEqual((bench["mode"], bench["detail"]), ("benchmark", False))
        distributed = launch_config(dict(profile="replay", n=250, v=50, i=5,
                                         scope="distribuido", machines=3, host="192.168.1.20"))
        plan = distributed_plan(distributed)
        self.assertEqual(sum(p["clients"] for p in plan["participants"]), 250)
        self.assertEqual(sum(sum(p["windows"]) for p in plan["participants"]), 64)
        self.assertEqual(plan["server"][-2:], ["--generators", "3"])
        self.assertEqual(plan["load"], LOAD)
        self.assertTrue(all(p["command"][-1] == "--record-positions" for p in plan["participants"]))
        for options in (dict(workers=16), dict(machines=True), dict(scope="distribuido", host="127.0.0.1")):
            with self.assertRaises(ValueError):
                launch_config(dict(profile="replay", **options))

    def test_lan_import_checks_manifest_participants_and_keeps_capture_identity(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            session = "rac-0123456789ab"
            manifest = make_plan(100, 50, 5, session, {"PC1": (50, 2), "PC2": (50, 2)})
            server = root / "server"
            server.mkdir()
            write_json(server / "manifest.json", manifest.document)
            write_json(server / "server.json", dict(session=session, n=100, v=50, i=5, configured_workers=6,
                               distributed=dict(manifest_sha256=manifest.digest)))
            participants = []
            for pc, specs in topology(manifest).items():
                directory = root / pc
                directory.mkdir()
                participants.append(directory)
                write_json(directory / "manifest.json", manifest.document)
                write_json(directory / "snapshot.json", dict(pc=pc, session=session, digest=manifest.digest,
                           local=dict(final=True), processes=[dict(id=spec.id, final=True, exit_code=0) for spec in specs]))
                for spec in specs:
                    producer = directory / spec.id
                    producer.mkdir()
                    write_json(producer / "generator.json", dict(session=session, generator=spec.id, manifest_sha256=manifest.digest))
                    recording = PositionRecording(session, spec.id, 100, 50, 5, spec.clients)
                    recording.start(producer)
                    recording.abandon(recording.generate(1, 1, 1, [1, 2, 3]))
                    recording.write()
            output = root / "import"
            parsed, workers, exits, readings = gather(server, participants, output)
            self.assertEqual(parsed.digest, manifest.digest)
            self.assertEqual(workers, 6)
            self.assertEqual([row["State"]["ExitCode"] for row in exits], [0, 0, 0, 0])
            self.assertEqual(readings, [])
            self.assertEqual(len(list(output.glob("*/positions.racbin"))), 4)
            with self.assertRaisesRegex(ValueError, "duplicado"):
                gather(server, [participants[0], participants[0]], root / "duplicate")
            with self.assertRaisesRegex(ValueError, "Faltan"):
                gather(server, participants[:1], root / "missing")

    def test_lan_latency_uses_complete_histogram_and_local_rtt_sums(self):
        rows = [dict(histogram={"14": 50}, rtt_sum=69.3), dict(histogram={"24": 50}, rtt_sum=120.7)]
        self.assertEqual(latency_from_monitors(rows, 100),
                         dict(samples=100, mean_ms=1.9, p95_ms=2.4, p99_ms=2.4, p999_ms=None))
        self.assertIsNone(latency_from_monitors(rows[:1], 100))

    def test_metrics_trace_is_individual_filtered_and_independent_of_full_data_buffer(self):
        trace = SelectedPathTrace(groups=[3], clients=[1], limit=1, seconds=5)
        trace.start = 1_000_000_000
        trace.messages.append(("offer", 1, "ACK", 2, 1, 1, False))
        trace.receive_metrics(dict(origen=2, grupo=1), 2)
        trace.receive_metrics(dict(origen=1, grupo=1), 2.1)
        trace.receive_metrics(dict(origen=101, grupo=3), 2.2)
        self.assertEqual(trace.metrics, [("receive", 2_100_000_000, "METRICAS", 1, None, 0, False, 1)])
        self.assertEqual(trace.metrics_cap, 1)
        self.assertEqual(len(trace.messages), 1)

    def test_group_sizes_are_available_in_local_and_distributed_setup(self):
        for v in VS:
            with self.subTest(v=v):
                local = launch_config(dict(profile="replay", n=2 * v, v=v))
                self.assertEqual(local["v"], v)
                distributed = launch_config(dict(profile="replay", n=2 * v, v=v,
                    scope="distribuido", machines=2, host="192.168.1.20"))
                command = distributed_plan(distributed)["server"]
                self.assertEqual(command[command.index("--neighbors") + 1], str(v))
                with self.assertRaisesRegex(ValueError, "múltiplo de V"):
                    launch_config(dict(profile="replay", n=2 * v + 1, v=v))
        large = launch_config(dict(profile="replay", n=72_000, v=300, i=5, scope="distribuido",
                                   machines=2, host="192.168.1.20"))
        self.assertEqual((large["n"], large["v"]), (72_000, 300))
        wire = audit_wire(large["n"], large["v"], large["i"])
        self.assertGreater(wire["retry_bytes"], wire["ipv4_udp_payload"])
        self.assertLessEqual(wire["group_retry_bytes"], wire["ipv4_udp_payload"])

    def test_wire_audit(self):
        for v in VS:
            row = audit_wire(250000 if 250000 % v == 0 else 250000 // v * v, v, 5)
            self.assertLess(row["retry_bytes"], row["decoder_max_bytes"])
        self.assertTrue(audit_wire(250000, 250, 5)["above_ethernet_ipv4_payload"])

    def test_recording_is_bounded_and_retains_large_mask(self):
        with TemporaryDirectory() as folder:
            recorder = PositionRecording("test", "g1", 250, 250, 2, 250, block_rows=1, block_count=1)
            recorder.start(folder)
            offset = recorder.generate(1, 1, 1, [10.0, 20.0, 0.0])
            self.assertEqual(offset, 0)
            self.assertIsNone(recorder.generate(1, 1, 2, [20.0, 40.0, 0.0]))
            recorder.mark(offset, "sent_ns", 99)
            recorder.mark(offset, "retry_ns", 100)
            recorder.finish(offset, True, 101, mask=(1 << 249) | 2)
            meta = recorder.write()
            self.assertEqual((meta["rows"], meta["dropped_rows"]), (1, 1))
            row = next(read_rows(folder, meta))
            self.assertEqual(row["missing_ack_mask"], hex((1 << 249) | 2))
            self.assertEqual((row["sent_ns"], row["retry_ns"], row["end_ns"]), (99, 100, 101))
            self.assertIsNone(row["rtt_ms"])
            self.assertEqual(row["coords"], [10.0, 20.0, 0.0])

    def test_position_index_is_chronological_even_if_blocks_finish_out_of_order(self):
        with TemporaryDirectory() as folder:
            recorder = PositionRecording("test", "g1", 50, 50, 5, 50, block_rows=1, block_count=2)
            recorder.start(folder)
            first = recorder.generate(1, 1, 1, (10, 20, 0))
            second = recorder.generate(2, 1, 1, (10, 20, 0))
            recorder.finish(second, False, 100, rtt=1.5)
            recorder.abandon(first)
            meta = recorder.write()
            self.assertEqual([block["row"] for block in meta["blocks"]], [1, 0])
            self.assertEqual([row["state"] for row in read_rows(folder, meta)], ["pendiente", "completa"])
            self.assertEqual(next(read_rows(folder, meta, start=1, limit=1))["client"], 2)

    def test_selective_trace_distinguishes_late_from_unobserved_and_accounts_limits(self):
        trace = SelectedPathTrace(groups=[], clients=[1], limit=2, seconds=5)
        trace.start = 1
        ack = dict(tipo="ACK", origen=2, grupo=1, datos=dict(destino=1, iteracion=3))
        unrelated = dict(ack, datos=dict(destino=3, iteracion=3))
        with patch("core.path_trace.time.perf_counter_ns", side_effect=[10, 4_900_000_000, 4_910_000_000, 5_000_000_002]):
            trace.logical("accept", unrelated)
            trace.logical("accept", ack)
            trace.logical("late", ack)
            trace.logical("duplicate", ack)
            trace.logical("late", ack)
        self.assertEqual([row[0] for row in trace.messages], ["accept", "late"])
        self.assertEqual(trace.logical_cap, 1)
        self.assertEqual(trace.messages[-1][1], 4_900_000_000)
        self.assertEqual(trace.first_omitted, 4_910_000_000)
        self.assertEqual(trace.outside_window, 1)

    def test_sampling_keeps_actual_first_and_last_independent_of_producer_order(self):
        times_ms = [84, 83, 71, 20, 14, 50, 11, 6, 4, 20, 94, 95, 69]
        samples = []
        for times in (times_ms, list(reversed(times_ms))):
            selection = TraceWindows(8)
            for at in times:
                selection.add({"at_ns": 1_000_000 * at})
            output = sorted(row["at_ns"] // 1_000_000 for row in selection.events())
            self.assertLessEqual(len(output), 8)
            self.assertEqual((output[0], output[-1]), (min(times_ms), max(times_ms)))
            self.assertTrue(set(output) <= set(times_ms))
            samples.append(output)
        self.assertEqual(samples[0], samples[1])

    def test_causal_trace_reserves_ops_phases_and_closures_despite_duplicate_bursts(self):
        from core.path_trace import CausalPathTrace
        trace = CausalPathTrace(n=100, v=50, i=5, groups=[1, 2], clients=[], limit=6000, seconds=.001)
        self.assertEqual({it for _, it in trace.operations}, set(range(1, 6)))
        self.assertEqual({(cid-1)//50+1 for cid, _ in trace.operations}, {1, 2})
        for client, iteration in sorted(trace.operations):
            group = (client-1)//50+1
            peers = set(range((group-1)*50+1, group*50+1)) - {client}
            for peer in sorted(peers, reverse=True):
                msg = dict(tipo="ACK", origen=peer, grupo=group, datos={"destino": client, "iteracion": iteration})
                for _ in range(10):
                    trace.logical("duplicate", msg, at_ns=(iteration+900)*10**9)
                trace.logical("accept", msg, at_ns=iteration*10**9)
            trace.settle(client, group, iteration, iteration*10**9, iteration-.1, 0, expired=False)
        self.assertLessEqual(len(trace.messages), 6000)
        self.assertEqual(len(trace.messages), len(trace.operations)*50)
        self.assertEqual(set(trace.settlements), trace.operations)
        self.assertEqual(trace.outside_window, 0)
        small = CausalPathTrace(n=50, v=50, i=1, groups=[1], clients=[], limit=1, seconds=1)
        client, iteration = next(iter(small.operations))
        msg = dict(tipo="POSICION", origen=client, grupo=1, datos={"iteracion": iteration})
        small.logical("generate", msg)
        small.logical("receive", msg)
        small.settle(client, 1, 1, 6_000_000_000, 1., 2, expired=True)
        self.assertEqual((len(small.messages), small.logical_cap), (1, 1))
        self.assertEqual(small.settlements[(client, 1)][-2:], ("expirada", "0x2"))

    def test_causal_plan_and_api_keep_budget_per_iteration_and_whole_routes(self):
        from core.path_trace import CausalPathTrace
        for v, expected in ((25, 80), (50, 40), (100, 20)):
            trace = CausalPathTrace(n=v*200, v=v, i=5, groups=list(range(1, 9)), clients=[], limit=6000, seconds=1)
            self.assertEqual(len(trace.operations), expected)
            self.assertEqual({iteration for _, iteration in trace.operations}, set(range(1, 6)))
            self.assertEqual(trace.metric_origins, {client for client, iteration in trace.operations if iteration == 5})
            self.assertLessEqual(len(trace.operations) * trace.rows_per_operation, 6000)
        flow = lambda times: {stamp: dict(at_ns=stamp) for stamp in times}
        first, middle, last = flow([1, 2, 3]), flow([4, 5, 6]), flow([7, 8, 9])
        events = causal_overview({(1, 1): first, (2, 1): middle, (3, 1): last}, flow([10]), 7)
        self.assertEqual([row["at_ns"] for row in events], [10, 1, 2, 3, 7, 8, 9])

    def test_trace_filters_group_at_source_and_keeps_independent_phases(self):
        with TemporaryDirectory() as folder:
            job = Path(folder)
            session = job.name
            domain = {"boot": "one", "offset_ns": 5}
            write_json(job / "request.json", dict(scope="local", n=100, v=50, i=1, trace_groups=[1, 2]))
            write_json(job / "reports/g1/positions.json", dict(session=session, clock_domain=domain))
            write_json(job / "reports/server/server.json", dict(session=session, administrative_complete=True,
                       phase_clock=dict(generators_done=1.001)))
            events = [["offer", 1001 + i, "ACK", 2, 1, 1, False, 1] for i in range(6100)]
            events += [["offer", 8000, "ACK", 52, 51, 1, False, 2]]
            write_json(job / "reports/server/ruta-worker-0.json", dict(
                session=session, format="rac-path-v2", clock_domain=domain, owner=0, groups=[1, 2],
                start_ns=1000, stop_ns=10**9, window=1, messages=events,
                metrics=[["receive", 8200, "METRICAS", 2, None, 0, False, 1]]))
            write_json(job / "reports/g1/ruta-generador.json", dict(session=session, format="rac-path-v2",
                       owner="g1", clock_domain=domain, sampling="causal-v2", groups=[1],
                       metrics=[["send", 8190, "METRICAS", 2, None, 0, False, 1]],
                       operations=[[2, 1]], settlements=[[2, 1, 1, 8100, 8000, "completa", "0x0"]]))
            overview = observations(job, overview=True)
            self.assertEqual(overview["observed"], {"ACK/offer": 6101, "METRICAS/receive": 1, "METRICAS/send": 1})
            detail = observations(job, 2, 1)
            self.assertEqual(detail["session"], session)
            self.assertEqual(detail["settlements"][0]["end_ns"], 8095)
            self.assertTrue(any(event["kind"] == "METRICAS" for event in detail["events"]))
            self.assertFalse(any(event["kind"] == "METRICAS" for event in observations(job, 2, 2)["events"]))
            self.assertEqual(overview["causal"]["operations"], [(2, 1)])
            self.assertEqual(overview["closed_ns"], 1_000_999_995)
            self.assertTrue(any(row["target"] == 51 for row in overview["events"]))
            self.assertTrue(any(row["kind"] == "METRICAS" for row in overview["events"]))
            group = observations(job, overview=True, group=2)
            self.assertEqual([(row["target"], row["at_ns"]) for row in group["events"]], [(51, 7995)])
            self.assertEqual(group["matching"], 1)
            self.assertIsNone(group["closed_ns"])

    def test_drawing_reads_a_denser_sample_without_changing_captured_events(self):
        with TemporaryDirectory() as folder:
            job = Path(folder)
            domain = {"boot": "one", "offset_ns": 10}
            start = 1_000_000_000
            write_json(job / "request.json", dict(scope="local", n=50, v=50, i=3))
            write_json(job / "reports/g1/positions.json", dict(session=job.name, clock_domain=domain))
            messages = [["offer", start + i * 125_000, "ACK", 2, 1, 1, False, 1] for i in range(120)]
            trace = job / "reports/server/ruta-worker-0.json"
            write_json(trace, dict(session=job.name, format="rac-path-v2", clock_domain=domain, owner=0,
                                  start_ns=start, stop_ns=start + 10**9, window=1, messages=messages))
            before = trace.read_bytes()
            default = observations(job, overview=True)
            drawing = observations(job, overview=True, drawing=True)
            self.assertEqual(drawing["matching"], default["matching"])
            self.assertGreater(len(drawing["events"]), len(default["events"]))
            self.assertEqual([event["at_ns"] for event in drawing["events"]],
                             [message[1] - 10 for message in messages])
            self.assertEqual(trace.read_bytes(), before)

    def test_trace_exposes_unaligned_server_and_keeps_valid_client_receipts(self):
        with TemporaryDirectory() as folder:
            job = Path(folder)
            session = job.name
            write_json(job / "request.json", dict(scope="distribuido", n=100, v=50, i=3))
            write_json(job / "reports/pc1-p1/positions.json", dict(session=session, clock_domain=None))
            fields = dict(session=session, format="rac-path-v2", groups=[1, 2],
                          start_ns=1000, stop_ns=10**9, window=1)
            write_json(job / "reports/server/ruta-worker-0.json", dict(fields, owner=0,
                       messages=[["offer", 1100, "ACK", 2, 1, 1, False, 1]],
                       metrics=[["receive", 1550, "METRICAS", 2, None, 0, False, 1]]))
            write_json(job / "reports/pc1-p1/ruta.json", dict(fields, owner="pc1-p1", messages=[
                ["receive", 1200, "POSICION", 1, 2, 1, False, 1, [3, 8, 400]],
                ["decode", 1250, "ACK", 2, 1, 1, False, 1],
                ["accept", 1300, "ACK", 2, 1, 1, False, 1],
                ["accept", 1400, "ACK", 53, 51, 1, False, 2],
            ]))
            trace = observations(job, overview=True, generator="pc1-p1")
            self.assertTrue(trace["timed"])
            self.assertEqual(trace["observed"], {"ACK/accept": 2, "POSICION/receive": 1})
            self.assertEqual(trace["uncorrelated"], {"ACK/offer": 1, "METRICAS/receive": 1})
            self.assertEqual(trace["topology"], {"v": 50, "i": 3})
            self.assertEqual([event["at_ns"] for event in trace["events"]], [1200, 1300, 1400])
            group = observations(job, overview=True, group=2, generator="pc1-p1")
            self.assertEqual([event["at_ns"] for event in group["events"]], [1400])
            self.assertEqual(group["uncorrelated"], {})

    def test_clock_alignment_requires_observed_boot_and_offset(self):
        self.assertTrue(clocks_share_boot([{"boot": "a", "offset_ns": 0}, {"boot": "a", "offset_ns": 17}]))
        self.assertFalse(clocks_share_boot([{"boot": "a"}, {"boot": "a"}]))
        self.assertFalse(clocks_share_boot([{"boot": "a", "offset_ns": 0}, {"boot": "b", "offset_ns": 0}]))


if __name__ == "__main__":
    unittest.main()
