"""Colector y temporización con participantes loopback y relojes simulados."""
import http.client
import socket
import threading
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import runner
from clock_sync import fit, compatible, projection
from lan_session import Session, LIVE
from studio import preflight_session_udp
from monitor.campaign import run_server
from monitor.gate import CampaignGate
from monitor.processes import ControlClient
from monitor.studio_link import CANCELLATION, Publisher, StudioCancelled, StudioLink, digest_file
from core.runtime import write_json


def burst(at, offset, *, basis="perf", error=100_000, ref="studio"):
    return dict(shared=True, basis=basis, domain=None, failed=1, samples=[
        dict(reference=ref, a=at+j*1000, b=at+j*1000+offset+error,
             c=at+j*1000+offset+error+1000, d=at+j*1000+error*2+1000)
        for j in range(5)])


class SynchronizationTests(unittest.TestCase):
    def test_offsets_delays_drift_and_overdue_sampling(self):
        for base, bias in [(100_000_000_000, -90_000_000_000), (100_000_000, 10_000_000_000)]:
            late = burst(base+30_000_000_000, bias+2_400_000)
            late["samples"].append(dict(reference="studio", a=base, b=0, c=1, d=base+500_000_000))
            model = fit({"bursts": [burst(base,bias), late]})
            self.assertGreaterEqual(model.rejected, 3)
            self.assertAlmostEqual(model.details()["drift_ppm"], 80)
            actual, error = model.at(base+15_000_000_000)
            self.assertLessEqual(abs(actual-(base+bias+15_001_200_000)), error)
            self.assertFalse(compatible(model, base, base+70_000_000_000))
        self.assertIsNone(fit({"bursts":[burst(100_000, 1_000_000_000, error=80_000_000)]}))

    def test_two_native_producers_with_different_perf_counter_origins(self):
        host = 50_000_000_000
        model = fit({"bursts": [burst(host, 5_000_000_000, basis="host")]})
        actual = []
        for local in (1_000_000, 900_000_000_000):
            a = dict(monotonic_ns=local, host_monotonic_ns=host, bracket_ns=200)
            b = dict(monotonic_ns=local+800_000_000, host_monotonic_ns=host+800_000_000, bracket_ns=700)
            p = projection(model, {"clock_domain": None}, a, b)
            self.assertTrue(compatible(p, local, local+800_000_000))
            actual.append(p.at(local+1_000_000))
        self.assertEqual(actual[0], actual[1])
        self.assertIsNone(projection(model, {"clock_domain": None}, None, {}))


class ManagedTests(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name).resolve()
        self.patcher = patch.object(runner, "RUNS", self.root / "studio")
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def campaign(self, count=3, local_pc=0):
        row = runner.config(dict(n=100, v=25, i=3, scope="distribuido", host="127.0.0.1",
                                 mode="reproducción", generators=count))
        row["machines"] = count
        session = Session.prepare(row, local_pc=local_pc)
        self.addCleanup(session.close)
        return session

    def link(self, session, slot):
        return StudioLink(dict(host="127.0.0.1", port=session.state["port"],
                               session=session.id, slot=slot, ticket=session.peers[slot]))

    def test_recording_checkbox_preserves_registration_and_normal_reports(self):
        from monitor.studio_link import artifacts, capture_flags
        settings = dict(n=100, v=50, i=5, scope="distribuido", host="192.168.1.51", machines=2)
        for enabled, profile in [(False, "benchmark"), (True, "replay")]:
            row = runner.launch_config(dict(settings, profile=profile))
            with patch("lan_session.route_ip", return_value="127.0.0.1"):
                session = Session.prepare(row)
            self.addCleanup(session.close)
            self.assertNotIn("registration_timeout", session.plan["manifest"])
            flags = capture_flags(session.plan["groups"], clients=session.plan["trace_clients"],
                                  limit=session.plan["trace_limit"])
            self.assertEqual(bool(flags), enabled)
            if enabled:
                from core.path_trace import CausalPathTrace
                tracer = CausalPathTrace(n=100, v=50, i=5, groups=session.plan["groups"],
                                         clients=session.plan["trace_clients"], limit=session.plan["trace_limit"], seconds=1)
                self.assertTrue({(client, iteration) for client in range(1, 51)
                                 for iteration in range(1, 6)} <= tracer.operations)
                self.assertEqual(flags.count("--trace-client"), 50)
            for pc in session.commands()["participants"]:
                self.assertEqual("--record-positions" in pc["command"], enabled)
                names = artifacts(self.root, session.plan, pc["id"])
                self.assertIn("manifest.json", names)
                self.assertTrue(any(name.endswith("/generator.json") for name in names))
            self.assertIn("server.json", artifacts(self.root, session.plan, "server"))

    def test_check_saved_udp_plan_without_joining_campaign(self):
        session = self.campaign(2)
        path = session.folder / "session.json"
        original = path.read_bytes()
        report = preflight_session_udp(session.id, "PC1", 8888, (42000, 42200))
        self.assertEqual(report["manifest_sha256"], session.plan["digest"])
        self.assertEqual(report["clients"], 50)
        self.assertEqual(report["sockets"], 11)
        self.assertEqual(session.live, {})
        self.assertEqual(path.read_bytes(), original)
        with self.assertRaisesRegex(ValueError, "no figura"):
            preflight_session_udp(session.id, "PC3", 8888, None)

    def test_admission_for_several_team_counts_and_no_repeated_start(self):
        for count in (1, 2, 5):
            session = self.campaign(count, local_pc=count)
            server = self.link(session, "server")
            plan = server.request("plan")
            m = plan["manifest"]
            teams = plan["allocations"]
            gate = CampaignGate(session.id, m["n"], m["v"], m["i"], count, plan["workers"], 8888, None,
                                managed=plan)
            for j, slot in enumerate(reversed(teams), 2):
                clients, processes = teams[slot]
                gate.join(f"127.0.0.{j}", session.peers[slot],
                          dict(slot=slot, clients=clients, processes=processes))
            self.assertEqual(gate.manifest.digest, plan["digest"])
            self.assertIsNone(gate.claim_start())
            self.assertNotIn("admission", self.link(session, next(iter(teams))).request("plan"))
            with patch("lan_session.subprocess.Popen") as start:
                server.request("status", {"state": "Conectado"})
                server.request("status", {"state": "Conectado"})
                session.start_local()
                self.assertEqual(start.call_count, 1)

    def test_cancelled_remote_session_stops_publication_and_keeps_the_local_clock(self):
        session = self.campaign(1)
        server = self.link(session, 'server')
        folder = self.root / 'server'
        folder.mkdir()
        with patch.object(session, 'status', side_effect=ValueError(CANCELLATION)):
            with self.assertRaises(StudioCancelled):
                server.request('status', dict(state='Conectado'))
            publisher = Publisher(server, session.plan, folder, lambda: dict(state='Conectado'))
            publisher.start()
            self.assertTrue(publisher.cancelled.wait(5))
            self.assertFalse(publisher.finish())
        self.assertTrue((folder / 'clock.json').is_file())

    def test_cancel_during_docker_start_preserves_manual_gate_and_checks_cleanup(self):
        for cleanup_error in (None, RuntimeError("Docker sigue activo")):
            with self.subTest(cleanup_error=cleanup_error):
                session = self.campaign(1)
                session.plan["approval_required"] = True
                link = self.link(session, "server")
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                config = SimpleNamespace(host="127.0.0.1", clients=100, neighbors=25, iterations=3,
                                         generators=1, workers=session.plan["workers"], control_port=port,
                                         udp_port=session.plan["udp_port"], registration_timeout=None)
                prepared = threading.Event()
                launched = threading.Event()
                container = Mock()
                container.poll.return_value = None
                stop = Mock(side_effect=cleanup_error)
                exits = []

                def prepare(*_):
                    prepared.set()
                    return {"ok": True}

                def launch(*_):
                    launched.set()
                    return container

                def serve():
                    exits.append(run_server(config, root=self.root, prepare=prepare, launch=launch,
                                            stop=stop, final_grace=0))

                with patch("monitor.campaign.connect", return_value=(link, link.plan())):
                    thread = threading.Thread(target=serve)
                    thread.start()
                    try:
                        self.assertTrue(prepared.wait(5))
                        client = ControlClient(config.host, port, session.peers["PC1"], config.host)
                        join = dict(slot="PC1", clients=100, processes=1)
                        self.assertEqual(client.exchange("/api/join", join)["digest"], session.plan["digest"])
                        client.exchange("/api/join", dict(join, digest=session.plan["digest"]))
                        self.link(session, "PC1").request("status", dict(state="Preparado", preflight={"ok": True}))
                        until = time.monotonic() + 6
                        while not session.start_allowed() and time.monotonic() < until:
                            time.sleep(.025)
                        self.assertTrue(session.start_allowed())
                        self.assertFalse(launched.is_set())
                        session.decide("start")
                        self.assertTrue(launched.wait(5))
                        self.assertEqual(client.exchange("/api/join", join)["phase"], "arrancando")
                    finally:
                        session.decide("cancel")
                        thread.join(timeout=12)
                self.assertFalse(thread.is_alive())
                stop.assert_called_once()
                self.assertEqual(exits, [1 if cleanup_error else 130])
                self.assertEqual(session.stop_confirmed("server"), not cleanup_error)
                final = runner.read(session.directory("server") / "snapshot.json")
                self.assertEqual(final["control"]["phase"], "fallido")
                self.assertIn(str(cleanup_error) if cleanup_error else CANCELLATION, final["control"]["error"])

    def test_upload_auth_path_hash_resume_and_single_import(self):
        session = self.campaign()
        slot = "PC1"
        link = self.link(session, slot)
        bad = StudioLink(dict(link.fields, ticket="wrong"))
        with self.assertRaisesRegex(ValueError, "Credencial"):
            bad.request("plan")
        with self.assertRaisesRegex(ValueError, "Inventario"):
            link.request("inventory", {"../other": dict(size=1, sha256="a"*64)})
        files = {}
        folder = self.root / "source"
        manifest = session.plan["manifest"]
        write_json(folder / "manifest.json", manifest)
        write_json(folder / "snapshot.json", dict(session=session.id, digest=session.plan["digest"]))
        name = "pc1-p1/positions.racbin"
        path = folder / name
        path.parent.mkdir()
        path.write_bytes(b"0123456789abcdef")
        for file in ["manifest.json", "snapshot.json", name]:
            files[file] = dict(size=(folder/file).stat().st_size, sha256=digest_file(folder/file))
        self.assertEqual(link.request("inventory", files)[name], 0)
        self.assertEqual(link.request("chunk", b"01234567", path=name, offset=0)["offset"], 8)
        # Emulate a lost TCP connection after a declared partial block.
        connection = http.client.HTTPConnection("127.0.0.1", session.state["port"])
        connection.putrequest("POST", link.base+"/chunk")
        connection.putheader("Authorization", "Bearer "+link.fields["ticket"])
        connection.putheader("X-RAC-File", name)
        connection.putheader("X-RAC-Offset", "8")
        connection.putheader("Content-Length", "8")
        connection.endheaders(b"89")
        connection.close()
        self.assertEqual(link.request("inventory", files)[name], 8)
        with self.assertRaisesRegex(OSError, "SHA"):
            link.request("chunk", b"XXXXXXXX", path=name, offset=8)
        self.assertEqual(link.request("inventory", files)[name], 0)
        # A restart between writing the final block and renaming must also resume.
        partial = session.directory(slot)/(name + ".part")
        partial.write_bytes(path.read_bytes())
        self.assertEqual(link.request("inventory", files)[name], path.stat().st_size)
        self.assertTrue(link.upload(folder, session.plan)["ok"])
        self.assertEqual((session.directory(slot)/name).read_bytes(), path.read_bytes())
        session.live["PC2"] = (time.monotonic()-LIVE-1, {"state":"Ejecutando"})
        self.assertEqual(next(r for r in session.snapshot()["teams"] if r["id"]=="PC2")["state"], "Desconectado")
        calls = []
        def imported(*args):
            calls.append(args)
            write_json(runner.job_path(session.id)/"studio-result.json", dict(session=session.id))
        with patch("lan_session.import_session", side_effect=imported):
            for other in ["server", "PC2", "PC3"]:
                source = self.root / other
                write_json(source/"manifest.json", manifest)
                write_json(source/"snapshot.json", dict(session=session.id, digest=session.plan["digest"]))
                self.link(session, other).upload(source, session.plan)
            limit = time.monotonic()+3
            while not session.snapshot()["result"] and time.monotonic() < limit:
                time.sleep(.02)
            link.request("done", {})
            self.assertEqual(len(calls), 1)

class PlaybackClockTests(unittest.TestCase):
    def test_combined_replay_preserves_binary_and_falls_back_without_reference(self):
        from core.position_recording import PREFIX, STAMP
        from replay import binary_stream, describe, observations
        with TemporaryDirectory() as directory:
            job = Path(directory) / "session"
            write_json(job/"request.json", dict(scope="distribuido", n=2, v=2, i=1))
            write_json(job/"studio-result.json", {"session":job.name})
            raws = []
            # A producer with a larger raw timestamp generated the first event.
            for cid, base, mapped in [(1, 80_000_000_000, 5_000_000), (2, 800_000_000, 15_000_000)]:
                pc = f"PC{cid}"
                source = job/"reports"/f"pc{cid}-p1"
                write_json(source/"positions.json", dict(session=job.name, n=2, v=2, i=1, rows=1,
                           format="rac-positions-v2", record_bytes=PREFIX.size+1,
                           dropped_rows=0, expected_rows=1, clock_domain=None,
                           clock_start=dict(monotonic_ns=base), clock_end=dict(monotonic_ns=base+500_000)))
                data = PREFIX.pack(cid, 1, 1, 1, base, base+1000, 0, 0, base+100_000, 1., 2., 0., 1.) + b"\x00"
                path = source/"positions.racbin"
                path.write_bytes(data)
                raws.append((path, data))
                write_json(job/"reports"/pc/"clock.json", dict(session=job.name, bursts=[burst(base,mapped-base)]))
            trace = job/"reports/server/ruta-worker-0.json"
            write_json(job/"reports/server/clock.json", dict(session=job.name,
                       bursts=[burst(900_000_000, -890_000_000)]))
            write_json(trace, dict(format="rac-path-v2", session=job.name, owner=0, start_ns=900_000_000,
                                   stop_ns=900_500_000, window=1, groups=[1], clients=[], messages=[
                                       ["offer",900_000_004,"ACK",2,1,1,False,1],
                                       ["receive",900_000_500,"ACK",2,1,1,False,1]],
                                   metrics=[["receive",900_010_000,"METRICAS",1,None,0,False,1]]))
            self.assertTrue(describe(job)["aligned"])
            size, stream = binary_stream(job, "all")
            data = b"".join(stream)
            self.assertEqual(len(data), size)
            self.assertEqual([STAMP.unpack_from(data,16+j*(PREFIX.size+1))[0] for j in range(2)], [5_000_000,15_000_000])
            write_json(job/"reports/pc1-p1/ruta-generador.json",
                       dict(format="rac-path-v2", session=job.name, owner="pc1-p1", start_ns=80_000_000_000,
                            stop_ns=80_007_000_000, window=1, groups=[1], clients=[], messages=[
                                ["generate",80_005_000_005,"ACK",2,1,1,False,1]]))
            overview = observations(job, overview=True)
            self.assertTrue(overview["timed"] and overview["approximate"])
            self.assertEqual({e["kind"] for e in overview["events"]}, {"ACK", "METRICAS"})
            self.assertTrue(all(e["uncertainty_ns"] > 0 for e in overview["events"]))
            self.assertGreater(overview["ambiguous_pairs"], 0)
            self.assertGreaterEqual(sum(e.get("order_uncertain", False) for e in overview["events"]), 2)
            for path, raw in raws:
                self.assertEqual(path.read_bytes(), raw)
            write_json(job/"reports/PC2/clock.json", dict(session=job.name, bursts=[burst(800_000_000, 0, ref="reboot")]))
            self.assertFalse(describe(job)["aligned"])
            with self.assertRaisesRegex(ValueError, "reloj"):
                binary_stream(job, "all")
            self.assertEqual(b"".join(binary_stream(job,"pc1-p1")[1]), raws[0][1])

    def test_combine_trace_from_a_producer_without_recorded_positions(self):
        from core.position_recording import PREFIX
        from replay import describe, observations
        with TemporaryDirectory() as root:
            job = Path(root) / "session"
            write_json(job / "request.json", dict(scope="distribuido", n=2, v=2, i=1))
            source = job / "reports" / "pc1-p1"
            stamp = 80_000_000_000
            fields = dict(session=job.name, n=2, v=2, i=1,
                          format="rac-positions-v2", record_bytes=PREFIX.size+1, clock_domain=None,
                          dropped_rows=0, expected_rows=1, clock_start=dict(monotonic_ns=stamp),
                          clock_end=dict(monotonic_ns=stamp+900_000))
            write_json(source / "positions.json", dict(fields, rows=1))
            (source / "positions.racbin").write_bytes(
                PREFIX.pack(1, 1, 1, 1, stamp, stamp+100, 0, 0, stamp+1000, 1., 2., 0., 1.) + bytes(1))
            write_json(job / "reports/PC1/clock.json", dict(session=job.name, bursts=[burst(stamp, 5_000_000-stamp)]))
            neighbor = job / "reports" / "pc2-p1"
            write_json(neighbor / "positions.json", dict(fields, rows=0))
            write_json(job / "reports/PC2/clock.json", dict(session=job.name, bursts=[burst(stamp, 5_000_000-stamp)]))
            write_json(neighbor / "ruta-generador.json", dict(
                session=job.name, owner="pc2-p1", format="rac-path-v2", groups=[1],
                messages=[["generate", stamp+800, "ACK", 2, 1, 1, False, 1]]))
            self.assertEqual(len(describe(job)["sources"]), 1)
            events = observations(job, overview=True, generator="all")["events"]
            self.assertEqual([(event["process"], event["at_ns"]) for event in events], [("pc2-p1", 5_000_800)])
            write_json(job / "reports/PC2/clock.json", dict(session=job.name,
                       bursts=[burst(stamp, 5_000_000-stamp, ref="other")]))
            self.assertFalse(observations(job, overview=True, generator="all")["events"])

    def test_ten_producers_share_one_clock_without_rewriting_originals(self):
        from core.position_recording import PREFIX, STAMP
        from replay import binary_stream, describe, observations
        with TemporaryDirectory() as root:
            job = Path(root) / "five-machines"
            write_json(job / "request.json", dict(scope="distribuido", n=10, v=10, i=1))
            write_json(job / "studio-result.json", {"session": job.name})
            raw_files = {}
            common_epoch = 10_000_000_000
            for host in range(1, 6):
                raw_epoch = host * 20_000_000_000
                write_json(job / f"reports/PC{host}/clock.json", dict(
                    session=job.name, bursts=[burst(raw_epoch, common_epoch - raw_epoch)]))
                for process in (1, 2):
                    cid = 2 * (host - 1) + process
                    name = f"pc{host}-p{process}"
                    folder = job / "reports" / name
                    at = raw_epoch + (process - 1) * 300_000
                    write_json(folder / "positions.json", dict(
                        session=job.name, rows=1, n=10, v=10, i=1,
                        format="rac-positions-v2", record_bytes=PREFIX.size+2, dropped_rows=0,
                        expected_rows=1, clock_domain=None, blocks=[dict(row=0, rows=1, first_ns=at, end_ns=at+3000)]))
                    raw = PREFIX.pack(cid, 1, 1, 1, at, at+100, 0, 0, at+3000, 1., 2., 0., 1.) + bytes(2)
                    original = folder / "positions.racbin"
                    original.write_bytes(raw)
                    raw_files[original] = raw
                    write_json(folder / "ruta-generador.json", dict(
                        format="rac-path-v2", sampling="causal-v2", owner=name, session=job.name, groups=[1],
                        messages=[["generate", at+1500, "ACK", cid, 1 if cid != 1 else 2, 1, False, 1]]))
            server_epoch = 130_000_000_000
            write_json(job / "reports/server/clock.json", dict(session=job.name,
                       bursts=[burst(server_epoch, common_epoch - server_epoch)]))
            write_json(job / "reports/server/ruta-worker-0.json", dict(
                owner=0, format="rac-path-v2", sampling="causal-v2", session=job.name, groups=[1],
                messages=[["offer", server_epoch+2400, "ACK", 2, 1, 1, False, 1]]))
            catalog = describe(job)
            self.assertTrue(catalog["aligned"])
            self.assertEqual(sum(row["rows"] for row in catalog["sources"]), 10)
            stride = PREFIX.size + 2
            first_open = b"".join(binary_stream(job, "all")[1])
            second_open = b"".join(binary_stream(job, "all")[1])
            self.assertEqual(first_open, second_open)
            stamps = [STAMP.unpack_from(first_open, index * stride + 16)[0] for index in range(10)]
            self.assertEqual(stamps, [common_epoch] * 5 + [common_epoch+300_000] * 5)
            rows = observations(job, overview=True, group=1, generator="all")["events"]
            self.assertEqual(len({event["process"] for event in rows}), 11)
            self.assertTrue(any(event.get("order_uncertain") for event in rows))
            for original, raw in raw_files.items():
                self.assertEqual(original.read_bytes(), raw)
