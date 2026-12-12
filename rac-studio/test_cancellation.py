import http.client
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import time
import unittest
from unittest.mock import Mock, patch

import runner
from lan_session import LIVE, Session
from studio import Handler, StudioServer
from monitor.studio_link import StudioLink


class CancellationTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        runs = patch.object(runner, "RUNS", root / "studio")
        runs.start()
        self.addCleanup(runs.stop)

    def lan(self):
        row = runner.config(dict(n=100, v=25, i=3, scope="distribuido", host="127.0.0.1",
                                 mode="benchmark", generators=5))
        row["machines"] = 5
        session = Session.prepare(row)
        self.addCleanup(session.close)
        return session

    def link(self, session, slot):
        return StudioLink(dict(host="127.0.0.1", port=session.state["port"], session=session.id,
                               slot=slot, ticket=session.peers[slot]))

    def api(self):
        server = StudioServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def request(self, server, path, body=None):
        with_connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
        try:
            with_connection.request("POST" if body is not None else "GET", path,
                                    None if body is None else json.dumps(body),
                                    {"Content-Type": "application/json"})
            response = with_connection.getresponse()
            return response.status, json.load(response)
        finally:
            with_connection.close()

    def test_local_cancel_prepared_and_repeated_via_api(self):
        local = runner.new_job(runner.config({}))
        server = self.api()
        server.session = local.name
        # The supervisor has not reached preflight. It reads a persistent cancellation request.
        server.active = Mock()
        server.active.poll.return_value = None
        for _ in range(2):
            self.assertEqual(self.request(server, "/api/cancel", {"session": local.name}), (202, {"cancelling": True}))
        with patch.object(runner, "prepared_images") as images:
            result = runner.run_job(local)
        images.assert_not_called()
        self.assertEqual(result["outcome"], "cancelada")
        server.active.poll.return_value = 1
        self.assertEqual(self.request(server, "/api/active")[1]["session"], None)
        self.assertEqual(self.request(server, "/api/cancel", {"session": local.name}), (202, {"cancelling": False}))

    def test_local_cancel_in_data_preserves_counts_and_releases_lock(self):
        row = runner.config(dict(n=100, i=1, experiment="saturation"))
        job = runner.new_job(row)
        runner.write_json(job / "reports/server/live.json", {"workers": [{"data_received": 3}]})
        self.assertEqual(runner.state(job)["phase"], "DATA")
        report = {"server": {"completed_iterations": 3, "expired_iterations": 0},
                  "generators": {"g1": {"position_observation": {"started": 5, "complete": 3, "expired": 0}}}}
        def data_phase(folder, *, stop_check, cancelled):
            self.assertFalse(cancelled())
            runner.request_cancel(job)
            self.assertEqual(stop_check(folder, 1, []), "Cancelación solicitada")
            return report
        with patch.multiple(runner, prepared_images=Mock(), preflight=Mock(return_value={}),
                            start_case=Mock(return_value=job), ResourceGuard=Mock(), run=data_phase):
            result = runner.run_job(job)
        self.assertEqual((result["outcome"], result["complete"], result["expired"]), ("cancelada", 3, 0))
        with runner.exclusive():
            pass

    def test_cancel_before_connect_and_create_new_session(self):
        session = self.lan()
        self.link(session, "PC1").request("preflight-plan")
        self.assertEqual(session.pending_stops(), [])
        server = self.api()
        server.lan = session
        runner.write_json(server.lan_pointer(), {"session": session.id})
        for _ in range(2):
            status, state = self.request(server, "/api/lan/cancel", {"session": session.id})
            self.assertEqual(status, 200)
            self.assertEqual(state["result"]["outcome"], "cancelada")
        self.assertIsNone(runner.read(server.lan_pointer())["session"])
        with patch("lan_session.route_ip", return_value="127.0.0.1"):
            status, next_state = self.request(server, "/api/runs", dict(n=100, v=25, i=1, scope="distribuido",
                host="192.168.1.12", profile="benchmark", machines=5, managed=True, local_pc=0))
        self.assertEqual(status, 202, next_state)
        self.assertNotEqual(session.id, next_state["session"])
        self.assertEqual(len(next_state["teams"]), 6)
        self.addCleanup(server.lan.close)

    def test_connected_participants_must_ack_and_jobs_stop_before_release(self):
        session = self.lan()
        reader = self.link(session, "PC1")
        reader.request("plan")
        reader.request("status", {"state": "Ejecutando"})
        local = Mock()
        local.poll.return_value = None
        session.children["PC1"] = local
        session.decide("cancel")
        self.assertTrue(reader.cancelled())
        with self.assertRaisesRegex(ValueError, "cancelada"):
            self.link(session, "PC2").request("plan")
        self.assertIsNone(session.snapshot()["result"])
        reader.confirm_stop()
        self.assertIsNone(session.snapshot()["result"])
        local.poll.return_value = 130
        self.assertEqual(session.snapshot()["result"]["outcome"], "cancelada")

    def test_restore_with_running_remote_and_persisted_cancel(self):
        session = self.lan()
        self.link(session, "PC1").request("status", {"state": "Ejecutando"})
        ident = session.id
        port = session.state["port"]
        session.close()
        restored = Session.restore(ident)
        self.addCleanup(restored.close)
        self.assertTrue(restored.recovering)
        self.assertEqual(restored.state["port"], port)
        self.assertEqual(restored.snapshot()["pending_stops"], ["PC1"])
        self.assertIn("desconectados", restored.snapshot()["phase"])
        self.link(restored, "PC1").request("status", {"state": "Ejecutando"})
        self.assertEqual(restored.snapshot()["connected"], ["PC1"])
        restored.decide("cancel")
        restored.close()
        restored = Session.restore(ident)
        self.addCleanup(restored.close)
        self.assertTrue(self.link(restored, "PC1").cancelled())
        self.link(restored, "PC1").confirm_stop()
        self.assertEqual(restored.snapshot()["result"]["outcome"], "cancelada")

    def test_unreachable_remote_requires_confirmation_and_keeps_history(self):
        earlier = runner.new_job(runner.config({}))
        old = earlier / "studio-result.json"
        runner.write_json(old, {"session": earlier.name, "outcome": "cierre válido"})
        previous = old.read_bytes()
        session = self.lan()
        self.link(session, "PC1").request("status", {"state": "Ejecutando"})
        session.decide("cancel")
        with self.assertRaisesRegex(ValueError, "activos"):
            session.archive_failure(discard=True, confirmed=True)
        session.live["PC1"] = (time.monotonic() - LIVE - 1, {"state": "Ejecutando"})
        with self.assertRaisesRegex(ValueError, "sin confirmar: PC1"):
            session.archive_failure(discard=True)
        result = session.archive_failure(discard=True, confirmed=True)
        self.assertEqual(result["outcome"], "abandonada")
        self.assertEqual(result["unconfirmed_stops"], ["PC1"])
        self.assertEqual(session.archive_failure(discard=True, confirmed=True), result)
        self.assertEqual(old.read_bytes(), previous)
        self.assertTrue((session.folder / "session.json").exists())

    def test_discard_never_started_session_without_killing_processes(self):
        session = self.lan()
        with patch("lan_session.subprocess.Popen") as popen:
            result = session.archive_failure(discard=True)
        self.assertEqual(result["outcome"], "abandonada")
        self.assertEqual(result["unconfirmed_stops"], [])
        popen.assert_not_called()
