from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import csv
import json
import os
import time
import unittest
from unittest.mock import patch, Mock

import runner
import storage
from studio import Handler, StudioServer


FIRST = "1" * 32
SECOND = "2" * 32


class StorageTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.workspace = Path(folder.name).resolve()
        self.root = self.workspace / "studio"
        self.root.mkdir()

    def session(self, name, age=0):
        job = self.root / name
        producer = job / "reports/g1"
        producer.mkdir(parents=True)
        (job / "studio-result.json").write_text(json.dumps(dict(session=name, replay=True, n=100, v=50, i=5)))
        os.utime(job / "studio-result.json", (time.time() - age,) * 2)
        (producer / "positions.racbin").write_bytes(b"capture" * 12)
        (producer / "positions.json").write_text('{"rows": 1}')
        (producer / "ruta-generador.json").write_text('{"events": []}')
        (producer / "generator.json").write_text('{"expired_positions": []}')
        summary = job / "csv"
        summary.mkdir()
        (summary / "groups.csv").write_text("group,mean\n1,3\n")
        return job

    def delete(self, action, session=None):
        planned = storage.preview(self.root, action, session)
        return storage.delete(self.root, action, session, planned["receipt"])

    def test_recording_deletion_keeps_history_reports_and_csv(self):
        job = self.session(FIRST)
        ledger = self.root / "study.csv"
        ledger.write_text(f"session,n\n{FIRST},100\n")
        before = {path.relative_to(job): path.read_bytes() for path in job.rglob("*") if path.is_file()
                  and not storage.is_recording(str(path.relative_to(job)))}
        result = self.delete("recording", FIRST)
        self.assertEqual(result["files"], 3)
        self.assertEqual(storage.inventory(self.root)["sessions"][0]["recording_bytes"], 0)
        self.assertEqual({str(p) for p in before}, {"studio-result.json", "reports/g1/generator.json", "csv/groups.csv"})
        for path, content in before.items():
            self.assertEqual((job / path).read_bytes(), content)
        self.assertEqual(ledger.read_text(), f"session,n\n{FIRST},100\n")
        self.assertFalse(storage.history(self.root)[0]["replay"])
        with self.assertRaisesRegex(ValueError, "no está disponible"), storage.use(job, recording=True):
            self.fail("La sesión se puede reproducir")

    def test_old_captures_keep_newest_and_block_if_an_affected_session_is_open(self):
        old = self.session(FIRST, age=100)
        latest = self.session(SECOND)
        with storage.use(old, recording=True):
            with self.assertRaisesRegex(ValueError, "en uso"):
                self.delete("old-recordings")
        self.assertTrue((old / "reports/g1/positions.racbin").is_file())
        self.assertEqual(self.delete("old-recordings")["sessions"], [FIRST])
        self.assertTrue((latest / "reports/g1/positions.racbin").is_file())
        self.assertEqual([row["replay"] for row in storage.history(self.root)], [True, False])

    def test_session_removal_only_removes_its_own_csv_rows_and_files(self):
        job = self.session(FIRST)
        latest = self.session(SECOND)
        ledger = self.root / "study.csv"
        ledger.write_text(f'session,n,note\n{FIRST},100,original\n{SECOND},250,"A,B"\n')
        self.delete("session", FIRST)
        self.assertFalse(job.exists())
        self.assertTrue(latest.is_dir())
        self.assertEqual(list(csv.reader(ledger.read_text().splitlines())), [["session", "n", "note"], [SECOND, "250", "A,B"]])

    def test_routes_and_symlinks_are_rejected(self):
        job = self.session(FIRST)
        outside = self.workspace / "outside"
        outside.write_text("preservar")
        (job / "reports/g1/positions.racbin").unlink()
        (job / "reports/g1/positions.racbin").symlink_to(outside)
        (self.root / SECOND).symlink_to(job, target_is_directory=True)
        for action, name in (("session", "../outside"), ("recording", FIRST), ("session", SECOND)):
            with self.assertRaises(ValueError):
                self.delete(action, name)
        self.assertEqual(storage.inventory(self.root)["unsafe"], 2)
        self.assertEqual(outside.read_text(), "preservar")

    def test_preview_checks_the_current_revision_of_the_inventory(self):
        job = self.session(FIRST)
        preview = storage.preview(self.root, "session", FIRST)
        (job / "reports/g1/generator.json").write_text('{"n":100,"record_changed":true}')
        with self.assertRaisesRegex(ValueError, "inventario cambió"):
            storage.delete(self.root, "session", FIRST, preview["receipt"])
        self.assertTrue(job.exists())

    def test_interrupted_recording_deletion_can_resume_without_reopening(self):
        job = self.session(FIRST)
        original = storage.os.unlink

        def interrupt(path, *args, **kwargs):
            if path == "positions.racbin":
                raise OSError("interrumpido")
            return original(path, *args, **kwargs)
        with patch.object(storage.os, "unlink", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "interrumpido"):
                self.delete("recording", FIRST)
        self.assertFalse(storage.history(self.root)[0]["replay"])
        self.assertTrue(storage.inventory(self.root)["sessions"][0]["removed"])
        self.delete("recording", FIRST)
        self.assertTrue((job / "reports/g1/generator.json").is_file())

    def test_interrupted_full_delete_stays_hidden_and_resumes(self):
        first = self.session(FIRST)
        self.session(SECOND)
        with patch.object(storage, "purge", side_effect=OSError("interrumpido")):
            with self.assertRaisesRegex(OSError, "interrumpido"):
                self.delete("session", FIRST)
        self.assertFalse(first.exists())
        self.assertEqual([r["session"] for r in storage.history(self.root)], [SECOND])
        self.assertTrue(any(r["staged"] for r in storage.inventory(self.root)["sessions"]))
        self.delete("session", FIRST)
        self.assertFalse(any(r["staged"] for r in storage.inventory(self.root)["sessions"]))

    def test_invalid_csv_restores_session_instead_of_leaving_partial_history(self):
        job = self.session(FIRST)
        ledger = self.root / "study.csv"
        ledger.write_text("wrong_header\nexample\n")
        with self.assertRaisesRegex(ValueError, "columna de sesión"):
            self.delete("session", FIRST)
        self.assertTrue(job.exists())
        self.assertEqual(ledger.read_text(), "wrong_header\nexample\n")

    @contextmanager
    def api(self):
        with patch.object(runner, "RUNS", self.root), StudioServer(("127.0.0.1", 0), Handler) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                yield server
            finally:
                server.stopping = True
                server.shutdown()
                thread.join()

    def test_http_refuses_a_campaign_another_process_and_an_open_replay(self):
        self.session(FIRST)
        with self.api() as server:
            def request(path, payload):
                connection = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
                try:
                    connection.request("POST", path, body=json.dumps(payload), headers={"Content-Type": "application/json"})
                    response = connection.getresponse()
                    return response.status, json.load(response)
                finally:
                    connection.close()

            payload = {"action": "recording", "session": FIRST}
            status, summary = request("/api/storage/preview", payload)
            self.assertEqual(status, 200)
            payload["receipt"] = summary["receipt"]
            endpoint = "/api/storage/delete"
            server.active = Mock()
            server.active.poll.return_value = None
            self.assertIn("campaña activa", request(endpoint, payload)[1]["error"])
            server.active = None
            with runner.exclusive():
                self.assertIn("campaña local", request(endpoint, payload)[1]["error"])
            lease = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
            lease.request("GET", f"/api/runs/{FIRST}/lease")
            response = lease.getresponse()
            try:
                self.assertEqual(response.readline(), b"data: locked\n")
                self.assertIn("en uso", request(endpoint, payload)[1]["error"])
            finally:
                response.close()
                lease.close()
            for _ in range(30):
                status, result = request(endpoint, payload)
                if status == 200:
                    break
                time.sleep(.02)
            self.assertEqual((status, result.get("sessions")), (200, [FIRST]))


if __name__ == "__main__":
    unittest.main()
