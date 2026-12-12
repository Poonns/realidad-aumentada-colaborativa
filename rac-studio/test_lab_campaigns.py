from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from core.distributed_config import RunManifest
from lab import serial_generator_model
from monitor.campaign import wait_for_ready
from monitor.gate import CampaignGate
from monitor.preflight import check_container
from monitor.studio_link import StudioCancelled, StudioLink
import lab_campaigns
import lan_session
import runner

BUILD = dict(commit="a"*40, source="b"*64, wire=2)
HOST = "192.168.1.12"


class LabPlans(unittest.TestCase):
    def test_presets_sum_and_reuse_the_same_effective_profile(self):
        settings = lab_campaigns.settings(dict(host=HOST, repeats=3))
        cases = {case["id"]: case for case in lab_campaigns.catalog(settings)}
        self.assertEqual(len(cases), 30)
        self.assertEqual(cases["B8"]["quotas"], [50000, 40000, 40000, 40000, 30000])
        self.assertEqual(cases["B10"]["quotas"], [75000, 60000, 60000, 60000, 45000])
        self.assertEqual(cases["B11"]["quotas"], [87500, 70000, 70000, 70000, 52500])
        self.assertEqual([cases[f"F{j}"]["n"] for j in range(1, 5)], [160000,170000,180000,190000])
        b = lab_campaigns.launch("B5", settings, identity=BUILD)
        c = lab_campaigns.launch("C2", settings, identity=BUILD)
        self.assertEqual(b["lab"]["signature"], c["lab"]["signature"])
        self.assertNotEqual(b["lab"]["signature"], lab_campaigns.launch("D4", settings, identity=BUILD)["lab"]["signature"])
        self.assertEqual(lab_campaigns.launch("D4", settings, identity=BUILD)["i"], 10)
        self.assertTrue(cases["A2"]["record"])
        with self.assertRaisesRegex(ValueError, "sumen N"):
            lab_campaigns.settings(dict(host=HOST, quotas={"200000":[1]*5}))

    def test_acceptance_replay_requires_position_files_and_causal_trace(self):
        config = lab_campaigns.settings(dict(host=HOST))
        lab = lab_campaigns.launch("A2", config, identity=BUILD)["lab"]
        base = dict(lab=lab, outcome="cierre válido", strict=True, replay=True)
        history = [dict(base, session="parcial", instrumentation={"partial": True}),
                   dict(base, session="grabada", instrumentation={"partial": False})]
        with patch.object(runner, "history", return_value=history), patch.object(
                lab_campaigns, "project_identity", return_value=BUILD):
            cases = lab_campaigns.results(config)["cases"]
        self.assertEqual(next(case["results"] for case in cases if case["id"] == "A2"), ["grabada"])

    def test_guardrails_and_native_certification(self):
        windows = dict(runtime={"platform": "win32"}, python_threads=1, os_threads=None, completion_mode="remote")
        self.assertTrue(serial_generator_model(windows, lan=True))
        self.assertFalse(serial_generator_model(dict(windows, python_threads=2), lan=True))
        self.assertFalse(serial_generator_model(dict(windows, runtime={"platform": "linux"}), lan=True))
        probe = dict(platform="linux", free_threaded_build=True, gil_enabled=False, effective_cpus=5,
                     reuseport=True, memory_available_bytes=4*1024**3)
        with self.assertRaisesRegex(ValueError, "5 CPUs"):
            check_container(probe, 6)
        check_container(dict(probe, effective_cpus=6), 6)

    def test_cancel_pending_generator_after_server_stops(self):
        client = Mock()
        link = Mock(fields={"slot": "PC1"})
        link.cancelled.return_value = True
        with self.assertRaises(StudioCancelled):
            wait_for_ready(client, 250, 2, None, Mock(), link=link)
        client.exchange.assert_called_once_with("/api/leave", {})

    def test_five_slots_unequal_real_http_and_explicit_start(self):
        row = lab_campaigns.launch("A1", lab_campaigns.settings(dict(host=HOST, processes=[2,1,1,2,1])), identity=BUILD)
        with TemporaryDirectory() as root, patch.object(runner, "RUNS", Path(root)/"studio"), patch.object(
                lan_session, "route_ip", return_value="127.0.0.1"):
            session = lan_session.Session.prepare(row)
            try:
                link = StudioLink(dict(host="127.0.0.1", port=session.state["port"], session=session.id,
                                       slot="server", ticket=session.peers["server"]))
                with self.assertRaisesRegex(ValueError, "incompatibles"):
                    link.request("plan", identity=BUILD | {"wire": 1})
                plan = link.request("plan", identity=BUILD)
                self.assertEqual(link.request("decision")["decision"], "wait")
                with self.assertRaisesRegex(ValueError, "preflight"):
                    session.decide("start")
                m = RunManifest.parse(plan["manifest"])
                self.assertEqual(m.digest, plan["digest"])
                for key, budget in runner.LOAD.items():
                    self.assertAlmostEqual(sum(p.load()[key] for p in m.generators), budget)
                self.assertEqual(sum(p.clients for p in m.generators), m.n)
                self.assertEqual(m.n, 1000)
                gate = CampaignGate(m.session, m.n, m.v, m.i, 5, 6, 8888, None, managed=plan)
                prepared = []
                for number, (slot, (clients, processes)) in enumerate(plan["allocations"].items(), 1):
                    ip, ticket = f"192.168.1.{number}", session.peers[slot]
                    payload = dict(slot=slot, clients=clients, processes=processes)
                    response = gate.join(ip, ticket, payload)
                    self.assertEqual(response["pc"], slot)
                    prepared.append((ip, ticket, payload))
                self.assertIsNone(gate.claim_start())
                for ip, ticket, payload in prepared:
                    gate.join(ip, ticket, payload | {"digest": m.digest})
                    session.status(payload["slot"], dict(state="Preparado", preflight={"ok": True}))
                session.status("server", dict(state="Conectado", control=gate.status(), preflight={"ok": True}))
                self.assertTrue(session.start_allowed())
                session.decide("start")
                self.assertEqual(link.request("decision")["decision"], "start")
                self.assertEqual(gate.claim_start().digest, m.digest)
                self.assertEqual(len({p.id for p in m.generators}), len(m.generators))
                with self.assertRaisesRegex(ValueError, "ya está conectado"):
                    gate.join("192.168.1.51", session.peers["PC5"], prepared[-1][-1])
                session.decide("cancel")
                self.assertEqual(link.request("decision")["decision"], "cancel")
            finally:
                session.close()


if __name__ == "__main__":
    unittest.main()
