import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import runner
import storage
from core.runtime import write_json
from lan_import import gather
from memory_preflight import GIB, memory_plan
from monitor.gate import CampaignGate
from monitor.plan import make_plan, topology
from monitor.resources import FORMAT, cgroup_ancestors, mac_udp_drops
from resource_report import host_components, read_resources, server_components


class ResourceTests(unittest.TestCase):
    def test_heterogeneous_plan_matches_gate_and_preserves_budgets(self):
        row = runner.launch_config(dict(profile="replay", n=1500, v=50, i=5, scope="distribuido",
            host="192.168.1.20", workers=16, machines=4,
            teams=[{"processes": 1, "clients": 100}, {"processes": 2, "clients": 200},
                   {"processes": 4, "clients": 350}, {"processes": 8}]))
        plan = runner.distributed_plan(row)
        self.assertEqual([(p["clients"], p["processes"]) for p in plan["participants"]],
                         [(100, 1), (200, 2), (350, 4), (850, 8)])
        gate = CampaignGate("rac-0123456789ab", 1500, 50, 5, 4, 16, 8888, None)
        for j, part in enumerate(reversed(plan["participants"]), 2):
            gate.join(f"192.168.1.{j}", str(j) * 43, dict(clients=part["clients"], processes=part["processes"]))
        self.assertIsNone(gate.claim_start())
        self.assertEqual(len(gate.manifest.generators), 15)
        for setting, total in runner.LOAD.items():
            self.assertAlmostEqual(sum(g.load()[setting] for g in gate.manifest.generators), total)
            self.assertAlmostEqual(sum(child["load"][setting] for p in plan["participants"] for child in p["children"]), total)
        self.assertEqual(sum(p["sockets"] for p in plan["participants"]), 300 + 15)
        self.assertTrue(all(g.load()["position_window"] >= 1 for g in gate.manifest.generators))
        self.assertEqual(storage.session_id(gate.manifest.session), gate.manifest.session)
        self.assertIn("--resources", plan["participants"][0]["command"])
        with self.assertRaises(ValueError):
            runner.launch_config(dict(profile="replay", n=1500, scope="distribuido",
                host="192.168.1.20", machines=9, teams=[{"processes": 8}] * 9))

    def test_mac_memory_reads_native_tools_with_stable_locale_and_swap_units(self):
        import subprocess
        import benchmark

        def probe(argv, **kwargs):
            self.assertEqual(kwargs["env"]["LC_ALL"], "C")
            self.assertTrue(kwargs["check"])
            self.assertTrue(Path(argv[0]).is_absolute())
            output = ("/usr/sbin/sysctl", "vm.swapusage") == tuple(argv)
            return subprocess.CompletedProcess(argv, 0,
                "vm.swapusage: total = 2.00G used = 1.50G" if output
                else "System-wide memory free percentage: 40%")

        with patch.object(benchmark.sys, "platform", "darwin"), patch.object(benchmark.subprocess, "run", side_effect=probe):
            self.assertEqual(benchmark.host_memory(), {"swap_used_bytes": 3 * GIB // 2, "available_percent": 40})

    def test_preflight_reconstructs_rejection_and_separates_ports_and_fds(self):
        row = runner.config(dict(n=250050, v=50, i=5, generators=4))
        memory = memory_plan(row, 18 * GIB, 28232, total=19 * GIB)
        expected = 250050 * (102400 + memory["history_per_client_bytes"]) + 384 * 1024**2
        self.assertEqual(memory["estimated_bytes"], expected)
        self.assertEqual(memory["margin_bytes"], 17 * GIB - expected)
        self.assertEqual(memory["sockets_per_generator"], 12504)
        self.assertTrue(memory["port_budget_ok"] and memory["fd_budget_ok"])
        self.assertFalse(memory["port_reservation_verified"])
        self.assertLess(memory["margin_bytes"], 0)
        self.assertLess(memory["estimate"]["total_bytes"], expected)
        self.assertFalse(memory_plan(row, 18 * GIB, 12000)["port_budget_ok"])
        self.assertFalse(memory_plan(row, 18 * GIB, 28232, nofile=1000)["fd_budget_ok"])

    def test_server_process_worker_and_ram_measurements(self):
        server = dict(runtime_initial=dict(effective_cpus=4), runtime_final=dict(effective_cpus=4),
                      workers=[dict(worker=0, native_thread_id=33, socket_observed={"drops": 2})],
                      telemetry=dict(samples=[
                          dict(at=20., cpu_seconds=1., rss_kib=100, thread_cpu_percent={}),
                          dict(at=21., cpu_seconds=3., rss_kib=200, thread_cpu_percent={"33": 98},
                               worker_udp_drops={"0": 1}),
                          dict(at=23., cpu_seconds=5., rss_kib=300, thread_cpu_percent={"33": 50},
                               worker_udp_drops={"0": 2}),
                      ]))
        proc, worker = server_components(server)
        metrics = proc["metrics"]
        self.assertEqual(metrics["cpu_core_pct"]["peak"], 200)
        self.assertEqual(metrics["cpu_capacity_pct"]["peak"], 50)
        self.assertAlmostEqual(metrics["cpu_core_pct"]["mean"], 400 / 3)
        self.assertAlmostEqual(metrics["rss_bytes"]["mean"], 650 * 1024 / 3)
        self.assertEqual(worker["metrics"]["worker_core_pct"]["points"][1], (1., 98))
        self.assertEqual(worker["udp_drops"], 2)

    def test_host_samples_keep_unknowns_and_do_not_mix_cpu_allocations(self):
        report = {"started": 80., "period_s": 1., "logical_cpus": 4,
                  "processes": {"pc1-p1": {"assigned": 50}}, "udp": {"receive_buffer_drops": 9}}
        report["samples"] = [
            dict(at=t, host_cpu=dict(total_seconds=4*t, busy_seconds=3*t),
                 memory_total_bytes=1024, memory_available_bytes=512,
                 processes={"pc1-p1": dict(cpu_seconds=t, rss_bytes=100, effective_cores=cpus)})
            for t, cpus in [(80., 1), (81., 1), (82., 1), (83., 1), (90., 2), (91., 2)]]
        host, child = host_components(report)
        self.assertEqual(host["metrics"]["cpu_capacity_pct"]["mean"], 75)
        self.assertEqual(host["udp_drops"], 9)
        flat = child["metrics"]["cpu_capacity_pct"]
        self.assertIsNone(flat["mean"])
        self.assertIn((6.5, None), flat["points"])
        self.assertEqual(child["pressure"][0]["since_s"], 0.)

    def test_import_uses_current_manifest_and_preserves_independent_clocks(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            session = "rac-0123456789ab-aabbccdd"
            manifest = make_plan(100, 50, 5, session, {"PC1": (30, 1), "PC2": (70, 2)})
            server = root / "server"
            write_json(server / "manifest.json", manifest.document)
            write_json(server / "server.json", dict(session=session, n=100, v=50, i=5,
                       configured_workers=6, distributed=dict(manifest_sha256=manifest.digest)))
            PCs = []
            for pc, specs in topology(manifest).items():
                pc_dir = root / pc
                PCs.append(pc_dir)
                write_json(pc_dir / "manifest.json", manifest.document)
                write_json(pc_dir / "snapshot.json", dict(pc=pc, session=session, digest=manifest.digest,
                           local=dict(final=True), processes=[dict(id=g.id, final=True, exit_code=0) for g in specs]))
                start = 100 if pc == "PC1" else 10_000
                resource = dict(format=FORMAT, pc=pc, session=session, digest=manifest.digest,
                                started=start, samples=[dict(at=start, memory_total_bytes=512, memory_available_bytes=256)],
                                processes={g.id: dict(assigned=g.clients) for g in specs})
                write_json(pc_dir / "resources.json", resource)
                for g in specs:
                    write_json(pc_dir / g.id / "generator.json",
                               dict(session=session, generator=g.id, manifest_sha256=manifest.digest))
            job = root / session
            job.mkdir()
            gather(server, PCs, job / "reports")
            data = read_resources(job)
            self.assertFalse(data["shared_clock"])
            self.assertEqual([d["label"] for d in data["domains"]], ["Servidor Docker", "PC1", "PC2"])
            self.assertEqual(len(data["domains"][2]["components"]), 3)
            for domain in data["domains"][1:]:
                self.assertEqual(domain["components"][0]["metrics"]["host_used_bytes"]["points"], [(0, 256)])
            resource_path = PCs[0] / "resources.json"
            value = json.loads(resource_path.read_text())
            write_json(resource_path, dict(value, session="wrong"))
            with self.assertRaisesRegex(ValueError, "Recursos de PC1"):
                gather(server, PCs, job / "reject")

    def test_native_cgroup_lookup_and_mac_counter(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "proc/12").mkdir(parents=True)
            (root / "proc/12/cgroup").write_text("0::/group/team\n")
            (root / "sys/group/team").mkdir(parents=True)
            self.assertEqual(cgroup_ancestors(12, root/"proc", root/"sys"),
                             (root/"sys/group/team", root/"sys/group", root/"sys"))
        self.assertEqual(mac_udp_drops("udp:\n  5 dropped due to full socket buffers\n"), 5)
        self.assertIsNone(mac_udp_drops("udp:\n  8 with bad checksum\n"))
