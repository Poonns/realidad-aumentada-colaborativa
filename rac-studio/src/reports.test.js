import assert from "node:assert/strict";
import { test } from "node:test";
import { makeLayout } from "./galaxy.js";
import { inspectionVertices, selectExpiration } from "./inspection.js";
import { decodeExpiry, parseRun, projectReport } from "./reports.js";

const config = { session: "lan-test", n: 130000, v: 50, i: 5 };
const project = (name, fields) => projectReport(name, { ...config, ...fields });

test("interpreta una expiración con la máscara hexadecimal del informe", () => {
  const row = decodeExpiry({ client: 17149, iteration: 3, missing_ack_mask: "0x10000000000",
    received_acks: 48, missing_acks: 1 }, config);
  assert.deepEqual(row, {
    client: 17149, iteration: 3, group: 343, missing: 1, received: 48, pendingIds: [17141],
  });
});

test("respeta los límites de grupo y los bits altos de V=100", () => {
  const mask = "0x" + ((1n << 99n) | (1n << 65n) | 2n).toString(16);
  const decode = (client, value) => decodeExpiry(
    { client, iteration: 5, missing_ack_mask: value }, { ...config, v: 100 },
  );
  assert.deepEqual(decode(101, mask).pendingIds, [102, 166, 200]);
  assert.equal(decode(101, mask).group, 2);
  assert.deepEqual(decode(100, "0x1").pendingIds, [1]);
  assert.equal(decode(100, "0x1").group, 1);
});

test("preserva la identidad cuando la máscara está ausente o es incoherente", () => {
  for (const mask of [undefined, "0x0", "0x1", "0x4000000000000", "mal", "0x6"]) {
    const row = decodeExpiry({
      client: 1, iteration: 4, missing_ack_mask: mask, missing_acks: 1,
    }, config);
    assert.equal(row.group, 1);
    assert.equal(row.missing, 1);
    assert.equal(row.pendingIds, null);
  }
  assert.throws(() => decodeExpiry({ client: 130001, iteration: 1 }, config), /fuera/);
  assert.throws(() => decodeExpiry({ client: 1, iteration: 6 }, config), /fuera/);
});

test("acerca el grupo correcto y marca solo emisor y pendientes", () => {
  const row = decodeExpiry({ client: 6800, iteration: 5, missing_ack_mask: "0x200" }, config);
  const calls = [];
  const scene = {
    highlightExpiration: (client, pendingIds) => calls.push(["highlights", client, pendingIds]),
    focus: (groupIndex) => calls.push(["focus", groupIndex]),
  };
  assert.equal(selectExpiration(scene, row), true);
  assert.deepEqual(calls, [["highlights", 6800, [6760]], ["focus", 135]]);
  assert.equal(selectExpiration(scene, { ...row, group: null }), false);
  const layout = makeLayout(config.n, config.v);
  const positions = inspectionVertices(layout, [row.client, ...row.pendingIds]);
  assert.deepEqual(positions, new Float32Array([
    ...layout.clients.subarray((6800 - 1) * 4, (6800 - 1) * 4 + 3),
    ...layout.clients.subarray((6760 - 1) * 4, (6760 - 1) * 4 + 3),
  ]));
});

test("combina el total global del snapshot con detalle de solo un generador", () => {
  const run = parseRun([
    project("manifest.json", { generators: [{ id: "pc1", clients: 65000 }, { id: "pc4", clients: 65000 }] }),
    project("generator.json", { generator: "pc1", n_local: 65000, completed_iterations: 324999,
      expired_iterations: 1, expired_positions: [{ client: 6800, iteration: 5, missing_ack_mask: "0x200" }] }),
    project("snapshot.json", { upstream: { ...config,
      server: { complete: 649998, expired: 2, strict: false, administrative: true, final: true },
      global_data: { complete: 649998, expired: 2, campaign: true, final: true } } }),
  ]);
  assert.equal(run.summary.scope, "global");
  assert.equal(run.summary.source, "snapshot.json");
  assert.equal(run.summary.strict, false);
  assert.equal(run.summary.campaign, true);
  assert.equal(run.summary.completed, 649998);
  assert.equal(run.summary.expired, 2);
  assert.equal(run.rows.length, 1);
  assert.deepEqual(run.missingGenerators, ["pc4"]);
  assert.equal(run.completion, 649998 * 100 / 650000);
});

test("muestra un subtotal sin tomar la falta de un informe por cero expiraciones", () => {
  const run = parseRun([
    project("generator.json", { generator: "pc1", n_local: 65000, completed_iterations: 320000 }),
    project("snapshot.json", { local: { assigned: 65000, complete: 320000, expired: 200 } }),
  ]);
  assert.equal(run.summary.scope, "parcial");
  assert.equal(run.summary.expected, 325000);
  assert.equal(run.summary.expired, null);
  assert.equal(run.rows.length, 0);
  assert.equal(run.expectedGenerators, null);
  const legacy = parseRun([project("server.json", { completed_iterations: 650000, simulation_complete: true })]);
  assert.equal(legacy.summary.expired, 0);
  assert.equal(legacy.completion, 100);
});

test("rechaza mezclar sesiones y no duplica el mismo informe de generador", () => {
  const generator = project("generator.json", { generator: "pc1", n_local: 65000, completed_iterations: 325000 });
  assert.equal(parseRun([generator, generator]).summary.completed, 325000);
  assert.throws(() => parseRun([generator, project("server.json", { session: "otra-sesion" })]), /session/);
});

test("un manifiesto solo aporta configuración, sin recuentos de generador", () => {
  const run = parseRun([project("manifest.json", { generators: [{ id: "a", clients: 130000 }] })]);
  assert.equal(run.n, 130000);
  assert.equal(run.summary.source, null);
  assert.equal(run.summary.completed, null);
  assert.equal(run.summary.expired, null);
  assert.equal(run.completion, null);
  assert.deepEqual(run.missingGenerators, ["a"]);
});
