import assert from "node:assert/strict";
import { test } from "node:test";
import { demoOrigins, resolveOrigins, writeOriginColors } from "./origins.js";
import { parseRun, projectReport } from "./reports.js";

const labels = ({ families }) => families.map(({ label }) => label);

test("mezcla hasta cinco familias dentro de los mismos grupos en la demo", () => {
  for (const pcs of [2, 4, 5]) {
    const palette = demoOrigins(1000, pcs);
    assert.deepEqual(labels(palette), Array.from({ length: pcs }, (_, index) => `PC${index + 1}`));
    assert.equal(new Set(palette.slots.slice(0, 50)).size, pcs);
    assert.deepEqual(palette.slots, demoOrigins(1000, pcs).slots);
  }
});

test("respeta rutas oficiales, combina procesos del mismo PC y deja dudas en neutro", () => {
  const palette = resolveOrigins(8, {
    routes: [{ id: "pc4-p2", clients: [1, 5] }, { id: "pc1-p2", clients: [5] }],
    generators: [{ id: "pc1-p1", clients: [1, 2, 3, 5, 6, 9] },
      { id: "pc1-p2", clients: [2] }, { id: "pc4-p1", clients: [3, 4] }, { id: "pc5-p1", clients: [7] }],
  });
  assert.deepEqual([...palette.slots], [4, 1, 0, 4, 0, 1, 5, 0]);
  assert.deepEqual(labels(palette), ["PC1", "PC4", "PC5"]);
  const colors = new Uint8Array(24);
  writeOriginColors(colors, palette);
  assert.deepEqual([...colors.slice(0, 3)], palette.families[1].rgb);
  assert.deepEqual(colors.slice(6, 9), colors.slice(21, 24));
  assert.deepEqual(labels(resolveOrigins(8)), []);
});

test("la importación de informes usa identidades observadas y descarta rutas ajenas", () => {
  const config = { session: "test", n: 100, v: 50, i: 5 };
  const report = (name, data) => projectReport(name, { ...config, ...data });
  const run = parseRun([
    report("manifest.json", { generators: [{ id: "pc1-p1", clients: 50 }, { id: "pc4-p1", clients: 50 }] }),
    report("server.json", { distributed: { endpoints: [{ generator: "pc4-p1", id: 2 },
      { generator: "pc2-p1", id: 3 }], manifest_sha256: "digest" } }),
    report("generator.json", { generator: "pc1-p1", manifest_sha256: "digest", n_local: 50,
      endpoints: [{ id: 1 }], expired_positions: [{ client: 4, iteration: 2, missing_acks: 1 }] }),
  ]);
  assert.deepEqual(labels(run.origins), ["PC1", "PC4"]);
  assert.deepEqual([...run.origins.slots.slice(0, 5)], [1, 4, 0, 1, 0]);
  assert.deepEqual(run.rows.map(({ client, iteration, missing }) => [client, iteration, missing]), [[4, 2, 1]]);
});

test("los generadores Compose locales representan un solo equipo físico", () => {
  const palette = resolveOrigins(2, { routes: [{ id: "g1", clients: [1] }, { id: "g2", clients: [2] }] });
  assert.deepEqual(labels(palette), ["PC1"]);
  assert.deepEqual([...palette.slots], [1, 1]);
});
