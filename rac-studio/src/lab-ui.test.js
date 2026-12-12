import assert from "node:assert/strict";
import { test } from "node:test";
import { labPoints } from "./lab-ui.js";

test("las gráficas muestran cierres medidos, incluidos ceros, y separan N al comparar V", () => {
  const cases = [
    { suite: "B", results: ["real", "fault"] },
    { suite: "C", results: ["real", "larger"] },
  ];
  const results = [
    { session: "real", outcome: "cierre válido", n: 100_000, v: 50, positions_per_s: 2000, expiry_percent_started: 0 },
    { session: "fault", outcome: "interrumpida", n: 100_000, v: 50, expiry_percent_started: 100 },
    { session: "larger", outcome: "cierre válido", n: 200_000, v: 100, positions_per_s: 1300 },
  ];
  const catalog = { cases, results };
  assert.deepEqual(labPoints(catalog, 2, "B")[0].points, [{ x: 100_000, y: 0, id: "real" }]);
  assert.equal(labPoints(catalog, 5, "C").length, 2);
  assert.deepEqual(labPoints(catalog, 1, "B"), []);
});
