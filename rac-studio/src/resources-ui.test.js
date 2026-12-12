import assert from "node:assert/strict";
import { test } from "node:test";
import { chartSegments } from "./resources-ui.js";

test("la gráfica conserva huecos de medición y ceros reales", () => {
  assert.deepEqual(chartSegments([[0, 0], [1, 75], [2, null], [4, 25], [5, null]]),
    [[[0, 0], [1, 75]], [[4, 25]]]);
});
