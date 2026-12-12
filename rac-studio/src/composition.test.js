import assert from "node:assert/strict";
import { test } from "node:test";
import { groupFraming } from "./composition.js";
import { ACK, METRICS, POSITION, trailStyle } from "./traffic.js";

test("el encuadre lateral reserva espacio para el servidor y los vecinos", () => {
  for (const size of [25, 50, 100]) {
    for (const separation of [8, 24, 49]) {
      for (const aspect of [0.6, 1, 1.8, 2.4]) {
        const fov = 2 * Math.atan(0.384 * Math.max(1, 1.27 / aspect));
        const radius = 3.2;
        const { scale, center, distance } = groupFraming(separation, radius, size, fov, aspect);
        const extent = scale * radius;
        const sx = distance * Math.tan(fov / 2) * aspect;
        assert.ok(center * separation / sx < 0.85, "el servidor cabe con margen");
        const near = (distance - extent) * Math.tan(fov / 2) * aspect;
        assert.ok(((1 - center) * separation + extent) / near <= 0.881);
        assert.ok(extent / ((distance - extent) * Math.tan(fov / 2)) <= 0.771);
      }
    }
  }
});

test("hay un estilo por cada sentido del protocolo y otro para MÉTRICAS", () => {
  const events = [
    { kind: POSITION, from: 7 }, { kind: POSITION, from: 0 },
    { kind: ACK, from: 8 }, { kind: ACK, from: 0 }, { kind: METRICS, from: 7 },
  ];
  assert.deepEqual(events.map(trailStyle), [0, 1, 2, 3, 4]);
});
