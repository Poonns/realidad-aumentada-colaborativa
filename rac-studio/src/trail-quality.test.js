import assert from "node:assert/strict";
import { test } from "node:test";
import { INITIAL_TRAILS, TRAIL_LEVELS, TrailQuality } from "./trail-quality.js";

function window(controller, frame, drawn, demand) {
  let elapsed = 0;
  while (elapsed < 2000) {
    elapsed += frame;
    controller.frame(frame, drawn, demand);
  }
}

test("la subida necesita demanda real y varias ventanas de margen a la frecuencia observada", () => {
  const controller = new TrailQuality();
  window(controller, 8.34, 0, false);
  for (let i = 0; i < 4; i++) window(controller, 8.34, 200, false);
  assert.equal(controller.limit, INITIAL_TRAILS);
  for (let i = 0; i < 2; i++) window(controller, 8.34, 1000, true);
  assert.equal(controller.limit, INITIAL_TRAILS);
  window(controller, 8.34, 1000, true);
  assert.equal(controller.limit, TRAIL_LEVELS[TRAIL_LEVELS.indexOf(INITIAL_TRAILS) + 1]);
});

test("las caídas persistentes bajan el nivel y el enfriamiento impide subirlo inmediatamente", () => {
  const controller = new TrailQuality();
  window(controller, 8.34, 0, false);
  window(controller, 16.7, 1000, true);
  assert.equal(controller.limit, INITIAL_TRAILS);
  window(controller, 16.7, 1000, true);
  const lower = controller.limit;
  assert.ok(lower < INITIAL_TRAILS);
  for (let i = 0; i < 4; i++) window(controller, 8.34, 500, true);
  assert.equal(controller.limit, lower);
  for (let i = 0; i < 5; i++) window(controller, 8.34, 500, true);
  assert.equal(controller.limit, INITIAL_TRAILS);
});

test("el modo manual se conserva durante una caída y las pausas largas reinician la ventana automática", () => {
  const controller = new TrailQuality();
  controller.choice = "512";
  for (let i = 0; i < 5; i++) window(controller, 40, 512, true);
  assert.equal(controller.limit, 512);
  controller.choice = "auto";
  window(controller, 32, 500, true);
  controller.frame(2000, 500, true);
  window(controller, 32, 500, true);
  assert.equal(controller.limit, INITIAL_TRAILS);
});
