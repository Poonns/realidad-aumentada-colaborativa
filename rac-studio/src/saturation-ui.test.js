import assert from "node:assert/strict";
import { test } from "node:test";
import { saturationPoints, saturationRow } from "./saturation-ui.js";

test("una serie de saturación conserva las filas sin medición y separa recursos distintos", () => {
  const profile = { v: 50, i: 5, workers: 6, generators: 2 };
  const rows = [
    { ...profile, experiment: "saturation", n: 500, classification: "inconclusa", expiry_percent_started: null },
    { ...profile, experiment: "saturation", n: 200, classification: "superada", expiry_percent_started: 0 },
    { ...profile, experiment: "saturation", n: 300, classification: "no superada", expiry_percent_started: 9 },
    { ...profile, generators: 4, experiment: "saturation", n: 350 },
    { ...profile, experiment: "certification", n: 100 },
  ];
  assert.deepEqual(saturationPoints(rows, profile).map(({ n }) => n), [200, 300, 500]);
});


test("la tabla conserva las dos bases porcentuales y las lecturas reales sin clasificar", () => {
  const row = saturationRow({ n: 100, iterations_expected: 500, iterations_started: 400, complete: 200, expired: 100,
    expiry_percent_started: 25, integrity: 40, iterations_unresolved: 100,
    classification: "no superada", reason: "integridad inferior al 99 %", outcome: "interrumpida",
    rtt_mean_ms: 2150, rtt_p95_ms: 2900, rtt_p99_ms: 3000, positions_per_s: 56,
    server_cpu_data_percent: 90, server_rss_kib: 1024, server_udp_drops: 0,
    generator_cpu_data_percent_sum: 112, generator_rss_kib_sum: 2048, generator_udp_drops: 7 });
  assert.deepEqual(row.slice(0, 6), ["100", "500", "400", "200 · 50 %", "100 · 25 %", "40 %"]);
  assert.equal(row[7], "56");
  assert.match(row[8], /CPU DATA 90 %\nRSS pico 1 · UDP 0/);
  assert.match(row[9], /CPU DATA 112 %\nSuma picos RSS 2 · UDP 7/);
  assert.equal(row[10], "Faltan resultados.\n100 iniciadas sin desenlace.");
});

test("las lecturas parciales no reciben un porcentaje global ni un cero inventado", () => {
  const row = saturationRow({ n: 100, generators: 2, iterations_expected: 500, outcome: "interrumpida",
    partial_iterations: { generators: 1, started: 10, complete: 2, expired: 3 } });
  assert.deepEqual(row.slice(0, 6), ["100", "500", "—", "—", "—", "—"]);
  assert.match(row[10], /Faltan resultados.*\nLecturas disponibles \(1\/2 generadores\).*expiradas 3/);
});

test("el mensaje del cien por cien exige resolución y cierre válidos", () => {
  const data = { n: 100, iterations_expected: 500, iterations_started: 200, complete: 0, expired: 200,
    expiry_percent_started: 100, integrity: 0, iterations_unresolved: 0,
    administrative_close: true, outcome: "cierre válido", strict: false };
  assert.equal(saturationRow(data)[10], "100 % de iteraciones expiradas");
  const interrupted = { ...data, outcome: "interrumpida" };
  assert.equal(saturationRow(interrupted)[10], "Faltan resultados.");
  const rounded = { ...data, expired: 4999999, iterations_started: 5000000, expiry_percent_started: 99.99998 };
  assert.match(saturationRow(rounded)[4], /<100 %/);
  assert.notEqual(saturationRow(rounded)[10], "100 % de iteraciones expiradas");
});
