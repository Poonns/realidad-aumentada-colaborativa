import assert from "node:assert/strict";
import { test } from "node:test";
import { liveProgress, registrationRows, resultGraphs } from "./result.js";

test("el progreso local distingue lo observado de los procesos todavía sin informe", () => {
  const state = { request: { n: 100, i: 5, generators: 2 }, processes: [] };
  assert.equal(liveProgress(state).registered, null);
  assert.equal(liveProgress(state).integrity, null);
  state.processes.push({ registered: 50, started: 50, complete: 98, expired: 2 });
  const progress = liveProgress(state);
  assert.equal(progress.ratio, 0.2);
  assert.equal(progress.integrity, 98);
  assert.equal(progress.partial, true);
});

test("las gráficas representan una sola ejecución y omiten lecturas ausentes sin perder ceros", () => {
  const charts = resultGraphs({ complete: 99, expired: 1, acks_unique: 4900, acks_expected: 4900,
    server_udp_drops: 0, generator_udp_drops: null, server_rss_kib: 4096 });
  assert.equal(charts.some(({ title }) => title === "RTT"), false);
  assert.deepEqual(charts.find(({ title }) => title === "ACK únicos").values, [["Recibidos", 4900], ["Pendientes", 0]]);
  assert.deepEqual(charts.find(({ title }) => title === "Descartes UDP").values, [["Servidor", 0]]);
  assert.deepEqual(charts.find(({ title }) => title === "Memoria pico").values, [["Servidor", 4]]);
});

test("REGISTRO muestra esperados, registrados, pendientes, %, ritmo y tiempo sin plazo global", () => {
  const view = registrationRows({ expected: 250000, confirmed: 100000, assigned: 120000, pending: 150000,
    unassigned: 130000, percent: 40, rate_per_s: 1995.44, rate_scope: "actual", elapsed_s: 452.9,
    complete: false, stalled: false, global_timeout_seconds: null, global_timeout_disabled: true, notice: null });
  const rows = Object.fromEntries(view.rows);
  assert.equal(rows["Clientes esperados"], "250.000");
  assert.equal(rows["Clientes registrados"], "100.000");
  assert.equal(rows["Clientes pendientes"], "150.000 (130.000 sin asignar)");
  assert.equal(rows["Completado"], "40 %");
  assert.equal(rows["Velocidad de registro"], "1.995,4 clientes/s");
  assert.equal(rows["Tiempo de REGISTRO"], "7 min 32 s");
  assert.equal(rows["Plazo global"], "Desactivado");
  assert.equal(view.notice, null);
});

test("un REGISTRO estancado se avisa sin decidir por el usuario", () => {
  const notice = "REGISTRO sin progreso desde hace 45 s: 10 clientes pendientes. La simulación no se cancelará automáticamente";
  const view = registrationRows({ expected: 100, confirmed: 90, pending: 10, percent: 90, rate_per_s: 0,
    elapsed_s: 400, stalled: true, notice, global_timeout_disabled: true });
  assert.equal(view.stalled, true);
  assert.equal(view.notice, notice);
  assert.deepEqual(registrationRows(null), { rows: [], notice: null, stalled: false, complete: false });
});
