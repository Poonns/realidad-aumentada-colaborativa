import assert from "node:assert/strict";
import { test } from "node:test";
import { RecordedTimeline } from "./replay.js";
import { activityBudget, activityStrength, MAX_CLIENT_HALOS } from "./visual-activity.js";

const position = (client, iteration, at, coords) => ({
  client, group: 1, iteration, coords, generated_ns: 1e9 + at, end_ns: 1e9 + at + 5e6, state: "completa",
});

function samples(timeline, time, seconds, limit) {
  const rows = [];
  timeline.visitPositionActivity(time, seconds, limit, (client, group, age, moves) => rows.push({client, group, age, moves}));
  return rows;
}

test("un halo de replay exige una confirmación registrada y un desplazamiento individual", () => {
  const model = new RecordedTimeline([
    position(1, 1, 0, [10, 20, 0]),
    position(2, 1, 10_000_000, [0, 0, 0]),
    position(3, 1, 40_000_000, [10, 20, 0]),
  ], { timed: true, events: [
    { phase: "generate", at_ns: 1_016_000_000, kind: "ACK", origin: 3, target: 1, iteration: 1 },
  ] });
  assert.deepEqual(samples(model, -0.001, 0.1, 10), []);
  assert.deepEqual(samples(model, 0.02, 0.1, 10).map(({client, moves}) => [client, moves]), [[2, false], [1, true]]);
  assert.equal(samples(model, 0.04, 0.1, 10)[0].client, 2);
  assert.equal(samples(model, 0.045, 0.1, 10)[0].client, 3);
  assert.deepEqual(samples(model, 0.15, 0.1, 10), []);
});

test("los efectos son deterministas al retroceder y no modifican los parches de posición", () => {
  const rows = Array.from({length: 50}, (_, index) => position(index+1, 1, index * 1e6, [10,20,0]));
  const model = new RecordedTimeline([...rows]);
  const plain = new RecordedTimeline([...rows]);
  const at = 0.03;
  const expected = samples(model, at, 0.05, 4);
  assert.ok(expected.length <= 4);
  assert.equal(expected[0].client, 26);
  model.seek(0.049);
  samples(model, 0.049, 0.05, 4);
  model.seek(at);
  assert.deepEqual(samples(model, at, 0.05, 4), expected);
  const a = model.seek(0);
  plain.seek(0.049);
  plain.seek(at);
  const b = plain.seek(0);
  assert.deepEqual(Array.from(a.ids.subarray(0, a.count)), Array.from(b.ids.subarray(0, b.count)));
  assert.deepEqual(Array.from(a.offsets.subarray(0, a.count * 3)), Array.from(b.offsets.subarray(0, b.count * 3)));
});

test("la luz decae y el presupuesto gráfico se reduce en escenas grandes o calidad ligera", () => {
  assert.equal(activityStrength(-0.001, 0.28), 0);
  assert.equal(activityStrength(0, 0.28), 1);
  assert.equal(activityStrength(0.14, 0.28), 0.25);
  assert.equal(activityStrength(0.28, 0.28), 0);
  assert.equal(activityBudget(50_000, false).halos, MAX_CLIENT_HALOS);
  assert.ok(activityBudget(250_000, false).halos < MAX_CLIENT_HALOS);
  assert.ok(activityBudget(250_000, true).samples < activityBudget(250_000, false).samples);
});
