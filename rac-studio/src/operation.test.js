import assert from "node:assert/strict";
import { test } from "node:test";
import { iterationSnapshot, operationEvidence } from "./operation.js";
import { RecordedTimeline } from "./replay.js";

const pos = {
  client: 1, group: 1, iteration: 1, coords: [10, 20, 0],
  state: "expirada", missing_ack_mask: "0x2",
  generated_ns: 1e9, sent_ns: 1.001e9, timeout_ns: 3.501e9, retry_ns: 3.52e9, end_ns: 6.002e9,
};
const observation = (phase, at, process, overrides) => ({
  process, at_ns: at, phase, kind: "ACK", origin: 2, target: 1, iteration: 1, comparable: true, ...overrides,
});

test("un ACK generado y recibido en servidor no acredita su llegada al emisor", () => {
  const datagram = { id: 7, members: 4, bytes: 745 };
  const trace = { timed: true, events: [
    observation("generate", 1.008e9, "g2"),
    observation("decode", 1.009e9, "server/W0", { datagram }),
    observation("receive", 1.009e9, "server/W0"),
    observation("offer", 1.011e9, "server/W0"),
    observation("accept", 1.015e9, "g1", { origin: 3 }),
    observation("accept", 1.016e9, "g1", { origin: 2, iteration: 2 }),
    observation("offer", 1.017e9, "server/W1", { target: 3 }),
  ] };
  const view = operationEvidence(pos, { n: 3, v: 3 }, trace);
  assert.deepEqual(view.pending, [2]);
  assert.equal(view.deadline, 6.001e9);
  assert.equal(view.end, pos.end_ns);
  assert.deepEqual([...view.neighbors.get(2)], ["generateAck", "serverAck", "forwardAck"]);
  assert.deepEqual([...view.neighbors.get(3)], ["accept", "originAck"]);
  assert.strictEqual(view.entries.find((entry) => entry.event?.phase === "decode").event.datagram, datagram);
  assert.deepEqual(view.times, [1e9, 1.001e9, 1.008e9, 1.009e9, 1.011e9, 1.015e9, 3.501e9, 3.52e9, 6.002e9]);
  assert.equal(view.partial, true);
});

test("solo salen estelas observadas de la operación elegida, también al retroceder", () => {
  const other = { ...pos, client: 3, state: "completa", sent_ns: 1.002e9, retry_ns: null };
  const timeline = new RecordedTimeline([pos, other]);
  const trace = { timed: true, events: [
    observation("generate", 1.008e9, "g2"),
    observation("decode", 1.009e9, "g1"),
    observation("offer", 1.012e9, "server/W0", { target: 3 }),
  ] };
  timeline.setTrace(trace, pos);
  assert.equal(timeline.recentLegs(0.002).length, 1);
  assert.equal(timeline.recentLegs(0.007).filter((leg) => leg.kind === "ACK").length, 0);
  assert.equal(timeline.recentLegs(0.008).filter((leg) => leg.kind === "ACK").length, 1);
  assert.ok(timeline.recentLegs(0.012).every((leg) => leg.clientId === 1));
  assert.equal(timeline.recentLegs(0.007).filter((leg) => leg.kind === "ACK").length, 0);
  assert.deepEqual(timeline.recentLegs(2.520).map((leg) => leg.at), [2.52]);
  timeline.setTrace(null);
  assert.equal(timeline.recentLegs(0.002).length, 2);
});

test("el inspector distingue acuses observados del resultado final y revierte vecinos pendientes", () => {
  const run = { n: 3, v: 3 };
  const evidence = operationEvidence(pos, run, { timed: true, events: [
    observation("accept", 1.021e9, "g1", { origin: 3 }),
    observation("accept", 1.022e9, "g1", { origin: 3 }),
  ] });
  assert.equal(iterationSnapshot(null, pos.end_ns, run).state, "Sin registro");
  assert.equal(iterationSnapshot(pos, 0, run).state, "No iniciada");
  assert.equal(iterationSnapshot(pos, pos.generated_ns, run).state, "POSICION generada");
  assert.equal(iterationSnapshot(pos, pos.sent_ns, run).state, "Enviada");
  assert.equal(iterationSnapshot(pos, pos.sent_ns + 1, run).received, null);
  assert.deepEqual(iterationSnapshot(pos, pos.end_ns, run, evidence), {
    state: "Expirada", expected: 2, received: 1, partialCount: false, pending: [2], rtt: null, retries: 1,
  });
  const previous = iterationSnapshot(pos, pos.end_ns - 1, run, evidence);
  assert.equal(previous.pending, null);
  assert.equal(previous.received, 1);
  assert.equal(previous.partialCount, true);
});

test("una recepción respalda un tramo sin inventar su envío ni las recepciones que faltan", () => {
  const timeline = new RecordedTimeline([pos], { timed: true, events: [
    { ...observation("receive", 1.012e9, "g2"), kind: "POSICION", origin: 1, target: 2 },
    observation("decode", 1.018e9, "g1"),
    observation("accept", 1.019e9, "g1"),
    observation("receive", 1.022e9, "server/W2", { comparable: false }),
  ] });
  const legs = timeline.recentLegs(.025);
  assert.deepEqual(legs.filter((leg) => leg.observed === "receive").map(({ from, to, at }) => [from, to, at]),
    [[0, 2, .012], [0, 1, .019]]);
});

test("una traza completa enlaza todos los vecinos y los duplicados nunca aumentan los ACK acreditados", () => {
  const operation = { ...pos, state: "completa", end_ns: 1.020e9, rtt_ms: 19 };
  const topology = { n: 3, v: 3, i: 2, session: "s" };
  const serverPos = { kind: "POSICION", phase: "receive", at_ns: 1.002e9, origin: 1,
    process: "server/W0", iteration: 1, comparable: true };
  const events = [serverPos];
  for (const neighbor of [3, 2]) {
    const offer = { ...serverPos, target: neighbor, phase: "offer" };
    events.push(offer, { ...offer, phase: "receive", process: "g2" });
    events.push(observation("receive", 1.010e9, "server/W0", { origin: neighbor }),
      observation("generate", 1.009e9, "g2", { origin: neighbor }),
      observation("offer", 1.011e9, "server/W0", { origin: neighbor }),
      observation("duplicate", 1.021e9, "g1", { origin: neighbor }),
      observation("accept", 1.020e9, "g1", { origin: neighbor }));
  }
  const exact = operationEvidence(operation, topology, { session: "s", timed: true, events });
  assert.equal(exact.partial, false);
  assert.deepEqual([exact.accredited, exact.observedAccepted, exact.accreditedWithoutTrace], [2, 2, 0]);
  assert.equal(iterationSnapshot(operation, operation.end_ns - 1, topology, exact).state, "Esperando ACK");
  assert.equal(iterationSnapshot(operation, operation.end_ns, topology, exact).state, "Completada");
  const partial = operationEvidence(operation, topology, { session: "s", timed: true, events: events.slice(0, -1) });
  assert.equal(partial.partial, true);
  assert.deepEqual([partial.accredited, partial.observedAccepted, partial.accreditedWithoutTrace], [2, 1, 1]);
  const foreign = operationEvidence(operation, topology, { session: "otra", timed: true, events });
  assert.equal(foreign.observedAccepted, 0);
});
