import assert from "node:assert/strict";
import { test } from "node:test";
import { ACK, DemoTraffic, FLIGHT_SECONDS, POSITION, SERVER, groupOf, sampleExchange, validLeg } from "./traffic.js";

test("una POSICION y cada ACK pasan por el servidor en el orden correcto", () => {
  const legs = sampleExchange(1, 52, [66, 87, 100], 3);
  assert.equal(legs.length, 10);
  assert.deepEqual(legs[0], { at: 1, kind: POSITION, from: 52, to: SERVER, clientId: 52, iteration: 3 });
  for (const leg of legs) assert.ok(validLeg(leg, 1000, 50));
  const acknowledgments = legs.filter((leg) => leg.kind === ACK && leg.from === SERVER);
  [66, 87, 100].forEach((neighbor, index) => {
    const forward = legs.find((leg) => leg.kind === POSITION && leg.to === neighbor);
    const ack = legs.find((leg) => leg.kind === ACK && leg.from === neighbor);
    const returned = acknowledgments[index];
    assert.ok(forward.at >= legs[0].at + FLIGHT_SECONDS[POSITION]);
    assert.ok(ack.at >= forward.at + FLIGHT_SECONDS[POSITION]);
    assert.ok(returned.at >= ack.at + FLIGHT_SECONDS[ACK]);
    assert.equal(returned.to, 52);
    assert.equal(returned.iteration, 3);
  });
});

test("se rechazan enlaces directos, cruces entre grupos y ACK mal encaminados", () => {
  const original = sampleExchange(0, 100, [99], 1);
  const [sent, routed, ack, returned] = original;
  const invalid = [
    { ...sent, to: 99 }, { ...routed, to: 101 }, { ...routed, to: 100 },
    { ...ack, from: 100 }, { ...returned, to: 99 }, { ...ack, at: NaN },
    { ...routed, to: 1100 }, { ...sent, iteration: 0 },
  ];
  for (const leg of invalid) assert.equal(validLeg(leg, 1000, 100), false);
});

test("la fuente entrega solo eventos vencidos y puede concentrarlos en el grupo enfocado", () => {
  const count = 250000;
  const size = 100;
  const selected = 2499;
  const demo = new DemoTraffic(count, size);
  const events = [];
  demo.focus = selected;
  demo.advance(0.10, (leg) => events.push(leg));
  assert.equal(events.length, 0);
  for (let time = 0.2; time <= 6; time += 0.06) {
    demo.advance(time, (leg) => {
      assert.ok(leg.at <= time);
      if (events.length) assert.ok(leg.at >= events.at(-1).at);
      events.push(leg);
    });
  }
  assert.ok(events.some((leg) => leg.kind === POSITION));
  assert.ok(events.some((leg) => leg.kind === ACK));
  for (const event of events) {
    assert.ok(validLeg(event, count, size));
    assert.equal(groupOf(event.clientId, size), selected);
  }
});

test("las cuatro direcciones UDP usan los mismos extremos que el buffer de nodos", async () => {
  const { writeLegEndpoints } = await import("./traffic.js");
  const positions = new Float32Array([3, 8, 2, 0, 7, -3, 1, 0]);
  const buffer = new Float32Array(6);
  for (const [from, to, expected] of [
    [1, 0, [3, 8, 2, 0, 0, 0]], [0, 2, [0, 0, 0, 7, -3, 1]],
    [2, 0, [7, -3, 1, 0, 0, 0]], [0, 1, [0, 0, 0, 3, 8, 2]],
  ]) {
    writeLegEndpoints(buffer, 0, { from, to }, positions, 4);
    assert.deepEqual([...buffer], expected);
  }
});

test("los ACK de regreso se separan por vecino sin alterar sus extremos ni su tiempo", async () => {
  const { ackReturnSpread } = await import("./traffic.js");
  const leg = { kind: "ACK", from: 0, to: 1, clientId: 1, neighbor: 2, at: 0.1 };
  const last = { ...leg, neighbor: 50 };
  assert.ok(ackReturnSpread(leg, 50) < 0);
  assert.ok(ackReturnSpread(last, 50) > 0);
  assert.equal(ackReturnSpread({ ...leg, from: 2, to: 0 }, 50), 0);
  assert.deepEqual([leg.from, leg.to, leg.at], [0, 1, .1]);
});
