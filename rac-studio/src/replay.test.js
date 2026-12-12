import assert from "node:assert/strict";
import { test } from "node:test";
import { validLeg } from "./traffic.js";
import { comparisonClients } from "./replay-comparison.js";
import { POSITION_TRANSITION_SECONDS as TRANSITION, REPLAY_FADE_SECONDS, REPLAY_FLIGHT_SECONDS,
  RecordedTimeline, loadBinaryTimeline, replaySource, replayTimeScale } from "./replay.js";

const row = (client, iteration, generated_ns, fields = {}) => ({
  client, iteration, group: 1, coords: [10, 20, 0], state: "completa",
  generated_ns, sent_ns: generated_ns + 100_000, retry_ns: null, end_ns: generated_ns + 20_000_000, ...fields,
});

test("abre todas las posiciones comparables sin elegir generador", () => {
  const pc1 = { id: "pc1-p1", rows: 25 };
  const pc2 = { id: "pc2-p1", rows: 25 };
  assert.equal(replaySource({ aligned: true, sources: [pc1, pc2] }), "all");
  assert.equal(replaySource({ aligned: false, sources: [pc1, { ...pc2, rows: 0 }] }), pc1.id);
  assert.throws(() => replaySource({ aligned: false, sources: [pc1, pc2] }), /relojes correlacionados/);
  assert.throws(() => replaySource({ aligned: false, sources: [] }), /carece de posiciones/);
});

function apply(timeline, time, states) {
  const { ids, offsets, count } = timeline.seek(time);
  const changed = new Set();
  for (let slot = 0; slot < count; slot++) {
    assert.ok(!changed.has(ids[slot]), "un cliente solo se actualiza una vez por seek");
    changed.add(ids[slot]);
    states.set(ids[slot], Array.from(offsets.subarray(slot * 3, slot * 3 + 3)));
  }
  return changed;
}

test("cada cliente se mueve desde su confirmación individual aunque la traza de ACK falte", () => {
  const first = row(1, 1, 1e9, { end_ns: 1.03e9 });
  const second = row(2, 1, 1.008e9, { end_ns: 1.02e9 });
  const timeline = new RecordedTimeline([second, first]);
  const states = new Map();
  assert.deepEqual(apply(timeline, 0.019999999, states), new Set());
  assert.equal(timeline.clientAt(2, 0.007999999), null);
  assert.deepEqual(timeline.clientAt(2, 0.008).coords, second.coords);
  assert.deepEqual(apply(timeline, 0.02, states), new Set([2]));
  assert.deepEqual(states.get(2), [0, 0, 0]);
  assert.deepEqual(apply(timeline, 0.025, states), new Set([2]));
  assert.ok(states.get(2)[0] > 0);
  assert.deepEqual(apply(timeline, 0.03, states), new Set([1, 2]));
  assert.deepEqual(states.get(1), [0, 0, 0]);
  assert.ok(apply(timeline, 0.035, states).has(1));
  assert.ok(states.get(1)[0] > 0);
});

test("rebobinar restaura posiciones confirmadas y omite propuestas expiradas o pendientes", () => {
  const first = row(1, 1, 1e9, { end_ns: 1.002e9 });
  const operations = [first, row(2, 1, 1.001e9, { state: "pendiente", end_ns: null }),
    row(1, 2, 1.003e9, { state: "expirada", coords: [20, 40, 0], end_ns: 6.0031e9 }),
    row(1, 3, 6.004e9, { coords: [30, 60, 0], end_ns: 6.006e9 })];
  const timeline = new RecordedTimeline([...operations]);
  const states = new Map();
  assert.deepEqual(apply(timeline, 5.006, states), new Set([1]));
  const before = states.get(1);
  assert.ok(Math.abs(before[0] - .29) < 1e-5, "la expiración no altera la posición de partida");
  apply(timeline, 5.010, states);
  const expected = new Map(states);
  assert.deepEqual(apply(timeline, 5.010, states), new Set(), "pausado");
  apply(timeline, 0, states);
  assert.deepEqual(states.get(1), [0, 0, 0]);
  apply(timeline, 5.010, states);
  assert.deepEqual(states, expected);
  const direct = new Map();
  apply(new RecordedTimeline([...operations]), 5.010, direct);
  assert.deepEqual(states, direct);
});

test("enlaces exclusivamente de envíos registrados y de trazas de la misma operación", () => {
  const events = [
    { at_ns: 1.001e9, phase: "offer", process: "server/W0", kind: "ACK", target: 1, origin: 2, iteration: 1 },
    { at_ns: 1.002e9, phase: "offer", process: "server/W0", kind: "ACK", target: 1, origin: 2, iteration: 2 },
  ];
  const rows = [row(1, 1, 1e9, { sent_ns: null })];
  assert.deepEqual(new RecordedTimeline([...rows], { timed: false, events }).recentLegs(0.002), []);
  const observed = new RecordedTimeline([...rows], { timed: true, events });
  assert.deepEqual(observed.recentLegs(0), []);
  const ack = { at: 0.001, kind: "ACK", from: 0, to: 1, clientId: 1, neighbor: 2, iteration: 1 };
  assert.deepEqual(observed.recentLegs(0.002), [{ ...ack, serverObserved: true }]);
  assert.deepEqual(observed.recentLegs(0.140), []);
  observed.seek(0.020);
  observed.seek(0.002);
  assert.deepEqual(observed.recentLegs(0.002), [{ ...ack, serverObserved: true }]);
  assert.deepEqual(new RecordedTimeline([row(1, 1, 1e9)]).recentLegs(0.0001),
    [{ at: 0.0001, kind: "POSITION", from: 1, to: 0, clientId: 1, iteration: 1 }]);
});

test("conserva las expiraciones, los valores originales y los límites al buscar", () => {
  const timeline = new RecordedTimeline([row(1, 1, 1e9, {
    state: "expirada", rtt_ms: null, timeout_ns: 3.5e9, retry_ns: 3.6e9,
    end_ns: 6e9, missing_ack_mask: "0x20000000000",
  })]);
  assert.equal(timeline.duration, 5);
  assert.deepEqual([...timeline.expirations()], [0]);
  assert.equal(timeline.operation(0).missing_ack_mask, "0x20000000000");
  assert.equal(timeline.operation(0).timeout_ns, 3.5e9);
  assert.equal(timeline.clientAt(2, 5), null);
  assert.equal(timeline.recentLegs(2.6)[0].at, 2.6);
});


test("el lector binario conserva tiempos y máscara aunque cada fila cruce un bloque HTTP", async () => {
  const stride = 95;
  const bytes = new Uint8Array(2 * stride);
  const view = new DataView(bytes.buffer);
  for (let index = 0; index < 2; index++) {
    const offset = index * stride;
    view.setUint32(offset, index + 1, true);
    view.setUint32(offset + 4, 1, true);
    view.setUint32(offset + 8, 1, true);
    view.setUint8(offset + 12, 1 + index);
    view.setBigUint64(offset + 16, 1000n + BigInt(index), true);
    view.setBigUint64(offset + 48, 5000n, true);
    view.setFloat64(offset + 56, 10 + index, true);
  }
  bytes[stride + 88 + 6] = 1;
  const chunks = (length) => new ReadableStream({
    start(controller) {
      for (let start = 0; start < length; start += 7) controller.enqueue(bytes.subarray(start, Math.min(start + 7, length)));
      controller.close();
    },
  });
  const model = await loadBinaryTimeline(chunks(bytes.length), 2, 2, stride);
  assert.equal(model.indexOf(2, 1), 1);
  assert.equal(model.clientAt(2, 0), null);
  assert.equal(model.clientAt(2, 1e-9).generated_ns, 1001);
  assert.equal(model.operation(1).missing_ack_mask, "0x1000000000000");
  assert.deepEqual([...model.expirations()], [1]);
  assert.deepEqual(model.operation(1).coords, [11, 0, 0]);
  await assert.rejects(loadBinaryTimeline(chunks(bytes.length - 1), 2, 2, stride), /truncada/);
});


test("tres clientes de un mismo grupo pueden estar en I4, I3 e I2 al mismo tiempo", () => {
  const epoch = 1e9;
  const operations = [[0, 12, 25, 40], [5, 20, 45], [10, 35, 60]]
    .flatMap((times, client) => times.map((ms, index) => row(client + 1, index + 1, epoch + ms * 1e6, {
      coords: [10 * (index + 1), 20 * (index + 1), 0], end_ns: epoch + (ms + 3) * 1e6,
    })));
  const timeline = new RecordedTimeline(operations);
  const states = new Map();
  apply(timeline, 0.041, states);
  const before = states.get(1);
  assert.ok(!apply(timeline, 0.042, states).has(1));
  assert.equal(timeline.clientAt(1, 0.04).iteration, 4);
  assert.ok(apply(timeline, 0.043, states).has(1));
  assert.deepEqual(states.get(1), before, "la transición parte de la confirmación individual anterior");
  assert.ok(apply(timeline, 0.044, states).has(1));
  assert.notDeepEqual(states.get(1), before, "el siguiente cambio de coordenadas pertenece solo al cliente 1");

  const at = (time) => [1, 2, 3].map((id) => timeline.clientAt(id, time).iteration);
  apply(timeline, 0.046, states);
  assert.deepEqual(at(0.046), [4, 3, 2]);
  const forward = new Map(states);
  apply(timeline, 0.039, states);
  assert.deepEqual(at(0.039), [3, 2, 2]);
  apply(timeline, 0.046, states);
  assert.deepEqual(states, forward);
  assert.deepEqual(timeline.clientPositions(1).at(-1), { iteration: 4, time: 0.04, generatedNs: 1.04e9 });
  assert.deepEqual(timeline.clientPositions(4), []);
});

test("el comparador admite solo dos a cinco identidades distintas del mismo grupo", () => {
  assert.deepEqual(comparisonClients("35, 1 2, 3, 16", 100, 50), { group: 1, ids: [35, 1, 2, 3, 16] });
  assert.deepEqual(comparisonClients("51, 52", 100, 50), { group: 2, ids: [51, 52] });
  assert.throws(() => comparisonClients("50, 51", 100, 50), /mismo grupo/);
  for (const selection of ["1", "1,1", "2,0", "2,101", "2,2.5", "1,2,3,4,5,6"]) {
    assert.throws(() => comparisonClients(selection, 100, 50), RangeError);
  }
});

test("una expiración marca solo a su cliente desde end_ns y el retroceso elimina la marca", () => {
  const timeline = new RecordedTimeline([
    row(1, 1, 1e9, { state: "expirada", end_ns: 6e9 }),
    row(2, 1, 1e9, { state: "expirada", end_ns: 6.02e9 }),
    row(1, 2, 6.01e9, { state: "expirada", end_ns: 11.01e9 }),
    row(3, 1, 1.01e9, { state: "expirada", end_ns: null }),
  ]);
  assert.equal(timeline.expiredClientCount, 2);
  assert.equal(timeline.clientExpirations(1).length, 2);
  assert.equal(timeline.expiryChanges(4.999).ids.length, 0);
  const first = timeline.expiryChanges(5);
  assert.deepEqual([...first.ids], [1]);
  assert.equal(first.expired, true);
  assert.deepEqual([...timeline.expiryChanges(10.01).ids], [2]);
  assert.equal(timeline.expiredNow, 2);
  const previous = timeline.expiryChanges(4.99);
  assert.deepEqual([...previous.ids], [1, 2]);
  assert.equal(previous.expired, false);
  assert.equal(timeline.expiredNow, 0);
});

test("los ACK de ambos sentidos mantienen cupo ante una ráfaga de POSICION y el foco excluye otros grupos", () => {
  const rows = Array.from({ length: 200 }, (_, id) => row(id + 1, 1, 1e9 + id * 1000, { group: Math.floor(id / 50) + 1 }));
  const seed = { at_ns: 1.0001e9, kind: "ACK", origin: 2, target: 1, iteration: 1 };
  const timeline = new RecordedTimeline(rows, { timed: true, events: [
    { ...seed, phase: "generate", process: "g1" },
    { ...seed, phase: "receive", process: "server/W1" },
    { ...seed, phase: "offer", process: "server/W1" },
  ] });
  const legs = timeline.recentLegs(0.001, null, 50);
  assert.equal(legs.length, 10);
  assert.deepEqual(new Set(legs.filter(({ kind }) => kind === "POSITION")
    .map(({ clientId }) => Math.ceil(clientId / 50))), new Set([1, 2, 3, 4]));
  assert.deepEqual(legs.filter(({ kind }) => kind === "ACK").map(({ from, to }) => [from, to]), [[2, 0], [0, 1]]);
  assert.equal(timeline.traceCoverage.ackReceived, 1);
  const focus = timeline.recentLegs(0.001, 1, 50);
  assert.equal(focus.length, 8);
  assert.ok(focus.every(({ clientId }) => clientId > 50 && clientId <= 100));
});

test("MÉTRICAS separa un envío observado de la recepción y omite relojes no comparables", () => {
  const timeline = new RecordedTimeline([row(1, 1, 1e9)], { timed: true, events: [
    { kind: "METRICAS", phase: "send", at_ns: 1.028e9, origin: 1, process: "g1" },
    { kind: "METRICAS", phase: "receive", at_ns: 1.025e9, origin: 1, process: "g1" },
    { kind: "METRICAS", phase: "receive", at_ns: 1.026e9, origin: 1, process: "server/W0", comparable: false },
    { kind: "METRICAS", phase: "receive", at_ns: 1.03e9, origin: 1, process: "server/W0" },
  ] });
  assert.equal(timeline.traceCoverage.metrics, 1);
  assert.equal(timeline.traceCoverage.metricsSent, 1);
  assert.equal(timeline.recentLegs(0.027).some(({ kind }) => kind === "METRICS"), false);
  assert.equal(timeline.metricsReceiptAge(0.029, 1, -1, 1), Infinity);
  assert.equal(timeline.metricsReceiptAge(0.03, 1, -1, 1), 0);
  assert.deepEqual(timeline.recentLegs(0.03).filter(({ kind }) => kind === "METRICS"),
    [{ at: 0.028, kind: "METRICS", from: 1, to: 0, clientId: 1, iteration: 0, serverObserved: false }]);
  assert.ok(timeline.duration > 0.03);
});

test("la duración visual sigue la velocidad sin tocar los instantes ni inventar recepciones", () => {
  const timeline = new RecordedTimeline([row(1, 1, 1e9)]);
  const start = 0.0001;
  for (const speed of [0.05, 0.25, 1, 5]) {
    const scale = replayTimeScale(speed);
    const visible = timeline.collectLegs(start + 0.06 * scale, null, 50, 128, scale);
    assert.equal(visible.length, 1);
    assert.equal(visible[0].at, start);
    assert.equal(visible[0].serverObserved, undefined);
    const first = visible.slice();
    assert.equal(timeline.collectLegs(start + 0.16 * scale, null, 50, 128, scale).length, 0);
    assert.deepEqual(timeline.collectLegs(start + 0.06 * scale, null, 50, 128, scale), first);
    assert.equal(timeline.collectLegs(start - 0.00001, null, 50, 128, scale).length, 0);
  }
  assert.equal(timeline.operation(0).sent_ns, 1_000_100_000);
});

test("los huecos entre recepciones de MÉTRICAS conservan la fase real", () => {
  const at = (at_ns) => ({ kind: "METRICAS", phase: "receive", process: "server/W0", origin: 1, at_ns });
  const timeline = new RecordedTimeline([row(1, 1, 1e9, { end_ns: 3e9 })],
    { timed: true, events: [at(1.02e9), at(2.4e9)] });
  assert.equal(timeline.phaseAt(0.021, true, 0.05), "DATA · MÉTRICAS observadas");
  assert.equal(timeline.phaseAt(0.2, true, 0.05), "DATA");
  assert.equal(timeline.phaseAt(0.5, true), "DATA");
  assert.equal(timeline.phaseAt(1.41, true), "DATA · MÉTRICAS observadas");
});

test("los grupos pulsan con sus propios envíos observados, aunque el cupo de estelas se agote", () => {
  const rows = Array.from({ length: 40 }, (_, i) => row(i + 1, 1, 1e9, {
    group: i + 1, sent_ns: 1e9 + i * 1_000_000,
  }));
  const timeline = new RecordedTimeline(rows);
  const groups = (time) => {
    const active = [];
    timeline.visitNetworkActivity(time, (group, age, count, channel) => active.push([group, channel, count]));
    return active;
  };
  assert.deepEqual(groups(-0.001), []);
  assert.deepEqual(groups(0.001), [[0, 0, 1], [1, 0, 1]]);
  assert.equal(timeline.recentLegs(0.039).length, 12);
  assert.equal(groups(0.039).length, 40);
  assert.deepEqual(groups(0.001), [[0, 0, 1], [1, 0, 1]]);
  assert.deepEqual(groups(timeline.duration), []);
});

test("detalle de grupo conserva tiempos, no afecta al cierre y no ocupa el cupo de otro grupo", () => {
  const trace = { timed: true, closed_ns: 1.25e9, events: [
    { kind: "METRICAS", phase: "receive", process: "server/W0", at_ns: 1.010e9, origin: 1 },
  ] };
  const timeline = new RecordedTimeline([row(1, 1, 1e9), row(2, 1, 1.001e9, { group: 2 })], trace);
  const offer = { kind: "ACK", phase: "offer", process: "server/W1", at_ns: 1.015e9, target: 1, origin: 3, iteration: 1 };
  timeline.setFocusedTrace(0, { timed: true, events: [offer] });
  const acks = (at, group) => timeline.recentLegs(at, group, 1).filter(({ kind }) => kind === "ACK");
  assert.deepEqual(acks(0.014, 0), []);
  assert.equal(acks(0.015, 0)[0].at, 0.015);
  assert.deepEqual(acks(0.015, null), []);
  assert.deepEqual(acks(0.015, 1), []);
  assert.equal(timeline.phaseAt(0.015, true), "DATA · MÉTRICAS observadas");
  assert.equal(timeline.phaseAt(0.030, true), "MÉTRICAS observadas");
  assert.equal(timeline.duration, 0.25);
  assert.equal(timeline.phaseAt(timeline.duration, true), "Fin de la grabación");
  assert.deepEqual(timeline.recentLegs(timeline.duration, 0, 1), []);
});

test("la última estela DATA se apaga aunque la grabación no incluya métricas", () => {
  const timeline = new RecordedTimeline([row(1, 1, 1e9)], { timed: true, events: [
    { kind: "ACK", phase: "offer", process: "server/W1", at_ns: 1.09e9, target: 1, origin: 2, iteration: 1 },
  ] });
  assert.ok(timeline.recentLegs(0.090).some(({ kind }) => kind === "ACK"));
  assert.ok(timeline.duration > 0.090);
  assert.deepEqual(timeline.recentLegs(timeline.duration), []);
});

test("una estela admitida conserva su cupo hasta alcanzar el destino incluso bajo ráfaga", () => {
  const rows = Array.from({ length: 100 }, (_, id) => row(id + 1, 1, 1e9 + id * 100_000, {
    group: 1, sent_ns: 1e9 + id * 700_000,
  }));
  const timeline = new RecordedTimeline(rows);
  const first = timeline.recentLegs(0, 0, 100)[0];
  const arrival = REPLAY_FLIGHT_SECONDS.POSITION;
  assert.ok(timeline.recentLegs(arrival, 0, 100).some(({ from }) => from === first.from));
  assert.ok(timeline.recentLegs(arrival + REPLAY_FADE_SECONDS / 2, 0, 100).some(({ from }) => from === first.from));
  assert.ok(timeline.recentLegs(0.06, 0, 100).length < rows.length, "muestreo, no falta de captura");
  assert.equal(timeline.recentLegs(arrival + REPLAY_FADE_SECONDS, 0, 100).some(({ from }) => from === first.from), false);
  assert.deepEqual(timeline.recentLegs(0, 0, 100), [first]);
});

test("cinco posiciones cercanas llegan a sus cinco objetivos visuales y se restauran al retroceder", () => {
  const epoch = 1e9;
  const rows = Array.from({ length: 5 }, (_, i) => row(1, i + 1, epoch + i * 1e6, {
    coords: [(i + 1) * 10, (i + 1) * 20, 0], end_ns: epoch + i * 1e6 + 200_000,
  }));
  const timeline = new RecordedTimeline(rows);
  const targets = new Map();
  for (let i = 0; i < 5; i++) {
    const until = i === 4 ? 0.03 : (i + 1) * .001 + .0002 - 1e-9;
    const states = new Map();
    apply(timeline, until, states);
    targets.set(until, states.get(1));
    assert.equal(timeline.clientAt(1, i * .001).iteration, i + 1);
    assert.ok(Math.abs(states.get(1)[0] - .29 * (i + 1)) < 1e-5);
  }
  for (const [time, target] of [...targets].reverse().slice(1)) {
    const states = new Map();
    apply(timeline, time, states);
    assert.deepEqual(states.get(1), target);
  }
});

test("conserva la dirección y el instante observado, incluso sin una fila de POSICION para el emisor", () => {
  const trace = { timed: true, topology: { v: 3, i: 3 }, events: [
    { kind: "ACK", phase: "offer", process: "server/W0", at_ns: 999_800_000, origin: 3, target: 2, iteration: 1 },
    { kind: "ACK", phase: "receive", process: "server/W0", at_ns: 1.0001e9, origin: 3, target: 2, iteration: 1 },
    { kind: "ACK", phase: "accept", process: "PC2-P1", at_ns: 1.0005e9, origin: 1, target: 3, iteration: 2 },
    { kind: "METRICAS", phase: "receive", process: "server/W0", at_ns: 1.0004e9, origin: 2, comparable: false },
    { kind: "METRICAS", phase: "receive", process: "server/W0", at_ns: 1.004e9, origin: 3 },
  ] };
  const timeline = new RecordedTimeline([row(1, 1, 1e9)], trace, 3);
  assert.equal(timeline.start, -0.0002);
  const output = timeline.recentLegs(0.004, null, 3);
  assert.ok(output.every((leg) => validLeg(leg, 3, 3, timeline.start)));
  assert.deepEqual(output.filter((leg) => leg.kind !== "POSITION").map(({ from, to, at }) => [from, to, at]), [
    [0, 2, -0.0002], [3, 0, 0.0001], [0, 3, 0.0005],
  ]);
  assert.equal(timeline.clientAt(2, 0.004), null);
  assert.equal(timeline.metricsReceiptAge(.004, .1, 0, 3), 0);
  assert.equal(output.some((leg) => leg.kind === "METRICS"), false, "recepción antigua sin estela de salida");
});

test("en vista general las cinco clases tienen cupo y el foco prioriza operaciones relacionadas", () => {
  const rows = [];
  const events = [];
  const add = (client, neighbor, when, position = true) => {
    const item = { process: "server/W5", iteration: 1 };
    if (position) events.push({ ...item, at_ns: when, kind: "POSICION", phase: "offer", origin: client, target: neighbor });
    events.push({ ...item, at_ns: when + 20_000, kind: "ACK", phase: "receive", origin: neighbor, target: client });
    events.push({ ...item, at_ns: when + 30_000, kind: "ACK", phase: "offer", origin: neighbor, target: client });
  };
  for (let client = 1; client <= 300; client += 1) {
    const group = Math.ceil(client / 50);
    const neighbor = client === group * 50 ? client - 1 : client + 1;
    const sent = 1.001e9 + client * 1e4;
    rows.push(row(client, 1, 1e9, { group, sent_ns: sent }));
    add(client, neighbor, sent + 100_000, group > 1 || client > 40);
  }
  for (const origin of [1, 51, 101, 151, 201, 251]) {
    events.push({ kind: "METRICAS", phase: "send", process: "g1", at_ns: 1.024e9, origin });
  }
  const timeline = new RecordedTimeline(rows, { timed: true, topology: { v: 50, i: 1 }, events });
  const all = timeline.recentLegs(0.03, null, 50);
  const classes = new Set(all.map(({ from, kind }) => `${kind}/${from === 0 ? "desde servidor" : "hacia servidor"}`));
  assert.equal(classes.size, 5);
  assert.ok(all.length <= 128);
  const focus = timeline.recentLegs(0.03, 0, 50);
  assert.ok(focus.every((leg) => leg.clientId <= 50));
  const routes = focus.filter(({ kind, from, clientId, neighbor }) => kind === "ACK" && from === 0 && clientId > 40
    && focus.some((leg) => leg.kind === "POSITION" && leg.from === clientId && leg.to === 0)
    && focus.some((leg) => leg.kind === "POSITION" && leg.clientId === clientId && leg.to === neighbor)
    && focus.some((leg) => leg.kind === "ACK" && leg.clientId === clientId && leg.from === neighbor));
  assert.ok(routes.length >= 3);
  assert.deepEqual(timeline.recentLegs(0.03, null, 50), all);
});

test("un presupuesto mayor conserva eventos reales y las cinco clases ante una ráfaga", () => {
  const n = 5000, v = 50;
  const original = 1e9;
  const rows = Array.from({ length: n }, (_, i) =>
    row(i + 1, 1, original, { group: 1 + Math.floor(i / v), sent_ns: original + 100_000 }));
  const events = rows.flatMap(({ client: id }) => {
    const neighbor = id % v ? id + 1 : id - 1;
    const common = { process: "server/W0", at_ns: original + 200_000, iteration: 1 };
    return [
      { ...common, kind: "POSICION", phase: "offer", origin: id, target: neighbor },
      { ...common, kind: "ACK", phase: "receive", origin: neighbor, target: id },
      { ...common, kind: "ACK", phase: "offer", origin: neighbor, target: id },
      { ...common, process: "g1", kind: "METRICAS", phase: "send", origin: id },
    ];
  });
  const timeline = new RecordedTimeline(rows, { events, timed: true, topology: { v, i: 1 } });
  const small = timeline.recentLegs(.08, null, v, 128);
  const large = timeline.collectLegs(.08, null, v, 2048);
  assert.ok(small.length <= 128);
  assert.ok(large.length >= 1500 && large.length <= 2048);
  assert.equal(new Set(large.map(({ kind, from }) => `${kind} ${from === 0}`)).size, 5);
  assert.ok(large.every(({ at }) => at === .0001 || at === .0002));
  assert.ok(timeline.trailDemand);
  const prev = large[0];
  assert.equal(timeline.collectLegs(.08001, null, v, 2048), large);
  assert.equal(large[0], prev);
  assert.equal(timeline.recentLegs(.24, null, v, 2048).length, 0);
});

test("una ráfaga global no desplaza los tres tramos observados de cada vecino admitido", () => {
  const epoch = 1e9, count = 5000, groupSize = 50;
  const rows = Array.from({ length: count }, (_, i) =>
    row(i + 1, 1, epoch, { group: 1 + Math.floor(i / groupSize) }));
  const common = { process: "server/W0", iteration: 1 };
  const events = Array.from({ length: groupSize - 1 }, (_, i) => {
    const peer = i + 2;
    return [
      { ...common, at_ns: epoch + 1e6, kind: "POSICION", phase: "offer", origin: 1, target: peer },
      { ...common, at_ns: epoch + 2e6, kind: "ACK", phase: "receive", origin: peer, target: 1 },
      { ...common, at_ns: epoch + 3e6, kind: "ACK", phase: "offer", origin: peer, target: 1 },
    ];
  }).flat();
  events.push({ process: "g1", at_ns: epoch + 24e6, kind: "METRICAS", phase: "send", origin: 1 });
  const trace = { timed: true, topology: { v: groupSize, i: 1 }, events, causal: { version: 2, operations: [[1, 1]] } };
  const timeline = new RecordedTimeline(rows, trace);
  const loaded = timeline.recentLegs(0.03, null, groupSize, 128);
  const focused = loaded.filter(({ clientId }) => clientId === 1);
  assert.ok(loaded.filter(({ globalSample }) => globalSample).length <= 8);
  assert.ok(timeline.traceOmitted > 0);
  assert.equal(focused.filter((leg) => leg.from === 1 && leg.kind === "POSITION").length, 1);
  for (const neighbor of new Set(focused.flatMap((leg) => leg.neighbor ?? []))) {
    assert.deepEqual(focused.filter((leg) => leg.neighbor === neighbor).map((leg) => leg.at), [.001, .002, .003]);
  }
  assert.ok(focused.some(({ kind }) => kind === "ACK"));
  timeline.setTrace(trace, rows[0]);
  const complete = timeline.recentLegs(0.03, 0, groupSize, 2048);
  assert.equal(complete.filter((leg) => leg.kind === "ACK").length, 98);
  assert.equal(complete.filter((leg) => leg.kind === "POSITION").length, 50);
  assert.equal(complete.filter((leg) => leg.kind === "METRICS").length, 1);
  assert.equal(timeline.traceOmitted, 0);
  assert.ok(complete.every(({ clientId, globalSample }) => clientId === 1 && !globalSample));
  timeline.recentLegs(0.001, 0, groupSize, 2048);
  assert.deepEqual(timeline.recentLegs(0.03, 0, groupSize, 2048), complete);
});

test("el grupo muestra la llegada observada y el emisor solo se mueve con su confirmación", () => {
  const base = 1e9;
  const last = base + 14e6;
  const timeline = new RecordedTimeline([
    row(1, 1, base, { sent_ns: base + 1e6, end_ns: last }),
    row(2, 1, base + 2e6, { sent_ns: base + 4e6, end_ns: base + 40e6 }),
  ]);
  const event = (kind, phase, ns, origin, target, server) => ({
    kind, phase, at_ns: base + ns, origin, target, iteration: 1, process: server ? "server/W0" : "g1",
  });
  const events = [
    event("POSICION", "receive", 2e6, 1, null, true),
    event("POSICION", "offer", 3e6, 1, 2, true),
    event("POSICION", "receive", 5e6, 1, 2, false),
    event("ACK", "generate", 6e6, 2, 1, false),
    event("ACK", "receive", 8e6, 2, 1, true),
    event("ACK", "offer", 9e6, 2, 1, true),
    event("ACK", "accept", 14e6, 2, 1, false),
    event("ACK", "accept", 27e6, 1, 2, false),
  ];
  timeline.setFocusedTrace(0, { timed: true, topology: { v: 2, i: 1 }, events });
  const ack = timeline.collectLegs(.013, 0, 2, 128, .015).find((leg) => leg.from === 0 && leg.to === 1);
  assert.equal(ack.at, .009);
  assert.equal(ack.flight, .005);
  assert.equal(ack.acceptedAt, .014);
  assert.deepEqual(timeline.seek(.013).count, 0);
  const after = timeline.seek(.015);
  assert.deepEqual(Array.from(after.ids.slice(0, after.count)), [1]);
  assert.ok(after.offsets[0] > 0);
  const receipt = timeline.collectLegs(.0271, 0, 2, 128, .015).find((leg) => leg.to === 2);
  assert.ok(receipt.receiptOnly);
  assert.equal(receipt.at, .027);
  assert.equal(timeline.seek(.013).offsets[0], 0);
  assert.equal(replayTimeScale(0.001), 0.001);
});
