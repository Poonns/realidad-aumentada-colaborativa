import { ACK, METRICS, POSITION, SERVER, groupOf, validLeg } from "./traffic.js";
import { MAX_TRAILS } from "./trail-quality.js";
import { pairObservedTrails } from "./replay-paths.js";
import { GroupEvents, REPLAY_GROUP_SECONDS, REPLAY_HALO_SECONDS, upperBound } from "./replay-activity.js";

export const POSITION_TRANSITION_SECONDS = 0.012;
export const REPLAY_FLIGHT_SECONDS = { [POSITION]: 0.090, [ACK]: 0.075, [METRICS]: 0.180 };
export const REPLAY_FADE_SECONDS = 0.055;

// Keep amplitudes modest and avoid compressing the five RAC steps with tanh.
export const projectPositionAxis = (value) => Math.max(-3, Math.min(3, value * 0.029));
const BASE_TRAILS = 128;
// Orden de las vías: reenvío POSICION, ACK entrante, ACK reenviado, MÉTRICAS y POSICION original.
const OVERVIEW_RESERVES = [24, 24, 32, 24, 24];
const FOCUS_RESERVES = [8, 8, 10, 8, 8];
const FOCUSED_CAUSAL_RESERVES = [23, 23, 60, 6, 16];
const MAX_OBSERVED_FLIGHT = 0.25;

function reservesFor(limit, focused) {
  const base = focused && limit === BASE_TRAILS ? FOCUS_RESERVES : OVERVIEW_RESERVES;
  return base.map((quota) => Math.floor(quota * limit / BASE_TRAILS));
}

const lifetimeOf = (kind, scale = 1) => (REPLAY_FLIGHT_SECONDS[kind] + REPLAY_FADE_SECONDS) * scale;
const lifetimeOfLeg = (leg, scale) => (leg.flight ?? REPLAY_FLIGHT_SECONDS[leg.kind] * scale) + REPLAY_FADE_SECONDS * scale;
const operationKey = ({ clientId, iteration }) => `${clientId}:${iteration}`;
const exchangeKey = (leg) => `${operationKey(leg)}:${leg.neighbor}`;

function selectTraceLegs(lane, capacity, groupOfLeg, overview, scale, priority = null) {
  // Admisión determinista por instante registrado. Una estela admitida
  // conserva su cupo durante todo su recorrido y desvanecimiento.
  const selected = [];
  const groups = new Map();
  let first = 0;
  let unrelated = 0;
  const lifetime = lifetimeOf(lane[0].kind, scale);
  const groupLimit = Math.max(2, Math.floor(capacity / 12));
  for (const leg of lane) {
    while (first < selected.length && leg.at >= selected[first].at + lifetime) {
      const previous = selected[first++];
      const group = groupOfLeg(previous);
      groups.set(group, groups.get(group) - 1);
      if (priority && !priority(previous)) unrelated--;
    }
    const group = groupOfLeg(leg);
    const active = groups.get(group) ?? 0;
    if (selected.length - first === capacity || (overview && active >= groupLimit)) continue;
    if (priority && !priority(leg)) {
      if (unrelated >= capacity / 2) continue;
      unrelated++;
    }
    groups.set(group, active + 1);
    selected.push(leg);
  }
  return selected;
}
export const REPLAY_LEG_TAIL_SECONDS = Math.max(...Object.values(REPLAY_FLIGHT_SECONDS)) + REPLAY_FADE_SECONDS;

export function replayTimeScale(speed) {
  return Number.isFinite(speed) ? Math.min(5, Math.max(0.001, speed)) : 1;
}

export function replaySource({ aligned, sources }) {
  const recorded = sources.filter(({ rows }) => rows > 0);
  if (!recorded.length) throw new Error("La ejecución carece de posiciones.");
  if (aligned) return "all";
  if (recorded.length === 1) return recorded[0].id;
  throw new Error("La reproducción conjunta requiere relojes correlacionados. Los informes siguen disponibles.");
}

function lowerBound(length, time, at) {
  let low = 0, high = length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (at(middle) < time) low = middle + 1;
    else high = middle;
  }
  return low;
}

const STAMPS = ["generated_ns", "sent_ns", "retry_ns", "end_ns", "timeout_ns"];
const STATES = ["pendiente", "completa", "expirada"];
const PREFIX_BYTES = 88;
const CLOCK_OFFSETS = [16, 24, 40, 48, 32];

const nullable = (n) => Number.isNaN(n) ? null : n;

export class RecordedTimeline {
  #at;
  #stamps;
  #ids;
  #states;
  #coords;
  #rtt;
  #motions;
  #spans;
  #previous;
  #confirmed;
  #previousConfirmed;
  #last;
  #current;
  #dirty;
  #frame;
  #masks;
  #maskSize;
  #maskText = new Map();
  #count = 0;
  #sendCount = 0;
  #sealed = false;
  #movementEnd = 0;
  #dataEnd = 0;
  #sent;
  #sendsByGroup;
  #ackActivity = [];
  #groupCount = 0;
  #focusedLanes;
  #visibleTrace;
  #visibleLegs = [];
  #sendBuckets = new Map();
  #bucketGroups;
  #sendStamp = (i) => this.#sentAt((this.#operationSends ?? this.#sent)[i]);
  trailDemand = false;
  #closed = null;
  #traced = [];
  #metricReceipts = [];
  #expiryCursor = 0;
  #expiredClients;
  #firstExpiry;
  #operationSends = null;
  #causalSends = null;
  #causalCodes = new Set();
  traceOmitted = 0;
  #cursor = 0;
  #time = null;

  constructor(rows, trace = null, clientCount = rows.reduce((max, row) => Math.max(max, row.client), 0)) {
    rows.sort((a, b) => a.generated_ns - b.generated_ns);
    this.#allocate(rows.length, clientCount, 0);
    for (const row of rows) {
      const state = Math.max(0, STATES.indexOf(row.state));
      const index = this.#append(row.client, row.group, row.iteration, state,
        row.generated_ns, row.sent_ns, row.retry_ns, row.end_ns, row.timeout_ns,
        row.coords[0], row.coords[1], row.coords[2], row.rtt_ms);
      if (row.missing_ack_mask != null) this.#maskText.set(index, row.missing_ack_mask);
    }
    this.seal(trace);
  }

  // Empty construction keeps private fields initialized without decoding JSON.
  static binary(count, clientCount, stride) {
    if (!Number.isSafeInteger(count) || count < 1 || stride <= PREFIX_BYTES) {
      throw new RangeError("Dimensiones de la grabación inválidas");
    }
    const timeline = new RecordedTimeline([]);
    timeline.#allocate(count, clientCount, stride - PREFIX_BYTES);
    return timeline;
  }

  #allocate(n, clientCount, maskSize) {
    this.origin = this.duration = 0;
    this.#count = this.#sendCount = this.#groupCount = 0;
    this.#sealed = false;
    this.#expiryCursor = 0;
    this.#firstExpiry = new Float64Array(clientCount + 1).fill(Infinity);
    this.#at = new Float64Array(n);
    this.#stamps = new Float64Array(n * STAMPS.length);
    this.#ids = new Uint32Array(n * 3);
    this.#states = new Uint8Array(n);
    this.#coords = new Float64Array(n * 3);
    this.#rtt = new Float64Array(n);
    this.#motions = new Float32Array(n * 6);
    this.#spans = new Float32Array(n).fill(POSITION_TRANSITION_SECONDS);
    this.#previous = new Int32Array(n);
    this.#last = new Int32Array(clientCount + 1).fill(-1);
    this.#current = new Int32Array(clientCount + 1).fill(-1);
    this.#dirty = new Uint8Array(clientCount + 1);
    this.#frame = { ids: new Uint32Array(clientCount), offsets: new Float32Array(clientCount * 3), count: 0 };
    this.#sent = new Uint32Array(n * 2);
    this.#maskSize = maskSize;
    this.#masks = new Uint8Array(n * maskSize);
  }

  #append(client, group, iteration, state, generated, sent, retry, end, timeout, x, y, z, rtt) {
    if (this.#sealed || this.#count >= this.#at.length) throw new RangeError("Grabación más larga de lo anunciado");
    if (!Number.isInteger(client) || client < 1 || client >= this.#last.length
        || !Number.isInteger(group) || group < 1 || group >= this.#last.length || state > 2) {
      throw new RangeError("Identidad o estado fuera de la topología de esta reproducción");
    }
    const index = this.#count++;
    if (!index) this.origin = generated;
    const time = this.seconds(generated);
    if (index && time < this.#at[index - 1]) throw new RangeError("Grabación desordenada");
    this.#at[index] = time;
    this.duration = Math.max(this.duration, this.seconds(end ?? retry ?? sent ?? generated));
    const stamp = index * STAMPS.length;
    this.#stamps[stamp] = generated;
    this.#stamps[stamp + 1] = sent ?? NaN;
    this.#stamps[stamp + 2] = retry ?? NaN;
    this.#stamps[stamp + 3] = end ?? NaN;
    this.#stamps[stamp + 4] = timeout ?? NaN;
    const id = index * 3;
    this.#ids[id] = client;
    this.#ids[id + 1] = group;
    this.#groupCount = Math.max(this.#groupCount, group);
    this.#ids[id + 2] = iteration;
    this.#states[index] = state;
    if (state === 2 && Number.isFinite(end) && end >= generated) {
      this.#firstExpiry[client] = Math.min(this.#firstExpiry[client], this.seconds(end));
    }
    this.#coords[id] = x;
    this.#coords[id + 1] = y;
    this.#coords[id + 2] = z;
    this.#rtt[index] = rtt ?? NaN;
    if (sent != null) this.#sent[this.#sendCount++] = index * 2;
    if (retry != null) this.#sent[this.#sendCount++] = index * 2 + 1;
    return index;
  }

  appendBinary(bytes) {
    const stride = PREFIX_BYTES + this.#maskSize;
    if (!this.#maskSize || bytes.byteLength % stride) throw new RangeError("Bloque de posiciones truncado");
    const data = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const stamp = (row, field) => Number(data.getBigUint64(row + CLOCK_OFFSETS[field], true)) || null;
    for (let row = 0; row < bytes.byteLength; row += stride) {
      const state = data.getUint8(row + 12);
      const index = this.#append(data.getUint32(row, true), data.getUint32(row + 4, true),
        data.getUint32(row + 8, true), state, stamp(row, 0), stamp(row, 1), stamp(row, 2),
        stamp(row, 3), stamp(row, 4), data.getFloat64(row + 56, true), data.getFloat64(row + 64, true),
        data.getFloat64(row + 72, true), state === 1 ? data.getFloat64(row + 80, true) : null);
      if (state === 2) {
        this.#masks.set(bytes.subarray(row + PREFIX_BYTES, row + stride), index * this.#maskSize);
      }
    }
  }

  seal(trace) {
    if (this.#count !== this.#at.length) throw new RangeError("Grabación truncada");
    if (this.#sealed) throw new RangeError("La grabación ya está cerrada");
    this.#sealed = true;
    this.#dataEnd = this.duration;
    this.#movementEnd = this.duration;
    this.#expiredClients = Uint32Array.from(this.#firstExpiry.keys()).filter((id) => Number.isFinite(this.#firstExpiry[id]));
    this.#expiredClients.sort((a, b) => this.#firstExpiry[a] - this.#firstExpiry[b]);
    let confirmations = 0;
    for (let index = 0; index < this.#count; index++) {
      const client = this.#ids[index * 3];
      this.#previous[index] = this.#last[client];
      this.#last[client] = index;
      if (this.#isConfirmed(index)) confirmations++;
    }
    this.#confirmed = new Uint32Array(confirmations);
    this.#previousConfirmed = new Int32Array(this.#count);
    for (let index = 0, slot = 0; index < this.#count; index++) {
      if (this.#isConfirmed(index)) this.#confirmed[slot++] = index;
    }
    this.#confirmed.sort((a, b) => this.#confirmation(a) - this.#confirmation(b));
    // Use the last confirmed coordinates as the start of each transition.
    for (const index of this.#confirmed) {
      const client = this.#ids[index * 3];
      const previous = this.#previousConfirmed[index] = this.#current[client];
      if (previous >= 0) {
        this.#spans[previous] = Math.min(POSITION_TRANSITION_SECONDS,
          this.#confirmation(index) - this.#confirmation(previous));
        this.#motions.copyWithin(index * 6, previous * 6 + 3, previous * 6 + 6);
      }
      for (let axis = 0; axis < 3; axis++) {
        this.#motions[index * 6 + 3 + axis] = projectPositionAxis(this.#coords[index * 3 + axis]);
      }
      this.#current[client] = index;
    }
    this.#current.fill(-1);
    if (confirmations) {
      this.#movementEnd = Math.max(this.#movementEnd,
        this.#confirmation(this.#confirmed.at(-1)) + POSITION_TRANSITION_SECONDS);
    }
    this.#sent = this.#sent.subarray(0, this.#sendCount);
    this.#sent.sort((a, b) => this.#sentAt(a) - this.#sentAt(b));
    this.#sendsByGroup = new GroupEvents(this.#sent.length, this.#groupCount,
      (slot) => this.#ids[Math.floor(this.#sent[slot] / 2) * 3 + 1] - 1,
      (slot) => this.#sentAt(this.#sent[slot]));
    this.setTrace(trace);
  }

  setTrace(trace, operation = null) {
    this.#focusedLanes = null;
    this.#visibleTrace = null;
    this.#sendBuckets.clear();
    this.#traced = this.#traceLanes(trace, operation);
    this.#metricReceipts = this.#traced[3].filter((event) => event.serverObserved);
    const size = trace?.topology?.v;
    const groups = size ? (this.#last.length - 1) / size : this.#groupCount;
    this.#ackActivity = this.#traced.slice(1, 3).map((lane) => new GroupEvents(lane.length, groups,
      (slot) => size ? groupOf(lane[slot].clientId, size) : this.#ids[this.#last[lane[slot].clientId] * 3 + 1] - 1,
      (slot) => lane[slot].at));
    this.#operationSends = operation ? this.#codesFor([[operation.client, operation.iteration]]) : null;
    this.#causalSends = trace?.causal?.version === 2 ? this.#codesFor(trace.causal.operations) : null;
    this.#causalCodes = new Set(this.#causalSends);
    this.start = Math.min(0, ...this.#traced.map((lane) => lane[0]?.at ?? 0));
    this.duration = this.#movementEnd;
    this.#closed = trace?.timed && Number.isFinite(trace.closed_ns) && !operation ? this.seconds(trace.closed_ns) : null;
    if (this.#count) this.duration = Math.max(this.duration, this.#at[this.#count - 1] + Math.max(REPLAY_HALO_SECONDS, POSITION_TRANSITION_SECONDS));
    if (this.#sent.length) this.duration = Math.max(this.duration, this.#sentAt(this.#sent.at(-1)) + Math.max(REPLAY_GROUP_SECONDS, REPLAY_FLIGHT_SECONDS[POSITION] + REPLAY_FADE_SECONDS));
    for (const lane of this.#traced) {
      const event = lane.at(-1);
      if (!event) continue;
      const visualTail = REPLAY_FLIGHT_SECONDS[event.kind] + REPLAY_FADE_SECONDS;
      this.duration = Math.max(this.duration, event.at + (event.kind === ACK
        ? Math.max(REPLAY_GROUP_SECONDS, visualTail) : visualTail));
    }
    for (const item of trace?.timed ? trace.events : []) {
      if (item.comparable !== false && Number.isFinite(item.at_ns)) this.duration = Math.max(this.duration, this.seconds(item.at_ns));
    }
    if (this.#closed !== null) this.duration = Math.max(this.duration, this.#closed);
  }

  #codesFor(operations) {
    const codes = [];
    for (const [client, iteration] of operations) {
      const index = this.indexOf(client, iteration);
      if (index < 0) continue;
      for (let attempt = 0; attempt < 2; attempt++) {
        const code = index * 2 + attempt;
        if (Number.isFinite(this.#sentAt(code))) codes.push(code);
      }
    }
    return codes.sort((a, b) => this.#sentAt(a) - this.#sentAt(b));
  }

  setFocusedTrace(group, trace) {
    this.#visibleTrace = null;
    const lanes = trace?.timed ? this.#traceLanes(trace, null, true) : null;
    this.#focusedLanes = lanes ? {
      group, lanes, metricReceipts: lanes[3].filter((event) => event.serverObserved),
      receivedPositions: new Map(trace.events.filter((item) => item.kind === "POSICION"
        && item.phase === "receive" && item.target == null && item.process?.startsWith("server/")
        && item.comparable !== false && Number.isFinite(item.at_ns) && !item.urgent)
        .map((item) => [`${item.origin}:${item.iteration}`, this.seconds(item.at_ns)])),
    } : null;
  }

  #traceLanes(trace, operation = null, focus = false) {
    const lanes = [[], [], [], []];
    if (!trace?.timed) return lanes;
    const size = trace.topology?.v;
    const iterations = trace.topology?.i;
    const count = this.#last.length - 1;
    const append = (index, leg) => {
      if (!size || validLeg(leg, count, size, -Infinity)) lanes[index].push(leg);
    };
    const key = ({ origin, target, iteration, kind }) => `${kind}:${origin}:${target}:${iteration}`;
    const offers = new Set(trace.events.filter((item) => item.comparable !== false
      && item.phase === "offer" && item.process?.startsWith("server/")).map(key));
    const returnReceipt = new Set();
    const arrivals = new Map();
    const paired = new Set();
    if (focus) {
      for (const item of trace.events) {
        if (item.comparable === false || !Number.isFinite(item.at_ns)) continue;
        const server = item.process?.startsWith("server/");
        const receipt = item.kind === "POSICION" && item.phase === "receive" && !server
          || item.kind === "ACK" && (server ? item.phase === "receive" : item.phase === "accept");
        if (!receipt) continue;
        const id = `${key(item)}:${server ? "server" : "client"}`;
        if (!arrivals.has(id)) arrivals.set(id, item);
      }
    }
    const route = (item, endpoint) => {
      if (!focus) return {};
      const id = `${key(item)}:${endpoint}`;
      const arrival = arrivals.get(id);
      const flight = arrival ? (arrival.at_ns - item.at_ns) / 1e9 : null;
      const uncertainty = ((item.uncertainty_ns ?? 0) + (arrival?.uncertainty_ns ?? 0)) / 1e9;
      if (!(flight > uncertainty && flight <= MAX_OBSERVED_FLIGHT) || item.urgent || arrival.urgent) {
        return { offerOnly: true };
      }
      paired.add(id);
      return { flight, ...(item.kind === "ACK" && endpoint === "client" ? {
        acceptedAt: this.seconds(arrival.at_ns),
      } : {}) };
    };
    const arrivalOnly = (item, endpoint) => focus ? {
      receiptOnly: true, flight: 0,
      pairedKey: `${key(item)}:${endpoint}`,
      acceptedAt: item.kind === "ACK" && item.phase === "accept" ? this.seconds(item.at_ns) : null,
    } : {};
    const received = new Set(trace.events.filter((item) => item.comparable !== false
      && item.kind === "ACK" && item.phase === "receive" && item.process?.startsWith("server/")).map(key));
    for (const item of trace.events) {
      if (item.comparable === false || !Number.isFinite(item.at_ns)) continue;
      const at = this.seconds(item.at_ns);
      if (item.kind === "METRICAS" && item.origin >= 1 && item.origin <= count
          && (!operation || operation.iteration === iterations && item.origin === operation.client)) {
        const server = item.process?.startsWith("server/");
        if (server && item.phase === "receive" || !server && item.phase === "send") {
          append(3, { at, kind: METRICS, from: item.origin, to: SERVER, clientId: item.origin, iteration: 0,
            serverObserved: server });
        }
        continue;
      }
      if (item.kind !== "POSICION" && item.kind !== "ACK") continue;
      const isPosition = item.kind === "POSICION";
      const clientId = isPosition ? item.origin : item.target;
      if (operation && (clientId !== operation.client || item.iteration !== operation.iteration)) continue;
      if (item.target == null || (iterations
        ? item.iteration < 1 || item.iteration > iterations
        : this.indexOf(clientId, item.iteration) < 0)) continue;
      const neighbor = isPosition ? item.target : item.origin;
      const server = item.process?.startsWith("server/");
      if (item.phase === "offer" && server) {
        append(isPosition ? 0 : 2, { at, kind: isPosition ? POSITION : ACK, from: SERVER, to: item.target,
          clientId, neighbor, iteration: item.iteration, serverObserved: true, ...route(item, "client") });
      } else if (isPosition && item.phase === "receive" && !server && (focus || !offers.has(key(item)))) {
        append(0, { at, kind: POSITION, from: SERVER, to: item.target, clientId, neighbor,
          iteration: item.iteration, observed: "receive", ...arrivalOnly(item, "client") });
      } else if (item.kind === "ACK") {
        const receiptKey = focus ? `${key(item)}:${item.phase}` : key(item);
        if (!server && ["accept", "duplicate", "late"].includes(item.phase)
            && (focus || !offers.has(key(item))) && !returnReceipt.has(receiptKey)) {
          returnReceipt.add(receiptKey);
          const evidence = arrivalOnly(item, "client");
          if (focus && item.phase !== "accept") evidence.pairedKey = null;
          append(2, { at, kind: ACK, from: SERVER, to: item.target, clientId, neighbor,
            iteration: item.iteration, observed: "receive", ...evidence });
        }
        const arrival = item.phase === "receive" && server;
        if (arrival || item.phase === "generate" && (focus || !received.has(key(item)))) {
          append(1, { at, kind: ACK, from: item.origin, to: SERVER, clientId, neighbor,
            iteration: item.iteration, observed: arrival ? "receive" : "generate", serverObserved: arrival,
            ...(arrival ? arrivalOnly(item, "server") : route(item, "server")) });
        }
      }
    }
    if (paired.size) {
      for (let lane = 0; lane < 3; lane++) {
        lanes[lane] = lanes[lane].filter((leg) => !paired.has(leg.pairedKey));
      }
    }
    for (const lane of lanes) lane.sort((a, b) => a.at - b.at);
    return lanes;
  }

  visitNetworkActivity(time, emit, scale = 1) {
    const window = REPLAY_GROUP_SECONDS * scale;
    this.#sendsByGroup.visit(time, window, (group, age, count) => emit(group, age, count, 0));
    for (const lane of this.#ackActivity) {
      lane.visit(time, window, (group, age, count) => emit(group, age, count, 1));
    }
  }

  endAt(scale = 1) {
    let end = this.duration;
    if (scale <= 1) return end;
    if (this.#sent.length) end = Math.max(end, this.#sentAt(this.#sent.at(-1)) + REPLAY_GROUP_SECONDS * scale);
    if (this.#count) end = Math.max(end, this.#at[this.#count - 1] + REPLAY_HALO_SECONDS * scale);
    for (const lane of this.#traced) {
      const last = lane.at(-1);
      if (last) end = Math.max(end, last.at + lifetimeOf(last.kind, scale));
    }
    return end;
  }

  phaseAt(time, completeCapture, scale = 1) {
    if (time >= this.endAt(scale)) return "Fin de la grabación";
    if (this.#closed !== null && time >= this.#closed) return "Cierre confirmado";
    const metrics = this.#traced[3];
    const seen = upperBound(metrics.length, time, (slot) => metrics[slot].at);
    if (seen && time < metrics[seen - 1].at + lifetimeOf(METRICS, scale)) {
      return completeCapture && time < this.#dataEnd ? "DATA · MÉTRICAS observadas" : "MÉTRICAS observadas";
    }
    if (completeCapture && time >= this.#dataEnd) return this.#closed === null ? "Fin de DATA grabado" : "Cierre";
    return completeCapture ? "DATA" : "Grabación parcial";
  }

  get operationCount() { return this.#count; }
  get expiredClientCount() { return this.#expiredClients?.length ?? 0; }
  get expiredNow() { return this.#expiryCursor; }
  expiredAt(client) { return this.#firstExpiry[client]; }

  get traceCoverage() {
    return { positionForwarded: this.#traced[0].length,
      ackInbound: this.#traced[1].length,
      ackReceived: this.#traced[1].filter((leg) => leg.observed === "receive").length,
      ackForwarded: this.#traced[2].length,
      metrics: this.#metricReceipts.length,
      metricsSent: this.#traced[3].length - this.#metricReceipts.length };
  }

  metricsReceiptAge(time, window, focus, groupSize) {
    const receipts = this.#focusedLanes?.group === focus ? this.#focusedLanes.metricReceipts : this.#metricReceipts;
    for (let slot = upperBound(receipts.length, time, (i) => receipts[i].at) - 1; slot >= 0; slot--) {
      const receipt = receipts[slot];
      const age = time - receipt.at;
      if (age >= window) break;
      if (focus < 0 || groupOf(receipt.clientId, groupSize) === focus) return age;
    }
    return Infinity;
  }

  expiryChanges(time) {
    const end = upperBound(this.#expiredClients.length, time, (i) => this.#firstExpiry[this.#expiredClients[i]]);
    const start = this.#expiryCursor;
    this.#expiryCursor = end;
    return { ids: this.#expiredClients.subarray(Math.min(start, end), Math.max(start, end)), expired: end > start };
  }

  clientExpirations(client) {
    const rows = [];
    for (let index = this.#last[client] ?? -1; index >= 0; index = this.#previous[index]) {
      if (this.#states[index] === 2) rows.push(this.operation(index));
    }
    return rows.reverse();
  }

  get bufferBytes() {
    return this.#sendsByGroup.bytes + this.#ackActivity.reduce((sum, lane) => sum + lane.bytes, 0)
      + [this.#at, this.#stamps, this.#ids, this.#states, this.#coords, this.#rtt, this.#motions,
      this.#spans, this.#previous, this.#masks, this.#last, this.#current, this.#dirty, this.#sent, this.#frame.ids, this.#frame.offsets,
      this.#firstExpiry, this.#expiredClients, this.#confirmed, this.#previousConfirmed]
      .reduce((bytes, data) => bytes + data.buffer.byteLength, 0);
  }

  seconds(ns) { return (ns - this.origin) / 1e9; }

  #isConfirmed(index) {
    const base = index * STAMPS.length;
    const sent = this.#stamps[base + 1], end = this.#stamps[base + 3];
    const generated = this.#stamps[base];
    return this.#states[index] === 1 && Number.isFinite(end) && end >= generated
      && (Number.isNaN(sent) || end >= sent);
  }

  #confirmation(index) { return this.seconds(this.#stamps[index * STAMPS.length + 3]); }

  #upperConfirmed(time) {
    return upperBound(this.#confirmed.length, time, (slot) => this.#confirmation(this.#confirmed[slot]));
  }

  #offsetAt(index, time, destination, offset) {
    if (index < 0) {
      destination.fill(0, offset, offset + 3);
      return;
    }
    const start = this.#confirmation(index);
    const span = this.#spans[index];
    const fraction = span > 0 ? Math.max(0, Math.min((time - start) / span, 1)) : 1;
    const easing = fraction * fraction * (3 - 2 * fraction);
    const base = index * 6;
    for (let axis = 0; axis < 3; axis++) {
      const from = this.#motions[base + axis];
      destination[offset + axis] = from + (this.#motions[base + 3 + axis] - from) * easing;
    }
  }

  #mark(client) {
    if (this.#dirty[client]) return;
    this.#dirty[client] = 1;
    this.#frame.ids[this.#frame.count++] = client;
  }

  #markTransitions(time, cursor) {
    for (let slot = this.#upperConfirmed(time - POSITION_TRANSITION_SECONDS); slot < cursor; slot++) {
      this.#mark(this.#ids[this.#confirmed[slot] * 3]);
    }
  }

  // The returned frame is reused on the next seek. Slots identify only affected clients.
  seek(time) {
    this.#frame.count = 0;
    if (time === this.#time) return this.#frame;

    const end = this.#upperConfirmed(time);
    if (this.#time !== null) this.#markTransitions(this.#time, this.#cursor);
    for (let slot = this.#cursor; slot < end; slot++) {
      const index = this.#confirmed[slot];
      const client = this.#ids[index * 3];
      this.#current[client] = index;
      this.#mark(client);
    }
    for (let slot = this.#cursor - 1; slot >= end; slot--) {
      const index = this.#confirmed[slot];
      const client = this.#ids[index * 3];
      this.#current[client] = this.#previousConfirmed[index];
      this.#mark(client);
    }
    this.#markTransitions(time, end);

    for (let slot = 0; slot < this.#frame.count; slot++) {
      const client = this.#frame.ids[slot];
      this.#offsetAt(this.#current[client], time, this.#frame.offsets, slot * 3);
      this.#dirty[client] = 0;
    }
    this.#cursor = end;
    this.#time = time;
    return this.#frame;
  }

  // A bounded, deterministic view of confirmed motion.
  visitPositionActivity(time, seconds, limit, emit) {
    const end = this.#upperConfirmed(time);
    const start = this.#upperConfirmed(time - seconds);
    const step = Math.max(1, Math.ceil((end - start) / limit));
    for (let slot = end - 1; slot >= start; slot -= step) {
      const index = this.#confirmed[slot];
      const motion = index * 6;
      const moves = this.#motions[motion] !== this.#motions[motion + 3]
        || this.#motions[motion + 1] !== this.#motions[motion + 4]
        || this.#motions[motion + 2] !== this.#motions[motion + 5];
      emit(this.#ids[index * 3], this.#ids[index * 3 + 1] - 1, time - this.#confirmation(index), moves);
    }
  }

  #sentAt(code) { return this.seconds(this.#stamps[Math.floor(code / 2) * STAMPS.length + 1 + code % 2]); }

  #sendLeg(code) {
    const index = Math.floor(code / 2) * 3;
    const clientId = this.#ids[index];
    return { at: this.#sentAt(code), kind: POSITION, from: clientId, to: SERVER,
      clientId, iteration: this.#ids[index + 2], ...(code % 2 ? { retry: true } : {}) };
  }

  #causalSchedule(lanes, focus, group, reserves, scale) {
    const focused = this.#focusedLanes?.group === focus ? this.#focusedLanes : null;
    const sends = this.#operationSends ?? this.#causalSends;
    const raw = lanes.map((lane, index) => lane.filter((leg) =>
      (focus === null || group(leg) === focus) && (index !== 3 || !leg.serverObserved)));
    const originals = focused && !this.#operationSends
      ? Array.from(this.#sendsByGroup.forGroup(focus), (slot) => this.#sent[slot]) : sends;
    raw.push(originals.map((code) => this.#sendLeg(code)).filter((leg) => focus === null || group(leg) === focus));
    if (focused && !this.#operationSends) {
      for (const leg of raw[4]) {
        const arrival = focused.receivedPositions?.get(operationKey(leg));
        const flight = arrival - leg.at;
        if (!leg.retry && flight > 0 && flight <= MAX_OBSERVED_FLIGHT) leg.flight = flight;
      }
      return raw.map((lane, index) => {
        const range = lane.reduce((longest, leg) => Math.max(longest, lifetimeOfLeg(leg, scale)), 0);
        return { ...this.#trailIndex(lane, lane, scale), lifetime: range, reserve: reserves[index] };
      });
    }
    const selected = pairObservedTrails(raw, reserves, (leg) => lifetimeOf(leg.kind, scale),
      operationKey, exchangeKey, this.#operationSends !== null);
    if (raw[3].length) selected[3] = selectTraceLegs(raw[3], reserves[3], group, false, scale);
    return raw.map((lane, index) => this.#trailIndex(lane, selected[index], scale));
  }

  #trailIndex(raw, selected, scale) {
    return { raw, selected, at: (i) => raw[i].at, selectedAt: (i) => selected[i].at,
      lifetime: raw.length ? lifetimeOf(raw[0].kind, scale) : 0 };
  }

  #scheduleTrace(focus, size, reserves, scale, causal) {
    const group = (leg) => groupOf(leg.clientId, size);
    const source = this.#focusedLanes?.group === focus ? this.#focusedLanes.lanes : this.#traced;
    if (causal || this.#focusedLanes?.group === focus) return this.#causalSchedule(source, focus, group, reserves, scale);
    let lanes = source;
    let priority = null;
    let relatedOperations;
    if (focus !== null) {
      lanes = source.map((lane) => lane.filter((leg) => group(leg) === focus));
      const sends = this.#operationSends ?? Array.from(this.#sendsByGroup.forGroup(focus), (slot) => this.#sent[slot]);
      const originals = Array.from(sends, (code) => this.#sendLeg(code));
      const positions = new Set(lanes[0].map(exchangeKey));
      const inbound = new Set(lanes[1].map(exchangeKey));
      const seen = new Set(originals.map(operationKey));
      const related = new Map();
      for (const leg of lanes[2]) {
        const operation = operationKey(leg);
        const key = exchangeKey(leg);
        if (seen.has(operation) && positions.has(key) && inbound.has(key) && !related.has(operation)) {
          related.set(operation, key);
        }
      }
      if (related.size) {
        priority = (leg) => related.get(operationKey(leg)) === exchangeKey(leg);
        relatedOperations = related;
      }
      lanes.push(originals);
    }
    const priorities = [priority, priority, priority, null, priority && ((leg) => relatedOperations.has(operationKey(leg)))];
    return lanes.map((entries, index) => {
      const raw = index === 3 ? entries.filter((leg) => !leg.serverObserved) : entries;
      const selected = raw.length ? selectTraceLegs(raw, reserves[index], group, focus === null, scale, priorities[index]) : raw;
      return this.#trailIndex(raw, selected, scale);
    });
  }

  #admitSends(bucket, lifetime, reserve) {
    const cached = this.#sendBuckets.get(bucket);
    if (cached) return cached;
    const sends = this.#operationSends ?? this.#sent;
    const counts = this.#bucketGroups ??= new Uint32Array(this.#groupCount);
    counts.fill(0);
    const legs = [];
    const capacity = Math.floor(reserve / 2);
    const groupLimit = Math.max(2, Math.floor(reserve / 12));
    const first = lowerBound(sends.length, bucket * lifetime, this.#sendStamp);
    const end = Math.min(sends.length, first + Math.max(1024, reserve * 8));
    for (let i = first; i < end && legs.length < capacity; i++) {
      if (Math.floor(this.#sendStamp(i) / lifetime) !== bucket) break;
      if (this.#causalCodes.has(sends[i])) continue;
      const group = this.#ids[Math.floor(sends[i] / 2) * 3 + 1] - 1;
      if (counts[group] >= groupLimit) continue;
      counts[group]++;
      const leg = this.#sendLeg(sends[i]);
      if (this.#visibleTrace.causal) leg.globalSample = true;
      legs.push(leg);
    }
    if (this.#sendBuckets.size >= 3) this.#sendBuckets.delete(this.#sendBuckets.keys().next().value);
    this.#sendBuckets.set(bucket, legs);
    return legs;
  }

  // El renderizador consume este array prestado hasta el siguiente fotograma.
  collectLegs(time, focusedGroup = null, groupSize = 1, limit = BASE_TRAILS, scale = 1) {
    const capacity = Math.min(MAX_TRAILS, Math.max(BASE_TRAILS, limit));
    const cached = this.#visibleTrace;
    if (!cached || cached.group !== focusedGroup || cached.size !== groupSize || cached.capacity !== capacity
        || cached.scale !== scale) {
      const focused = this.#focusedLanes?.group === focusedGroup ? this.#focusedLanes : null;
      const causal = Boolean(this.#operationSends ?? this.#causalSends);
      const background = causal && focusedGroup === null && this.#operationSends === null
        ? Math.min(12, Math.floor(capacity / 16)) : 0;
      const reserves = focused && !this.#operationSends
        ? FOCUSED_CAUSAL_RESERVES.map((n) => Math.floor(n * capacity / 128))
        : causal ? [34, 34, 40, 12, 8].map((n) => Math.floor(n * (capacity - background) / 128))
          : reservesFor(capacity, focusedGroup !== null);
      this.#visibleTrace = { group: focusedGroup, size: groupSize, capacity, scale, causal,
        sendReserve: causal ? background : reserves[4],
        lanes: this.#scheduleTrace(focusedGroup, groupSize, reserves, scale, causal) };
      this.#sendBuckets.clear();
    }
    const legs = this.#visibleLegs;
    legs.length = 0;
    this.trailDemand = false;
    this.traceOmitted = 0;
    for (const lane of this.#visibleTrace.lanes) {
      const { raw, selected, at, selectedAt, lifetime, reserve } = lane;
      if (!raw.length) continue;
      const first = upperBound(selected.length, time - lifetime, selectedAt);
      const end = upperBound(selected.length, time, selectedAt);
      const start = legs.length;
      if (reserve !== undefined) {
        let eligible = 0;
        // An arrival at the emitter takes priority over an ACK still in flight.
        for (const arrived of [true, false]) {
          for (let i = end - 1; i >= first; i--) {
            const leg = selected[i];
            if ((leg.acceptedAt != null && leg.acceptedAt <= time) !== arrived
                || time >= leg.at + lifetimeOfLeg(leg, scale)) continue;
            eligible++;
            if (legs.length - start < reserve) legs.push(leg);
          }
        }
        this.traceOmitted += eligible - (legs.length - start);
        this.trailDemand ||= eligible > reserve;
        continue;
      }
      for (let i = first; i < end; i++) if (time < selected[i].at + lifetime) legs.push(selected[i]);
      const available = upperBound(raw.length, time, at) - upperBound(raw.length, time - lifetime, at);
      this.traceOmitted += Math.max(0, available - (legs.length - start));
      this.trailDemand ||= this.traceOmitted > 0;
    }
    if (focusedGroup === null && this.#visibleTrace.sendReserve) {
      const lifetime = lifetimeOf(POSITION, scale);
      const bucket = Math.floor(time / lifetime);
      const start = legs.length;
      for (let b = Math.max(0, bucket - 1); b <= bucket; b++) {
        for (const leg of this.#admitSends(b, lifetime, this.#visibleTrace.sendReserve)) {
          if (leg.at > time) break;
          if (time < leg.at + lifetime) legs.push(leg);
        }
      }
      const count = (this.#operationSends ?? this.#sent).length;
      if (!this.#visibleTrace.causal) {
        this.trailDemand ||= upperBound(count, time, this.#sendStamp)
          - upperBound(count, time - lifetime, this.#sendStamp) > legs.length - start;
      }
    }
    return legs;
  }

  recentLegs(time, focusedGroup = null, groupSize = 1, limit = BASE_TRAILS) {
    return this.collectLegs(time, focusedGroup, groupSize, limit).slice().sort((a, b) => a.at - b.at);
  }

  operation(index) {
    const offset = index * 3;
    const row = {
      client: this.#ids[offset], group: this.#ids[offset + 1], iteration: this.#ids[offset + 2],
      coords: Array.from(this.#coords.subarray(offset, offset + 3)),
      state: STATES[this.#states[index]], rtt_ms: nullable(this.#rtt[index]),
      missing_ack_mask: this.#maskAt(index),
    };
    for (const [column, key] of STAMPS.entries()) row[key] = nullable(this.#stamps[index * STAMPS.length + column]);
    return row;
  }

  #maskAt(index) {
    if (this.#states[index] !== 2) return null;
    if (!this.#maskSize) return this.#maskText.get(index) ?? null;
    const offset = index * this.#maskSize;
    let mask = 0n;
    for (let byte = this.#maskSize - 1; byte >= 0; byte--) {
      mask = (mask << 8n) | BigInt(this.#masks[offset + byte]);
    }
    return `0x${mask.toString(16)}`;
  }

  indexOf(client, iteration) {
    let index = this.#last[client] ?? -1;
    while (index >= 0 && this.#ids[index * 3 + 2] !== iteration) index = this.#previous[index];
    return index;
  }

  clientPositions(client) {
    const positions = [];
    for (let index = this.#last[client] ?? -1; index >= 0; index = this.#previous[index]) {
      positions.push({
        iteration: this.#ids[index * 3 + 2],
        time: this.#at[index],
        generatedNs: this.#stamps[index * STAMPS.length],
      });
    }
    return positions.reverse();
  }

  *expirations(start = 0) {
    for (let index = start; index < this.#states.length; index++) {
      if (this.#states[index] === 2) yield index;
    }
  }

  clientAt(client, time) {
    let index = this.#last[client] ?? -1;
    while (index >= 0 && this.#at[index] > time) index = this.#previous[index];
    return index >= 0 ? this.operation(index) : null;
  }
}

// Chunk boundaries are transport boundaries, not records. Keep at most one split row.
export async function loadBinaryTimeline(stream, count, n, stride, progress = () => {}) {
  const model = RecordedTimeline.binary(count, n, stride);
  const remainder = new Uint8Array(stride);
  let used = 0;
  const reader = stream.getReader();
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      let offset = 0;
      if (used) {
        offset = Math.min(stride - used, value.length);
        remainder.set(value.subarray(0, offset), used);
        used += offset;
        if (used < stride) continue;
        model.appendBinary(remainder);
      }
      const end = value.length - (value.length - offset) % stride;
      model.appendBinary(value.subarray(offset, end));
      used = value.length - end;
      if (used) remainder.set(value.subarray(end));
      progress(model.operationCount);
    }
    if (used) throw new RangeError("Grabación truncada");
    model.seal();
    return model;
  } finally {
    await reader.cancel();
  }
}
