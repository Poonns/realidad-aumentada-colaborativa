import { seededRandom } from "./galaxy.js";

export const SERVER = 0;
export const POSITION = "POSITION";
export const ACK = "ACK";
export const METRICS = "METRICS";
export const FLIGHT_SECONDS = Object.freeze({ [POSITION]: 0.74, [ACK]: 0.46, [METRICS]: 0.60 });
export const FADE_SECONDS = 0.32;

export function trailStyle(event) {
  if (event.kind === METRICS) return 4;
  return (event.kind === ACK ? 2 : 0) + Number(event.from === SERVER);
}

// The return leg keeps its endpoints. Separate replies by their recorded neighbor.
export function ackReturnSpread(event, groupSize) {
  if (event.kind !== ACK || event.from !== SERVER || !Number.isInteger(event.neighbor) || groupSize < 2) return 0;
  return 0.13 * (2 * ((event.neighbor - 1) % groupSize) / (groupSize - 1) - 1);
}

export function groupOf(client, groupSize) {
  return Math.floor((client - 1) / groupSize);
}

// View input: a timestamp in seconds and one directed leg through the server.
// The operation's original client and iteration can correlate real trace rows later.
export function validLeg(event, count, groupSize, start = 0) {
  const { at, kind, from, to, clientId, iteration } = event;
  const inbound = to === SERVER;
  const participant = inbound ? from : to;
  const isOrigin = participant === clientId;
  if (kind === METRICS) {
    return Number.isFinite(at) && at >= start && inbound && isOrigin && iteration === 0
      && Number.isInteger(participant) && participant >= 1 && participant <= count;
  }
  return Number.isFinite(at) && at >= start
    && (kind === POSITION || kind === ACK)
    && ((from === SERVER) !== (to === SERVER))
    && Number.isInteger(participant) && participant > 0 && participant <= count
    && Number.isInteger(clientId) && clientId > 0 && clientId <= count
    && Number.isInteger(iteration) && iteration > 0
    && groupOf(participant, groupSize) === groupOf(clientId, groupSize)
    && (kind === POSITION ? inbound === isOrigin : inbound !== isOrigin);
}

export function sampleExchange(at, clientId, neighbors, iteration) {
  const legs = [{ at, kind: POSITION, from: clientId, to: SERVER, clientId, iteration }];
  for (const [index, neighbor] of neighbors.entries()) {
    const forwarded = at + FLIGHT_SECONDS[POSITION] + 0.04 + index * 0.09;
    const returned = forwarded + FLIGHT_SECONDS[POSITION] + 0.11 + index * 0.06;
    legs.push(
      { at: forwarded, kind: POSITION, from: SERVER, to: neighbor, clientId, iteration },
      { at: returned, kind: ACK, from: neighbor, to: SERVER, clientId, iteration },
      { at: returned + FLIGHT_SECONDS[ACK] + 0.04, kind: ACK, from: SERVER, to: clientId, clientId, iteration },
    );
  }
  return legs.sort((left, right) => left.at - right.at);
}

// Synthetic only. An imported trace can supply the same ordered legs to the renderer.
export class DemoTraffic {
  #random;
  #pending = [];
  #next = 0;
  #operation = 0;
  #count;
  #size;
  focus = null;

  constructor(count, groupSize) {
    this.#count = count;
    this.#size = groupSize;
    this.reset();
  }

  reset() {
    this.#random = seededRandom(0x554450);
    this.#operation = 0;
    this.#next = 0.14;
    this.#pending.length = 0;
  }

  advance(until, emit) {
    const groups = this.#count / this.#size;
    const hasNewOperations = this.#next <= until;
    while (this.#next <= until) {
      const group = this.focus ?? Math.floor(this.#random() * groups);
      const first = group * this.#size + 1;
      const member = Math.floor(this.#random() * this.#size);
      const origin = first + member;
      const offsets = [1, 1 + Math.floor(this.#size / 3), 1 + Math.floor(this.#size * 2 / 3)];
      const neighbors = offsets.map((offset) => first + (member + offset) % this.#size);
      this.#pending.push(...sampleExchange(this.#next, origin, neighbors, this.#operation % 5 + 1));
      this.#operation++;
      this.#next += 0.62 + this.#random() * 0.50 + (this.#operation % 5 === 0 ? 0.65 : 0);
    }

    if (hasNewOperations) this.#pending.sort((left, right) => left.at - right.at);
    while (this.#pending[0]?.at <= until) emit(this.#pending.shift());
  }
}

// Same coordinates as the points buffer, before the shared shader depth transform.
export function writeLegEndpoints(buffer, offset, event, clients, stride) {
  for (const id of [event.from, event.to]) {
    const base = (id - 1) * stride;
    for (let axis = 0; axis < 3; axis++) buffer[offset++] = id === SERVER ? 0 : clients[base + axis];
  }
}
