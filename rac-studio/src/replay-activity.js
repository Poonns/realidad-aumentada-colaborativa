export const REPLAY_GROUP_SECONDS = 0.080;
export const REPLAY_HALO_SECONDS = 0.032;

export function upperBound(length, time, at) {
  let first = 0;
  let end = length;
  while (first < end) {
    const middle = Math.floor((first + end) / 2);
    if (at(middle) <= time) first = middle + 1;
    else end = middle;
  }
  return first;
}

// Each group keeps a slice of indices into an existing chronological lane.
export class GroupEvents {
  #offsets;
  #indices;
  #at;

  constructor(length, groups, groupAt, timeAt) {
    this.#offsets = new Uint32Array(groups + 1);
    this.#indices = new Uint32Array(length);
    this.#at = timeAt;
    for (let i = 0; i < length; i++) this.#offsets[groupAt(i) + 1]++;
    for (let g = 1; g <= groups; g++) this.#offsets[g] += this.#offsets[g - 1];
    const write = this.#offsets.slice(0, groups);
    for (let i = 0; i < length; i++) this.#indices[write[groupAt(i)]++] = i;
  }

  forGroup(group) {
    return this.#indices.subarray(this.#offsets[group] ?? 0, this.#offsets[group + 1] ?? 0);
  }

  visit(time, seconds, emit) {
    const after = time - seconds;
    for (let g = 0; g < this.#offsets.length - 1; g++) {
      const begin = this.#offsets[g], length = this.#offsets[g + 1] - begin;
      if (!length || this.#at(this.#indices[begin]) > time || time >= this.#at(this.#indices[begin + length - 1]) + seconds) continue;
      const at = (slot) => this.#at(this.#indices[begin + slot]);
      const end = upperBound(length, time, at);
      const count = end - upperBound(end, after, at);
      if (count) emit(g, time - at(end - 1), count);
    }
  }

  get bytes() { return this.#offsets.byteLength + this.#indices.byteLength; }
}
