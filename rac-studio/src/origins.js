import { seededRandom } from "./galaxy.js";

const NEUTRAL = [209, 212, 214];
const FAMILIES = [
  { label: "PC1", rgb: [105, 224, 218] },
  { label: "PC2", rgb: [240, 132, 190] },
  { label: "PC3", rgb: [246, 198, 128] },
  { label: "PC4", rgb: [171, 157, 250] },
  { label: "PC5", rgb: [155, 222, 129] },
];
const COLORS = [NEUTRAL, ...FAMILIES.map(({ rgb }) => rgb)];
const CONFLICT = 255;

function slotFor(id) {
  const pc = /^pc([1-5])(?:-p[1-9]\d*)?$/i.exec(id);
  if (pc) return Number(pc[1]);
  // The local launcher runs all g1, g2, … processes on the same host.
  return /^g[1-9]\d*$/.test(id) ? 1 : 0;
}

function claims(count, sources) {
  const slots = new Uint8Array(count);
  for (const { id, clients } of sources) {
    const slot = slotFor(id);
    for (const client of clients) {
      if (!Number.isInteger(client) || client < 1 || client > count) continue;
      const previous = slots[client - 1];
      const next = slot || CONFLICT;
      slots[client - 1] = previous && previous !== next ? CONFLICT : next;
    }
  }
  return slots;
}

function present(slots) {
  const used = new Uint8Array(COLORS.length);
  for (const slot of slots) used[slot] = 1;
  return { slots, families: FAMILIES.filter((_, index) => used[index + 1]) };
}

export function resolveOrigins(count, { routes = [], generators = [] } = {}) {
  const slots = claims(count, routes);
  if (generators.length) {
    const fallback = claims(count, generators);
    for (let index = 0; index < count; index++) slots[index] ||= fallback[index];
  }
  for (let index = 0; index < count; index++) if (slots[index] === CONFLICT) slots[index] = 0;
  return present(slots);
}

export function demoOrigins(count, pcs) {
  const random = seededRandom(0x524143);
  return present(Uint8Array.from({ length: count }, () => 1 + Math.floor(random() * pcs)));
}

export function writeOriginColors(buffer, origins) {
  const slots = origins?.slots;
  for (let index = 0; index < buffer.length / 3; index++) {
    buffer.set(COLORS[slots?.[index] ?? 0], index * 3);
  }
}
