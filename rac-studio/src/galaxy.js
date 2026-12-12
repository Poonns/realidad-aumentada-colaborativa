// The projection belongs to the viewer. RAC coordinates can be stored independently.
export const CLIENT_COUNTS = [1000, 5000, 10000, 50000, 100000, 200000, 250000];
export const GROUP_SIZES = [25, 50, 100];

const GOLDEN_ANGLE = Math.PI * (3 - Math.sqrt(5));

export function seededRandom(seed) {
  let state = seed;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 2 ** 32;
  };
}

export function supportsLayout(count, groupSize) {
  return Number.isSafeInteger(count) && count > 0 && count <= CLIENT_COUNTS.at(-1)
    && Number.isSafeInteger(groupSize) && groupSize > 0 && count % groupSize === 0;
}

function shuffleSlots(slots, random) {
  for (let index = 0; index < slots.length; index++) slots[index] = index;
  for (let index = slots.length - 1; index > 0; index--) {
    const other = Math.floor(random() * (index + 1));
    const slot = slots[index];
    slots[index] = slots[other];
    slots[other] = slot;
  }
}

export function populationAppearance(count) {
  const growth = Math.max(0, Math.log2(count / 5000));
  return {
    thickness: 1 + 0.17 * growth,
    spread: 1 + 0.075 * growth,
    pointScale: Math.min(1.2, (count / 10000) ** -0.065),
    exposure: 1 - 0.05 * growth,
  };
}

export function makeLayout(count, groupSize) {
  if (!supportsLayout(count, groupSize)) {
    throw new RangeError("Cantidad de clientes o tamaño de grupo incompatible");
  }

  const groups = count / groupSize;
  const random = seededRandom(0x524143);
  const spatialOrder = seededRandom(0x55013e59);
  const groupSlots = new Uint32Array(groups);
  const memberSlots = new Uint32Array(groupSize);
  shuffleSlots(groupSlots, spatialOrder);
  const appearance = populationAppearance(count);
  // xyz and the zero-based group index for each point.
  const stride = 4;
  const clients = new Float32Array(count * stride);
  const centers = new Float32Array(groups * stride);

  for (let group = 0; group < groups; group++) {
    // Keep storage indexed by the real group and client. Shuffle only spatial slots.
    const slot = groupSlots[group];
    const fraction = (slot + 0.5) / groups;
    const scatter = random() - 0.5;
    const arm = (slot % 3) * Math.PI * 2 / 3;
    const angle = slot % 5 === 0 ? slot * GOLDEN_ANGLE + scatter * 0.36
      : arm + 3.8 * fraction ** 0.76 + scatter * (0.48 + 0.72 * fraction);
    const radius = 8 + 37 * fraction ** 0.67 + (random() - 0.5) * 2.4;
    const x = radius * Math.cos(angle);
    const z = radius * Math.sin(angle) * 0.88;
    const y = ((random() + random() - 1) * (3.4 + radius * 0.18)
      + Math.sin(angle + radius * 0.105) * (1.3 + radius * 0.075)) * appearance.thickness;
    const spread = (0.87 + radius * 0.035 + random() * 0.35) * appearance.spread;
    const rotation = random() * 2 * Math.PI;
    centers.set([x, y, z, group], group * stride);

    shuffleSlots(memberSlots, spatialOrder);
    for (let member = 0; member < groupSize; member++) {
      const offset = (group * groupSize + member) * stride;
      const directionSlot = memberSlots[member];
      const vertical = 1 - 2 * (directionSlot + 0.5) / groupSize;
      const horizontal = Math.sqrt(1 - vertical * vertical);
      const direction = rotation + GOLDEN_ANGLE * directionSlot;
      const distance = spread * Math.cbrt(0.08 + 0.92 * random());
      clients[offset] = x + Math.cos(direction) * horizontal * distance;
      clients[offset + 1] = y + vertical * distance * 0.73;
      clients[offset + 2] = z + Math.sin(direction) * horizontal * distance;
      clients[offset + 3] = group;
    }
  }

  return { count, groupSize, groups, clients, centers, stride, appearance };
}
