// Reserve every recorded hop of a chosen neighbor route together.
// A timestamp bucket can coexist with only its immediately preceding bucket.
export function pairObservedTrails(lanes, reserves, lifetime, keyOf, routeOf, inspect) {
  const capacity = reserves.map((count) => Math.floor(count / 2));
  const usage = lanes.map(() => new Map());
  const output = lanes.map(() => []);
  const originals = new Map();
  const admitted = new Set();
  for (const leg of lanes[4]) {
    const key = keyOf(leg);
    if (!originals.has(key)) originals.set(key, leg);
  }
  const routes = new Map();
  for (let lane = 0; lane < 3; lane++) {
    for (const leg of lanes[lane]) {
      const key = routeOf(leg);
      if (!routes.has(key)) routes.set(key, { items: [], stages: 0, at: leg.at });
      const route = routes.get(key);
      route.stages |= 1 << lane;
      route.at = Math.min(route.at, leg.at);
      route.items.push([lane, leg]);
    }
  }

  function admit(items) {
    const increments = lanes.map(() => new Map());
    for (const [lane, leg] of items) {
      const bucket = Math.floor(leg.at / lifetime(leg));
      const next = (increments[lane].get(bucket) ?? 0) + 1;
      if ((usage[lane].get(bucket) ?? 0) + next > capacity[lane]) return false;
      increments[lane].set(bucket, next);
    }
    for (const [lane, counts] of increments.entries()) {
      for (const [bucket, count] of counts) usage[lane].set(bucket, (usage[lane].get(bucket) ?? 0) + count);
    }
    for (const [lane, leg] of items) output[lane].push(leg);
    return true;
  }

  const ordered = [...routes.values()].sort((a, b) => Number(b.stages === 7) - Number(a.stages === 7) || a.at - b.at);
  for (const { items } of ordered) {
    const key = keyOf(items[0][1]);
    const original = originals.get(key);
    if (original && !admitted.has(original)) items.push([4, original]);
    if (admit(items) && original) admitted.add(original);
  }
  if (inspect) {
    for (const leg of lanes[4]) if (!admitted.has(leg)) admit([[4, leg]]);
  }
  for (const lane of output) lane.sort((a, b) => a.at - b.at);
  return output;
}
