import assert from "node:assert/strict";
import { test } from "node:test";
import { CLIENT_COUNTS, GROUP_SIZES, makeLayout, populationAppearance } from "./galaxy.js";

for (const size of GROUP_SIZES) {
  test(`cada cliente pertenece a su grupo real de ${size} en todos los tamaños`, () => {
    for (const count of CLIENT_COUNTS) {
      const { groups, clients, stride, centers } = makeLayout(count, size);
      assert.equal(groups, count / size);
      assert.equal(clients.length, count * stride);
      assert.equal(centers.length, groups * stride);
      for (let index = 0; index < count; index++) {
        assert.equal(clients[index * stride + 3], Math.floor(index / size));
      }
    }
  });
}

test("la proyección fija es reproducible y reserva el origen para el servidor", () => {
  const layout = makeLayout(1000, 50);
  assert.deepEqual(layout, makeLayout(1000, 50));
  for (let group = 0; group < layout.groups; group++) {
    const [x, y, z] = layout.centers.subarray(group * layout.stride);
    assert.ok(Math.hypot(x, y, z) > 5);
    const offset = group * layout.groupSize * layout.stride;
    const firstClient = layout.clients.subarray(offset, offset + 3);
    assert.ok(Math.hypot(x - firstClient[0], y - firstClient[1], z - firstClient[2]) < 3);
    assert.notDeepEqual(firstClient, layout.clients.subarray(offset + layout.stride, offset + layout.stride + 3));
  }
});

test("los primeros clientes en registrarse tienen grupos repartidos por toda la galaxia", () => {
  const { groups, stride, centers } = makeLayout(100000, 50);
  const radii = Array.from({ length: groups }, (_, index) =>
    Math.hypot(centers[index * stride], centers[index * stride + 2]));
  const mean = radii.reduce((sum, radius) => sum + radius, 0) / groups;
  const middle = (groups - 1) / 2;
  let cross = 0, idsSquared = 0, radiiSquared = 0;
  for (const [index, radius] of radii.entries()) {
    const idDelta = index - middle;
    const radiusDelta = radius - mean;
    cross += idDelta * radiusDelta;
    idsSquared += idDelta ** 2;
    radiiSquared += radiusDelta ** 2;
  }
  assert.ok(Math.abs(cross / Math.sqrt(idsSquared * radiiSquared)) < 0.06);
  const sorted = radii.slice().sort((a, b) => a - b);
  const outer = sorted[groups * 3 / 4];
  const inner = sorted[groups / 4];
  const first = radii.slice(0, groups / 10);
  assert.ok(first.filter((r) => r >= outer).length >= first.length / 8);
  assert.ok(first.filter((r) => r <= inner).length >= first.length / 8);
});

test("aumenta el volumen visible y conserva luminancia por cliente al subir N", () => {
  const small = populationAppearance(5000);
  const large = populationAppearance(100000);
  assert.ok(large.thickness > 1.6 * small.thickness);
  assert.ok(large.spread > 1.25 * small.spread);
  assert.ok(large.exposure / small.exposure > 0.75);
  assert.ok(large.pointScale / small.pointScale > 0.8);
});
