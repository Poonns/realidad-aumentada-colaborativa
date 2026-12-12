// The report uses one-based client and group IDs. The scene indexes groups from zero.
export function selectExpiration(scene, row) {
  if (row.group === null) return false;
  scene.highlightExpiration(row.client, row.pendingIds ?? []);
  scene.focus(row.group - 1);
  return true;
}

export function inspectionVertices(layout, ids, vertices = new Float32Array(ids.length * 3)) {
  for (const [index, id] of ids.entries()) {
    const offset = (id - 1) * layout.stride;
    vertices.set(layout.clients.subarray(offset, offset + 3), index * 3);
  }
  return vertices;
}
