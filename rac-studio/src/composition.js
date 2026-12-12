// Group framing stays independent of group ID, distance to the hub and PC.
export function groupFraming(separation, radius, size, verticalFov, aspect) {
  const tangent = Math.tan(verticalFov / 2);
  const spread = separation * (size >= 100 ? 0.38 : 0.33);
  const scale = Math.max(1, spread / radius);
  const extent = Math.max(radius, spread);
  const center = 0.59;
  const edge = Math.max(center * separation, (1 - center) * separation + extent);
  return {
    scale,
    center,
    distance: extent + Math.max(edge / (tangent * aspect * 0.88),
      extent / (tangent * 0.77)),
  };
}
