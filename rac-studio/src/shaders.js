const focusProjection = /* glsl */ `
  uniform float uDepth;
  uniform float uFocusAmount;
  uniform vec3 uFocusAnchor;
  uniform float uFocusScale;

  vec3 displayPoint(vec3 p, float selected) {
    p += (p - uFocusAnchor) * ((uFocusScale - 1.0) * selected * uFocusAmount);
    return p * vec3(1.0, uDepth, 1.0);
  }
`;

const nodeVertex = /* glsl */ `
  ${focusProjection}
  attribute float aGroup;
  #ifndef GROUP_MARKER
    attribute float aExpired;
    attribute vec3 aBaseColor;
  #endif
  uniform sampler2D uActivity;
  uniform vec2 uActivitySize;
  uniform float uFocus;
  uniform float uEmitter;
  uniform float uPixelRatio;
  uniform float uViewportScale;
  uniform float uDensityScale;
  uniform float uPopulationLight;
  uniform float uGroupPulse;
  uniform float uBreath;
  varying vec3 vColor;
  varying float vLight;
  varying float vRing;

  vec2 activity() {
    vec2 texel = vec2(mod(aGroup, uActivitySize.x), floor(aGroup / uActivitySize.x));
    return texture2D(uActivity, (texel + 0.5) / uActivitySize).rg;
  }

  void main() {
    #ifdef GROUP_MARKER
      vec2 event = activity();
      float energy = clamp(max(event.x, event.y) * uGroupPulse, 0.0, 1.0);
    #endif
    float focus = 1.0 - step(0.5, abs(uFocus - aGroup));
    float dim = mix(1.0, mix(0.035, 1.0, focus), uFocusAmount);
    vec3 world = displayPoint(position, focus);
    vec4 view = modelViewMatrix * vec4(world, 1.0);
    float perspective = 94.0 / max(5.0, -view.z);
    vec3 neutral = vec3(0.82, 0.83, 0.84);
    #ifdef GROUP_MARKER
      vec3 lit = mix(vec3(1.0, 0.96, 0.86), vec3(1.0, 0.67, 0.37), event.y / max(0.001, event.x + event.y));
      vColor = mix(neutral, lit, energy);
      float emphasis = energy * (1.0 - 0.78 * uFocusAmount);
      gl_PointSize = (14.0 + 26.0 * emphasis) * uPixelRatio * uViewportScale;
      vLight = 0.45 * emphasis * uBreath * dim;
      vRing = emphasis;
    #else
      vColor = mix(aBaseColor, vec3(1.0, 0.15, 0.23), aExpired);
      float seed = fract(sin(float(gl_VertexID) * 0.618 + 1.23) * 43758.5453);
      float rare = pow(seed, 9.0);
      float emitter = 1.0 - step(0.5, abs(uEmitter - float(gl_VertexID + 1)));
      float detail = focus * uFocusAmount;
      float size = (2.52 + 2.1 * rare) * uDensityScale;
      float apparent = clamp(size * perspective * uViewportScale, 1.02, 6.0);
      float focusSize = 6.0 + 1.25 * rare;
      gl_PointSize = max(max(5.1 * aExpired, 15.0 * emitter), mix(apparent, focusSize, detail)) * uPixelRatio;
      float depthLight = clamp(perspective, 0.51, 1.15);
      vLight = mix(mix((0.61 + rare * 0.5) * uPopulationLight * depthLight, 0.95, detail), 1.0, aExpired) * dim;
      vRing = emitter;
    #endif
    gl_Position = projectionMatrix * view;
  }
`;

export const pointsVertex = nodeVertex;
export const pointsFragment = /* glsl */ `
  uniform float uGlow;
  varying vec3 vColor;
  varying float vLight;
  varying float vRing;

  void main() {
    vec2 xy = 2.0 * gl_PointCoord - 1.0;
    float d2 = dot(xy, xy);
    float core = exp(-8.5 * d2);
    float halo = exp(-3.8 * d2) * (1.0 - smoothstep(0.50, 1.0, d2));
    #ifdef GROUP_MARKER
      float ring = exp(-160.0 * pow(abs(sqrt(d2) - 0.73), 2.0));
      core = mix(core, exp(-37.0 * d2) + 0.29 * ring, vRing);
    #else
      if (vRing > 0.5) {
        float ring = 1.0 - smoothstep(0.055, 0.16, abs(sqrt(d2) - 0.68));
        gl_FragColor = vec4(mix(vColor, vec3(0.91, 0.95, 1.0), ring), max(exp(-55.0 * d2), ring * 0.8) * vLight);
        return;
      }
    #endif
    gl_FragColor = vec4(vColor, vLight * (core + uGlow * 0.26 * halo));
  }
`;

export const haloVertex = /* glsl */ `
  attribute float aEnergy;
  attribute vec3 aBaseColor;
  uniform float uDepth;
  uniform float uPixelRatio;
  uniform float uViewportScale;
  varying float vEnergy;
  varying vec3 vColor;

  void main() {
    vec4 view = modelViewMatrix * vec4(position * vec3(1.0, uDepth, 1.0), 1.0);
    float distanceScale = clamp(115.0 / max(8.0, -view.z), 0.75, 1.3);
    gl_PointSize = (8.0 + 11.0 * aEnergy) * distanceScale * uPixelRatio * uViewportScale;
    gl_Position = projectionMatrix * view;
    vEnergy = aEnergy;
    vColor = aBaseColor;
  }
`;

export const haloFragment = /* glsl */ `
  varying float vEnergy;
  varying vec3 vColor;
  void main() {
    vec2 uv = 2.0 * gl_PointCoord - 1.0;
    float r = dot(uv, uv);
    float core = exp(-23.0 * r);
    float halo = 0.47 * exp(-5.0 * r) * (1.0 - smoothstep(0.5, 1.0, r));
    gl_FragColor = vec4(vColor, vEnergy * (0.8 * core + halo));
  }
`;

export const serverVertex = /* glsl */ `
  uniform float uPixelRatio;
  uniform float uViewportScale;
  uniform float uFocusAmount;
  void main() {
    gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
    gl_PointSize = mix(94.0, 76.0, uFocusAmount) * uPixelRatio * max(0.74, uViewportScale);
  }
`;

export const serverFragment = /* glsl */ `
  uniform float uGlow;
  uniform vec3 uServerActivity;
  uniform float uBreath;
  uniform float uFocusAmount;
  void main() {
    vec2 xy = 2.0 * gl_PointCoord - 1.0;
    float radius = length(xy);
    float energy = max(uServerActivity.z, max(uServerActivity.x, uServerActivity.y));
    float core = 1.0 - smoothstep(0.075, 0.132, radius);
    float ring = exp(-1450.0 * pow(abs(radius - 0.235), 2.0));
    float border = exp(-1700.0 * pow(abs(radius - (0.35 + 0.08 * energy)), 2.0));
    float fade = 1.0 - smoothstep(0.65, 1.0, radius);
    float halo = exp(-6.0 * radius) * fade * (0.49 + 0.43 * energy) * uGlow;
    vec3 light = mix(vec3(1.0, 0.97, 0.91), vec3(1.0, 0.72, 0.44), 0.58 * uServerActivity.y);
    light = mix(light, vec3(0.75, 0.48, 1.0), 0.85 * uServerActivity.z);
    float opacity = 0.83 * core + 0.46 * ring + uBreath * (0.16 * border + halo * 0.72);
    opacity *= mix(1.0, 0.86, uFocusAmount);
    gl_FragColor = vec4(light, opacity);
  }
`;

export const trafficVertex = /* glsl */ `
  ${focusProjection}
  attribute vec3 aFrom;
  attribute vec3 aTo;
  attribute float aStarted;
  attribute float aKind;
  attribute float aGroup;
  attribute float aSpread;
  attribute float aRecordedFlight;
  uniform float uTime;
  uniform float uFocus;
  uniform vec2 uViewport;
  uniform vec3 uFlight;
  uniform float uTrails;
  varying float vProgress;
  varying float vAlong;
  varying float vSide;
  varying float vKind;
  varying float vFlight;
  varying float vDim;
  varying float vHub;
  varying float vLength;
  varying float vDestination;

  void main() {
    float flight = aKind < 1.5 ? uFlight.x : aKind < 3.5 ? uFlight.y : uFlight.z;
    if (aRecordedFlight > 0.0) flight = aRecordedFlight;
    bool receipt = aRecordedFlight == -1.0;
    float progress = receipt ? 1.0 + (uTime - aStarted) / flight : (uTime - aStarted) / flight;
    float selected = 1.0 - step(0.5, abs(uFocus - aGroup));
    bool inbound = aKind == 0.0 || aKind == 2.0 || aKind == 4.0;
    vec3 from = displayPoint(aFrom, inbound ? selected : 0.0);
    vec3 to = displayPoint(aTo, inbound ? 0.0 : selected);
    vec3 delta = to - from;
    float span = length(delta);
    float head = clamp(progress, 0.0, aRecordedFlight == -2.0 ? 0.86 : 1.0);
    // Tessellate only the visible section behind the advancing head.
    float tail = mix(0.045, 0.20, uTrails) * mix(0.85, 1.0, uFocusAmount);
    float t = mix(max(0.0, head - tail), min(1.0, head + 0.028), position.y);
    vDestination = aRecordedFlight == -2.0 ? 0.86 : 1.0;
    float arc = aKind < 0.5 ? 0.11 : aKind < 1.5 ? -0.085 : aKind < 2.5 ? 0.23 : aKind < 3.5 ? -0.22 : 0.32;
    float curve = aKind < 1.5 ? 0.08 : 0.15;
    vec3 bend = vec3(-delta.z * curve, span * (arc + aSpread), delta.x * curve);
    vec3 p = t <= 0.0 ? from : t >= 1.0 ? to : mix(from, to, t) + sin(t * 3.14159) * bend;
    vec3 ahead = p + (delta + cos(t * 3.14159) * 3.14159 * bend) * 0.015;

    mat4 projection = projectionMatrix * modelViewMatrix;
    vec4 clip = projection * vec4(p, 1.0);
    vec4 next = projection * vec4(ahead, 1.0);
    vec2 tangent = (next.xy / max(0.15, next.w) - clip.xy / max(0.15, clip.w)) * uViewport;
    vec2 normal = normalize(vec2(-tangent.y, tangent.x) + vec2(0.0001, 0.0));
    float width = mix(1.48, 2.52, uFocusAmount) * (aKind == 2.0 ? 0.88 : 1.0)
      * clamp(105.0 / max(30.0, clip.w), 0.72, 1.2);
    clip.xy += normal * position.x * width * 2.0 / uViewport * clip.w;

    vFlight = flight;
    vProgress = progress;
    vAlong = t;
    vSide = position.x;
    vKind = aKind;
    vDim = mix(1.0, mix(0.1, 1.0, selected), uFocusAmount);
    vHub = (inbound ? 1.0 - t : t) * span;
    vLength = tail;
    gl_Position = clip;
  }
`;

export const trafficFragment = /* glsl */ `
  uniform float uTrailExposure;
  uniform float uGlow;
  uniform float uFade;
  uniform float uFocusAmount;
  varying float vProgress;
  varying float vAlong;
  varying float vSide;
  varying float vKind;
  varying float vFlight;
  varying float vDim;
  varying float vHub;
  varying float vLength;
  varying float vDestination;

  void main() {
    if (vProgress < 0.0) discard;
    float distance = min(vProgress, vDestination) - vAlong;
    bool ack = vKind > 1.5 && vKind < 2.5;
    bool metrics = vKind > 3.5;
    float dash = ack ? mix(0.04, 1.0, smoothstep(0.27, 0.58, fract(vAlong * 24.0))) : 1.0;
    float tail = smoothstep(-0.012, 0.019, distance) * (1.0 - smoothstep(0.018, vLength, distance));
    float head = 1.0 - smoothstep(0.005, metrics ? 0.027 : 0.019, abs(distance));
    if (metrics) head = max(head, 0.65 * (1.0 - smoothstep(0.005, 0.016, abs(distance - 0.038))));
    float arrival = max(0.0, vProgress - 1.0) * vFlight;
    float fade = smoothstep(0.0, 0.10, vProgress) * (1.0 - smoothstep(0.0, uFade, arrival));
    float side = abs(vSide);
    float core = 1.0 - smoothstep(0.08, 0.64, side);
    float halo = (1.0 - smoothstep(0.18, 1.0, side)) * uGlow * 0.12;
    vec3 color = vKind < 0.5 ? vec3(0.77, 0.87, 0.99)
      : vKind < 1.5 ? vec3(0.39, 0.64, 0.96)
      : vKind < 2.5 ? vec3(0.94, 0.61, 0.28)
      : vKind < 3.5 ? vec3(0.98, 0.79, 0.44) : vec3(0.83, 0.44, 0.98);
    float alpha = (tail * dash * 0.43 + head * 0.62) * core + (tail + head) * halo;
    float hub = smoothstep(0.45, mix(7.5, 3.2, uFocusAmount), vHub);
    float brightness = vKind < 1.5 ? 1.24 : 1.0;
    gl_FragColor = vec4(color, alpha * brightness * fade * hub * vDim * uTrailExposure);
  }
`;
