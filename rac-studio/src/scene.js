import * as THREE from "three";
import { OrbitControls } from "three/addons/controls/OrbitControls.js";
import { groupFraming } from "./composition.js";
import { makeLayout } from "./galaxy.js";
import { writeOriginColors } from "./origins.js";
import { REPLAY_FLIGHT_SECONDS, REPLAY_FADE_SECONDS, projectPositionAxis } from "./replay.js";
import { inspectionVertices } from "./inspection.js";
import { ACK, FADE_SECONDS, FLIGHT_SECONDS, METRICS, POSITION, SERVER, ackReturnSpread, groupOf, trailStyle, validLeg, writeLegEndpoints } from "./traffic.js";
import { pointsVertex, pointsFragment, haloVertex, haloFragment, serverVertex, serverFragment,
  trafficVertex, trafficFragment } from "./shaders.js";
import { MAX_CLIENT_HALOS, activityBudget, activityStrength } from "./visual-activity.js";
import { INITIAL_TRAILS, MAX_TRAILS } from "./trail-quality.js";
import { REPLAY_GROUP_SECONDS, REPLAY_HALO_SECONDS } from "./replay-activity.js";

const ACTIVITY_WIDTH = 128;
const LEG_STRIDE = 11;
const HALO_STRIDE = 7;
const FOCUS_TRANSITION = 0.62;

function nodeGeometry(values, stride) {
  const buffer = new THREE.InterleavedBuffer(values, stride);
  const geometry = new THREE.BufferGeometry();
  geometry.setAttribute("position", new THREE.InterleavedBufferAttribute(buffer, 3, 0));
  geometry.setAttribute("aGroup", new THREE.InterleavedBufferAttribute(buffer, 1, 3));
  return geometry;
}

function trafficGeometry(buffer) {
  const geometry = new THREE.InstancedBufferGeometry();
  const segments = 12;
  const strip = [];
  const indices = [];
  for (let step = 0; step <= segments; step++) {
    strip.push(-1, step / segments, 0, 1, step / segments, 0);
    if (step === segments) break;
    const base = step * 2;
    indices.push(base, base + 1, base + 2, base + 1, base + 3, base + 2);
  }
  geometry.setAttribute("position", new THREE.Float32BufferAttribute(strip, 3));
  geometry.setIndex(indices);
  geometry.setAttribute("aFrom", new THREE.InterleavedBufferAttribute(buffer, 3, 0));
  geometry.setAttribute("aTo", new THREE.InterleavedBufferAttribute(buffer, 3, 3));
  geometry.setAttribute("aStarted", new THREE.InterleavedBufferAttribute(buffer, 1, 6));
  geometry.setAttribute("aKind", new THREE.InterleavedBufferAttribute(buffer, 1, 7));
  geometry.setAttribute("aGroup", new THREE.InterleavedBufferAttribute(buffer, 1, 8));
  geometry.setAttribute("aSpread", new THREE.InterleavedBufferAttribute(buffer, 1, 9));
  geometry.setAttribute("aRecordedFlight", new THREE.InterleavedBufferAttribute(buffer, 1, 10));
  geometry.instanceCount = 0;
  return geometry;
}

function inspectionLayer(color, size, texture) {
  const material = new THREE.PointsMaterial({
    color, size, map: texture, sizeAttenuation: false,
    transparent: true, depthTest: false, depthWrite: false,
  });
  const points = new THREE.Points(new THREE.BufferGeometry(), material);
  points.renderOrder = 10;
  return points;
}

function inspectionTexture() {
  const canvas = document.createElement("canvas");
  canvas.width = canvas.height = 48;
  const context = canvas.getContext("2d");
  const radial = context.createRadialGradient(24, 24, 0, 24, 24, 24);
  radial.addColorStop(0, "rgba(255,255,255,0.92)");
  radial.addColorStop(0.21, "rgba(255,255,255,0.82)");
  radial.addColorStop(0.38, "rgba(255,255,255,0)");
  radial.addColorStop(0.62, "rgba(255,255,255,0)");
  radial.addColorStop(0.71, "rgba(255,255,255,0.9)");
  radial.addColorStop(0.81, "rgba(255,255,255,0.1)");
  radial.addColorStop(1, "rgba(255,255,255,0)");
  context.fillStyle = radial;
  context.fillRect(0, 0, 48, 48);
  return new THREE.CanvasTexture(canvas);
}

export class GalaxyScene {
  #renderer;
  #canvas;
  #label;
  #emitterLabel;
  #world = new THREE.Scene();
  #camera = new THREE.PerspectiveCamera(42, 1, 0.15, 400);
  #controls;
  #autoOrbit = false;
  #comparing = false;
  #uniforms = {
    uTime: { value: 0 },
    uDepth: { value: 1 },
    uGlow: { value: 0.8 },
    uTrails: { value: 0.7 },
    uTrailExposure: { value: 1 },
    uFocus: { value: -1 },
    uFocusAmount: { value: 0 },
    uFocusAnchor: { value: new THREE.Vector3() },
    uFocusScale: { value: 1 },
    uEmitter: { value: -1 },
    uPixelRatio: { value: 1 },
    uViewportScale: { value: 1 },
    uViewport: { value: new THREE.Vector2(1, 1) },
    uDensityScale: { value: 1 },
    uPopulationLight: { value: 1 },
    uFlight: { value: new THREE.Vector3() },
    uFade: { value: FADE_SECONDS },
    uGroupPulse: { value: 0.75 },
    uBreath: { value: 1 },
    uActivity: { value: null },
    uActivitySize: { value: new THREE.Vector2(ACTIVITY_WIDTH, 1) },
    uServerActivity: { value: new THREE.Vector3() },
  };
  #clients;
  #clientColors;
  #expiryFlags;
  #groups;
  #halos;
  #haloBuffer = new THREE.InterleavedBuffer(new Float32Array(MAX_CLIENT_HALOS * HALO_STRIDE), HALO_STRIDE);
  #seenHalos = new Set();
  #effects = { halos: true, groups: true, intensity: 0.75, light: false, breathe: true };
  #budget;
  #visualSeconds = 0;
  #visualDirty = true;
  #groupsLit = false;
  #replay = null;
  #replayFinished = false;
  #traffic;
  #trafficBuffer = new THREE.InstancedInterleavedBuffer(new Float32Array(MAX_TRAILS * LEG_STRIDE), LEG_STRIDE);
  #active = [];
  #drawn = new Uint32Array(5);
  #moved;
  #trailGroups;
  #trailLimit = INITIAL_TRAILS;
  #trafficChanged = false;
  #receive = (event) => this.addLeg(event);
  #layout;
  #inspection;
  #inspectionIds;
  #recordedBase;
  #flight = FLIGHT_SECONDS;
  #timeScale = 1;
  #projectedCenter = new THREE.Vector3();
  #target = new THREE.Vector3();
  #direction = new THREE.Vector3();
  #focusStart = new THREE.Vector3();
  #focusOffset = new THREE.Vector3();
  #focusRotation = new THREE.Quaternion();
  #turn = new THREE.Quaternion();
  #overviewPosition = new THREE.Vector3(24, 50, 103);
  #focusStartAmount = 0;
  #focusElapsed = Infinity;
  #leavingFocus = false;
  #focusStartDistance = 0;
  #focusDistance = 0;
  #resolution = 1;
  speed = 1;
  paused = false;
  bufferBytes = 0;

  constructor(canvas, serverLabel, emitterLabel) {
    this.#canvas = canvas;
    this.#label = serverLabel;
    this.#emitterLabel = emitterLabel;
    this.#renderer = new THREE.WebGLRenderer({ canvas, antialias: false, powerPreference: "high-performance" });
    this.#renderer.setClearColor(0x06070b);
    this.#camera.position.copy(this.#overviewPosition);
    this.#controls = new OrbitControls(this.#camera, canvas);
    this.#controls.enableDamping = true;
    this.#controls.enablePan = false;
    this.#controls.minDistance = 2.7;
    this.#controls.maxDistance = 190;
    this.#controls.update();
    this.#controls.saveState();

    const settings = {
      uniforms: this.#uniforms,
      transparent: true,
      depthTest: false,
      depthWrite: false,
      blending: THREE.AdditiveBlending,
      toneMapped: false,
    };
    const nodes = { ...settings, vertexShader: pointsVertex, fragmentShader: pointsFragment };
    this.#clients = new THREE.Points(new THREE.BufferGeometry(), new THREE.ShaderMaterial(nodes));
    this.#groups = new THREE.Points(new THREE.BufferGeometry(), new THREE.ShaderMaterial({
      ...nodes, defines: { GROUP_MARKER: 1 },
    }));
    this.#haloBuffer.setUsage(THREE.DynamicDrawUsage);
    const haloGeometry = new THREE.BufferGeometry()
      .setAttribute("position", new THREE.InterleavedBufferAttribute(this.#haloBuffer, 3, 0))
      .setAttribute("aEnergy", new THREE.InterleavedBufferAttribute(this.#haloBuffer, 1, 3))
      .setAttribute("aBaseColor", new THREE.InterleavedBufferAttribute(this.#haloBuffer, 3, 4));
    this.#halos = new THREE.Points(haloGeometry, new THREE.ShaderMaterial({
      ...settings, vertexShader: haloVertex, fragmentShader: haloFragment,
    }));
    this.#halos.visible = false;
    this.#trafficBuffer.setUsage(THREE.DynamicDrawUsage);
    this.#traffic = new THREE.Mesh(trafficGeometry(this.#trafficBuffer), new THREE.ShaderMaterial({
      ...settings, blending: THREE.NormalBlending, side: THREE.DoubleSide, forceSinglePass: true,
      vertexShader: trafficVertex, fragmentShader: trafficFragment,
    }));
    const center = new THREE.BufferGeometry().setAttribute("position", new THREE.Float32BufferAttribute([0, 0, 0], 3));
    const server = new THREE.Points(center, new THREE.ShaderMaterial({
      ...settings, vertexShader: serverVertex, fragmentShader: serverFragment,
    }));
    this.#traffic.renderOrder = 0;
    this.#groups.renderOrder = 1;
    this.#halos.renderOrder = 2;
    this.#clients.renderOrder = 3;
    server.renderOrder = 4;
    for (const object of [this.#clients, this.#groups, this.#halos, this.#traffic, server]) {
      object.frustumCulled = false;
      this.#world.add(object);
    }
    new ResizeObserver(() => this.resize()).observe(canvas);
    this.resize();
  }

  resize() {
    const width = this.#canvas.clientWidth;
    const height = this.#canvas.clientHeight;
    if (!width || !height) return;
    const ratio = Math.min(window.devicePixelRatio, this.#resolution);
    this.#renderer.setPixelRatio(ratio);
    this.#renderer.setSize(width, height, false);
    this.#uniforms.uPixelRatio.value = ratio;
    this.#uniforms.uViewportScale.value = Math.min(1, Math.sqrt(height / 485));
    this.#uniforms.uViewport.value.set(width, height);
    this.#camera.aspect = width / height;
    this.#camera.fov = THREE.MathUtils.radToDeg(2 * Math.atan(Math.tan(42 * Math.PI / 360) * Math.max(1, 1.27 / this.#camera.aspect)));
    this.#camera.updateProjectionMatrix();
    const group = this.#uniforms.uFocus.value;
    if (group >= 0 && !this.#leavingFocus) this.focus(group, true);
  }

  get drawingSize() {
    return [this.#canvas.width, this.#canvas.height];
  }

  get trailLimit() { return this.#trailLimit; }

  set trailLimit(value) {
    if (Number.isInteger(value) && value > 0) this.#trailLimit = Math.min(MAX_TRAILS, value);
  }

  get renderedTrails() { return this.#traffic.geometry.instanceCount; }
  get trailDemand() { return this.renderedTrails > 0 && this.#replay?.trailDemand === true; }

  set resolution(value) {
    this.#resolution = value;
    this.resize();
  }

  setOrbit(enabled, degreesPerSecond) {
    this.#autoOrbit = enabled;
    this.#controls.autoRotateSpeed = degreesPerSecond / 6;
  }

  setComparing(comparing) {
    this.#comparing = comparing;
    this.#visualDirty = true;
  }

  set effects(options) {
    this.#effects = options;
    this.#budget = activityBudget(this.#layout.count, options.light);
    this.#visualDirty = true;
  }

  get inspecting() {
    return this.#comparing || this.#uniforms.uFocus.value >= 0;
  }

  get orbiting() {
    return this.#autoOrbit && !this.inspecting && !this.#replayFinished;
  }

  set appearance({ depth, glow, trails }) {
    const depthChanged = this.#uniforms.uDepth.value !== depth;
    this.#uniforms.uDepth.value = depth;
    this.#uniforms.uGlow.value = glow;
    this.#uniforms.uTrails.value = trails;
    const group = this.#uniforms.uFocus.value;
    if (depthChanged && group >= 0 && !this.#leavingFocus) this.focus(group, true);
  }

  setLayout(count, groupSize, origins) {
    const layout = makeLayout(count, groupSize);
    this.#clients.geometry.dispose();
    this.#groups.geometry.dispose();
    this.#uniforms.uActivity.value?.dispose();
    this.#expiryFlags = new THREE.BufferAttribute(new Uint8Array(count), 1).setUsage(THREE.DynamicDrawUsage);
    this.#clientColors = new THREE.BufferAttribute(new Uint8Array(count * 3), 3, true);
    this.setOriginColors(origins);
    this.#clients.geometry = nodeGeometry(layout.clients, layout.stride)
      .setAttribute("aExpired", this.#expiryFlags)
      .setAttribute("aBaseColor", this.#clientColors);
    this.#groups.geometry = nodeGeometry(layout.centers, layout.stride);
    this.#layout = layout;
    this.#moved = new Uint8Array(count + 1);
    this.#trailGroups = new Uint8Array(layout.groups);
    this.#recordedBase = null;
    this.#budget = activityBudget(count, this.#effects.light);
    this.#setTrafficStyle(FLIGHT_SECONDS, FADE_SECONDS);
    const rows = Math.ceil(layout.groups / ACTIVITY_WIDTH);
    const activity = new THREE.DataTexture(new Uint8Array(2 * ACTIVITY_WIDTH * rows), ACTIVITY_WIDTH, rows, THREE.RGFormat);
    this.#uniforms.uActivity.value = activity;
    this.#uniforms.uActivitySize.value.set(ACTIVITY_WIDTH, rows);
    this.#uniforms.uDensityScale.value = layout.appearance.pointScale;
    this.#uniforms.uPopulationLight.value = layout.appearance.exposure;
    const ribbon = this.#traffic.geometry;
    this.bufferBytes = layout.clients.byteLength + layout.centers.byteLength + this.#trafficBuffer.array.byteLength
      + ribbon.attributes.position.array.byteLength + ribbon.index.array.byteLength + this.#haloBuffer.array.byteLength
      + this.#expiryFlags.array.byteLength + this.#clientColors.array.byteLength + 12;
    this.clearTraffic();
    this.clearExpiration();
    this.resetView(true);
    return layout.groups;
  }

  setOriginColors(origins) {
    writeOriginColors(this.#clientColors.array, origins);
    this.#clientColors.needsUpdate = true;
    this.#visualDirty = true;
  }

  addLeg(event) {
    const { count, groupSize } = this.#layout;
    if (this.#active.length >= this.#trailLimit || !validLeg(event, count, groupSize, this.#replay?.start ?? 0)) return false;
    this.#active.push(event);
    this.#trafficChanged = true;
    return true;
  }

  focus(group, reframe = false) {
    if (!Number.isInteger(group) || group < 0 || group >= this.#layout.groups) return;
    if (!reframe && this.#uniforms.uFocus.value === group && !this.#leavingFocus) return;
    this.#uniforms.uFocus.value = group;
    const { centers, clients, groupSize, stride } = this.#layout;
    const anchor = this.#uniforms.uFocusAnchor.value.fromArray(centers, group * stride);
    const depth = this.#uniforms.uDepth.value;
    let radius = 0;
    const first = group * groupSize * stride;
    for (let offset = first; offset < first + groupSize * stride; offset += stride) {
      radius = Math.max(radius, Math.hypot(clients[offset] - anchor.x, depth * (clients[offset + 1] - anchor.y),
        clients[offset + 2] - anchor.z));
    }
    this.#target.set(anchor.x, anchor.y * depth, anchor.z);
    const framing = groupFraming(this.#target.length(), radius + 0.8, groupSize,
      THREE.MathUtils.degToRad(this.#camera.fov), this.#camera.aspect);
    this.#uniforms.uFocusScale.value = framing.scale;
    // View across the route so the server and group cannot overlap along the camera axis.
    this.#direction.set(-this.#target.z, 0, this.#target.x).normalize();
    this.#direction.y = 0.30;
    this.#direction.normalize();
    this.#target.multiplyScalar(framing.center);
    this.#beginFocus(false, framing.distance);
  }

  #beginFocus(leaving, distance) {
    this.#leavingFocus = leaving;
    this.#visualDirty = true;
    this.#focusElapsed = 0;
    this.#focusStartAmount = this.#uniforms.uFocusAmount.value;
    this.#focusStart.copy(this.#controls.target);
    this.#focusOffset.copy(this.#camera.position).sub(this.#focusStart);
    this.#focusStartDistance = this.#focusOffset.length();
    this.#focusRotation.setFromUnitVectors(this.#focusOffset.normalize(), this.#direction);
    this.#focusDistance = distance;
  }

  pickFocusedClient(clientX, clientY) {
    const group = this.#uniforms.uFocus.value;
    if (!this.#replay || group < 0) return null;
    const bounds = this.#canvas.getBoundingClientRect();
    const { stride, groupSize } = this.#layout;
    const point = this.#projectedCenter;
    let best = 10 ** 2, id = null;
    for (let index = group * groupSize; index < (group + 1) * groupSize; index++) {
      const start = index * stride;
      this.#projectClient(point, start);
      if (Math.abs(point.z) > 1) continue;
      const distance = (bounds.left + (point.x + 1) * bounds.width / 2 - clientX) ** 2
        + (bounds.top + (1 - point.y) * bounds.height / 2 - clientY) ** 2;
      if (distance < best) { best = distance; id = index + 1; }
    }
    return id;
  }

  #setTrafficStyle(flight, fade, timeScale = 1) {
    this.#flight = flight;
    this.#timeScale = timeScale;
    this.#uniforms.uFlight.value.set(flight[POSITION], flight[ACK], flight[METRICS]).multiplyScalar(timeScale);
    this.#uniforms.uFade.value = fade * timeScale;
  }

  presentRecording(time, { ids, offsets, count }, legs, timeline, expiry, finished, timeScale = 1) {
    this.#replay = timeline;
    this.#replayFinished = finished;
    const layout = this.#layout;
    const buffer = this.#clients.geometry.attributes.position.data;
    if (!this.#recordedBase) {
      this.#recordedBase = layout.clients.slice();
    }
    if (this.#flight !== REPLAY_FLIGHT_SECONDS || this.#timeScale !== timeScale) {
      this.#setTrafficStyle(REPLAY_FLIGHT_SECONDS, REPLAY_FADE_SECONDS, timeScale);
    }
    const sparse = count < 1024;
    for (let slot = 0; slot < count; slot++) {
      const offset = (ids[slot] - 1) * layout.stride;
      this.#moved[ids[slot]] = 1;
      for (let axis = 0; axis < 3; axis++) {
        layout.clients[offset + axis] = this.#recordedBase[offset + axis] + offsets[slot * 3 + axis];
      }
      if (sparse) buffer.addUpdateRange(offset, 3);
    }
    if (!sparse) {
      buffer.clearUpdateRanges();
      buffer.addUpdateRange(0, buffer.array.length);
    }
    if (count) {
      buffer.needsUpdate = true;
      if (this.#inspection?.visible) {
        for (const [index, ids] of this.#inspectionIds.entries()) {
          const attribute = this.#inspection.children[index].geometry.attributes.position;
          inspectionVertices(layout, ids, attribute.array);
          attribute.needsUpdate = true;
        }
      }
    }
    if (expiry.ids.length) {
      this.#expiryFlags.clearUpdateRanges();
      const sparse = expiry.ids.length < 256;
      for (const id of expiry.ids) {
        this.#expiryFlags.array[id - 1] = Number(expiry.expired);
        if (sparse) this.#expiryFlags.addUpdateRange(id - 1, 1);
      }
      if (!sparse) this.#expiryFlags.addUpdateRange(0, this.#expiryFlags.count);
      this.#expiryFlags.needsUpdate = true;
    }
    this.#uniforms.uTime.value = time;
    this.#syncRecordingTrails(legs, time);
    for (let slot = 0; slot < count; slot++) this.#moved[ids[slot]] = 0;
    this.#updateTraffic();
    return this.#drawn;
  }

  highlightExpiration(client, pendingIds, emitterColor = 0xff515c) {
    if (!this.#inspection) {
      const texture = inspectionTexture();
      this.#inspection = new THREE.Group().add(
        inspectionLayer(0xff515c, 18, texture),
        inspectionLayer(0xffb755, 13, texture),
      );
      const proposal = inspectionLayer(0xbbdcff, 12, texture);
      proposal.material.opacity = 0.48;
      proposal.geometry.setAttribute("position", new THREE.BufferAttribute(new Float32Array(3), 3));
      proposal.frustumCulled = false;
      proposal.visible = false;
      this.#inspection.add(proposal);
      this.#world.add(this.#inspection);
    }
    this.#inspectionIds = [[client], pendingIds];
    this.#inspection.children[0].material.color.setHex(emitterColor);
    for (const [index, ids] of this.#inspectionIds.entries()) {
      const layer = this.#inspection.children[index];
      layer.geometry.dispose();
      const vertices = inspectionVertices(this.#layout, ids);
      layer.geometry = new THREE.BufferGeometry().setAttribute("position", new THREE.BufferAttribute(vertices, 3));
      layer.visible = ids.length > 0;
      layer.frustumCulled = false;
    }
    this.#inspection.visible = true;
  }

  setInspectionEmitter(color) {
    this.#inspection?.children[0].material.color.setHex(color);
  }

  clearExpiration() {
    this.showProposal(null);
    if (this.#inspection) this.#inspection.visible = false;
  }

  resetView(immediate = false) {
    if (!immediate && this.#uniforms.uFocus.value >= 0) {
      this.#target.set(0, 0, 0);
      this.#direction.copy(this.#overviewPosition).normalize();
      this.#beginFocus(true, this.#overviewPosition.length());
      return;
    }
    this.#uniforms.uFocus.value = -1;
    this.#uniforms.uFocusAmount.value = 0;
    this.#uniforms.uEmitter.value = -1;
    this.#leavingFocus = false;
    this.#visualDirty = true;
    this.#focusElapsed = Infinity;
    this.#controls.reset();
  }

  clearTraffic() {
    this.#replay = null;
    this.#replayFinished = false;
    this.#uniforms.uTime.value = 0;
    this.#active.length = 0;
    this.#trafficChanged = true;
    this.#updateTraffic();
  }

  render(dt, source) {
    if (source && !this.paused) {
      this.#uniforms.uTime.value += dt * this.speed;
      source.advance(this.#uniforms.uTime.value, this.#receive);
      this.#updateTraffic();
    }
    if (this.#visualDirty) this.#updateTraffic();
    this.#visualSeconds += dt;
    const { intensity, breathe } = this.#effects;
    const ornamentTime = this.#replay ? this.#uniforms.uTime.value : this.#visualSeconds;
    this.#uniforms.uBreath.value = breathe && !this.inspecting && !this.#replayFinished
      ? 1 + 0.065 * intensity * Math.sin(ornamentTime * 0.94) : 1;
    this.#trackFocus(dt);
    this.#positionInspection();
    this.#controls.autoRotate = this.orbiting;
    this.#controls.update(dt);
    this.#renderer.render(this.#world, this.#camera);
    this.#updateLabel();
    this.#updateEmitterLabel();
  }

  #updateTraffic() {
    const time = this.#uniforms.uTime.value;
    const texture = this.#uniforms.uActivity.value;
    const server = this.#uniforms.uServerActivity.value;
    const fade = this.#uniforms.uFade.value;
    server.set(0, 0, 0);
    let count = 0;
    let emitter = -1;
    let latest = -Infinity;
    const focus = this.#uniforms.uFocus.value;
    if (this.#replay && !this.#replayFinished) {
      server.z = activityStrength(this.#replay.metricsReceiptAge(time, fade, focus, this.#layout.groupSize), fade);
    }
    const trackEmitter = focus >= 0 && !this.#leavingFocus && !this.#inspection?.visible;
    for (const event of this.#active) {
      const age = time - event.at;
      const arrival = age - this.#flight[event.kind] * this.#timeScale;
      if (!this.#replay) {
        if (arrival >= fade || count === this.#trailLimit) continue;
        this.#active[count++] = event;
      }
      if (!this.#replay || event.serverObserved) {
        const channel = event.kind === METRICS ? "z" : event.kind === ACK ? "y" : "x";
        const serverPulse = activityStrength(!this.#replay && event.to === SERVER ? arrival : age, fade);
        server[channel] = Math.max(server[channel], serverPulse);
      }
      if (trackEmitter && event.kind === POSITION && event.to === SERVER && event.at > latest
          && groupOf(event.clientId, this.#layout.groupSize) === focus && !this.#expiryFlags.array[event.clientId - 1]) {
        latest = event.at;
        emitter = event.clientId;
      }
    }
    this.#uniforms.uEmitter.value = emitter;
    if (!this.#replay) {
      this.#trafficChanged ||= count !== this.#active.length;
      this.#active.length = count;
    }
    this.#paintActivity(time, texture);
    if (this.#trafficChanged) this.#uploadLegs();
  }

  #paintActivity(time, texture) {
    const { halos, groups, intensity } = this.#effects;
    const { halos: limit, samples, level } = this.#budget;
    const haloEnabled = halos && intensity > 0 && !this.inspecting;
    const groupEnabled = groups && intensity > 0;
    this.#uniforms.uGroupPulse.value = groupEnabled ? intensity * level * (this.inspecting ? 0.2 : 1) : 0;
    const pixels = texture.image.data;
    if (groupEnabled || this.#groupsLit) pixels.fill(0);
    let groupsLit = false;
    let count = 0;
    const clientWindow = this.#replay ? REPLAY_HALO_SECONDS * this.#timeScale : 0.28 * this.speed;
    const groupWindow = this.#replay ? REPLAY_GROUP_SECONDS * this.#timeScale : 0.64 * this.speed;
    const points = this.#haloBuffer.array;
    const colors = this.#clientColors.array;
    const { clients, groupSize, stride } = this.#layout;
    this.#seenHalos.clear();

    const markGroup = (group, age, channel, density = 1) => {
      const pulse = Math.round(255 * density * activityStrength(age, groupWindow));
      if (!pulse) return;
      const offset = group * 2 + channel;
      pixels[offset] = Math.max(pixels[offset], pulse);
      groupsLit = true;
    };
    const markClient = (id, age) => {
      if (count === limit || this.#seenHalos.has(id)) return;
      const energy = activityStrength(age, clientWindow) * intensity;
      if (!energy) return;
      this.#seenHalos.add(id);
      const from = (id - 1) * stride;
      const color = (id - 1) * 3;
      const to = count++ * HALO_STRIDE;
      for (let axis = 0; axis < 3; axis++) {
        points[to + axis] = clients[from + axis];
        points[to + 4 + axis] = colors[color + axis] / 255;
      }
      points[to + 3] = energy;
    };

    if (this.#replay && !this.#replayFinished) {
      if (groupEnabled) this.#replay.visitNetworkActivity(time, (group, age, count, channel) => {
        const density = 0.54 + 0.46 * Math.min(1, Math.log2(count) / 5);
        markGroup(group, age, channel, density);
      }, this.#timeScale);
      if (haloEnabled) this.#replay.visitPositionActivity(time, clientWindow, samples, (id, group, age, moves) => {
        if (moves && !this.#expiryFlags.array[id - 1]) markClient(id, age);
      });
    } else if (!this.#replay) {
      for (const event of this.#active) {
        const age = time - event.at;
        if (groupEnabled && event.kind !== METRICS) markGroup(groupOf(event.clientId, groupSize), age, Number(event.kind === ACK));
        if (haloEnabled && event.kind === POSITION && event.to === SERVER) markClient(event.from, age);
      }
    }

    if (groupsLit || this.#groupsLit) texture.needsUpdate = true;
    this.#groupsLit = groupsLit;
    this.#halos.visible = count > 0;
    this.#halos.geometry.setDrawRange(0, count);
    if (count) {
      this.#haloBuffer.clearUpdateRanges();
      this.#haloBuffer.addUpdateRange(0, count * HALO_STRIDE);
      this.#haloBuffer.needsUpdate = true;
    }
    this.#visualDirty = false;
  }

  #syncRecordingTrails(legs, time) {
    const active = this.#active;
    const { count, groupSize, clients, stride } = this.#layout;
    const buffer = this.#trafficBuffer.array;
    const fade = this.#uniforms.uFade.value;
    this.#drawn.fill(0);
    const groups = this.#trailGroups;
    groups.fill(0);
    let first = Infinity, last = 0, next = 0, occupied = 0;
    for (const event of legs) {
      if (next === this.#trailLimit) break;
      const flight = event.flight ?? this.#flight[event.kind] * this.#timeScale;
      if (time < event.at || time >= event.at + flight + fade) continue;
      const changed = event !== active[next];
      if (changed && !validLeg(event, count, groupSize, this.#replay.start)) continue;
      const style = trailStyle(event);
      this.#drawn[style]++;
      const offset = next * LEG_STRIDE;
      if (changed || this.#moved[event.from] || this.#moved[event.to]) {
        writeLegEndpoints(buffer, offset, event, clients, stride);
        if (changed) {
          buffer[offset + 6] = event.at;
          buffer[offset + 7] = style;
          buffer[offset + 8] = groupOf(event.clientId, groupSize);
          buffer[offset + 9] = ackReturnSpread(event, groupSize);
          buffer[offset + 10] = event.receiptOnly ? -1 : event.offerOnly ? -2 : event.flight ?? 0;
          active[next] = event;
        }
        first = Math.min(first, next);
        last = next + 1;
      }
      const group = buffer[offset + 8];
      if (!groups[group]) {
        groups[group] = 1;
        occupied++;
      }
      next++;
    }
    // Keep dense routes translucent while retaining every admitted instance.
    this.#uniforms.uTrailExposure.value = next ? Math.min(1, Math.sqrt(30 * occupied / next)) : 1;
    active.length = this.#traffic.geometry.instanceCount = next;
    this.#queueUpload(first, last);
    this.#trafficChanged = false;
  }

  #queueUpload(first, end) {
    if (first >= end) return;
    const buffer = this.#trafficBuffer;
    const pending = buffer.updateRanges[0];
    // También conserva cambios de varios saltos de la línea temporal antes de renderizar.
    const start = Math.min(first * LEG_STRIDE, pending?.start ?? Infinity);
    const stop = Math.max(end * LEG_STRIDE, pending ? pending.start + pending.count : 0);
    buffer.clearUpdateRanges();
    buffer.addUpdateRange(start, stop - start);
    buffer.needsUpdate = true;
  }

  #uploadLegs() {
    this.#uniforms.uTrailExposure.value = 1;
    const buffer = this.#trafficBuffer.array;
    const { clients, groupSize, stride } = this.#layout;
    this.#drawn.fill(0);
    for (let index = 0; index < this.#active.length; index++) {
      const event = this.#active[index];
      const offset = index * LEG_STRIDE;
      writeLegEndpoints(buffer, offset, event, clients, stride);
      buffer[offset + 6] = event.at;
      const style = trailStyle(event);
      buffer[offset + 7] = style;
      this.#drawn[style]++;
      buffer[offset + 8] = groupOf(event.clientId, groupSize);
      buffer[offset + 9] = ackReturnSpread(event, groupSize);
      buffer[offset + 10] = 0;
    }
    this.#traffic.geometry.instanceCount = this.#active.length;
    this.#queueUpload(0, this.#active.length);
    this.#trafficChanged = false;
  }

  #trackFocus(dt) {
    if (this.#focusElapsed >= FOCUS_TRANSITION) return;
    this.#focusElapsed = Math.min(FOCUS_TRANSITION, this.#focusElapsed + dt);
    const t = this.#focusElapsed / FOCUS_TRANSITION;
    const blend = t * t * (3 - 2 * t);
    this.#controls.target.lerpVectors(this.#focusStart, this.#target, blend);
    const distance = THREE.MathUtils.lerp(this.#focusStartDistance, this.#focusDistance, blend);
    this.#turn.identity().slerp(this.#focusRotation, blend);
    this.#camera.position.copy(this.#focusOffset).applyQuaternion(this.#turn).multiplyScalar(distance)
      .add(this.#controls.target);
    this.#uniforms.uFocusAmount.value = THREE.MathUtils.lerp(this.#focusStartAmount, Number(!this.#leavingFocus), blend);
    if (t === 1 && this.#leavingFocus) {
      this.#uniforms.uFocus.value = -1;
      this.#leavingFocus = false;
      this.#visualDirty = true;
    }
  }

  showProposal(row) {
    const marker = this.#inspection?.children[2];
    if (!marker) return;
    marker.visible = Boolean(row && this.#recordedBase);
    if (!marker.visible || marker.userData.row === row) return;
    marker.userData.row = row;
    const attribute = marker.geometry.attributes.position;
    const start = (row.client - 1) * this.#layout.stride;
    for (let axis = 0; axis < 3; axis++) {
      attribute.array[axis] = this.#recordedBase[start + axis] + projectPositionAxis(row.coords[axis]);
    }
    attribute.needsUpdate = true;
  }

  #positionInspection() {
    if (!this.#inspection?.visible) return;
    const depth = this.#uniforms.uDepth.value;
    const anchor = this.#uniforms.uFocusAnchor.value;
    const scale = 1 + (this.#uniforms.uFocusScale.value - 1) * this.#uniforms.uFocusAmount.value;
    this.#inspection.scale.set(scale, scale * depth, scale);
    this.#inspection.position.copy(anchor).multiplyScalar(1 - scale);
    this.#inspection.position.y *= depth;
  }

  #projectClient(point, offset) {
    const anchor = this.#uniforms.uFocusAnchor.value;
    const scale = 1 + (this.#uniforms.uFocusScale.value - 1) * this.#uniforms.uFocusAmount.value;
    point.fromArray(this.#layout.clients, offset).sub(anchor).multiplyScalar(scale).add(anchor);
    point.y *= this.#uniforms.uDepth.value;
    return point.project(this.#camera);
  }

  #updateLabel() {
    const point = this.#projectedCenter.set(0, 0, 0).project(this.#camera);
    this.#positionLabel(this.#label, point);
  }

  #updateEmitterLabel() {
    const label = this.#emitterLabel;
    if (!label) return;
    const emitter = this.#uniforms.uEmitter.value;
    const selected = this.#inspection?.visible ? this.#inspectionIds[0][0] : null;
    const client = selected ?? emitter;
    if (client < 1 || this.#uniforms.uFocusAmount.value < 0.78) {
      label.hidden = true;
      return;
    }
    const text = selected ? `Cliente ${client}` : `Cliente ${client} · Emisor`;
    if (label.firstElementChild.textContent !== text) label.firstElementChild.textContent = text;
    this.#positionLabel(label, this.#projectClient(this.#projectedCenter, (client - 1) * this.#layout.stride));
  }

  #positionLabel(label, point) {
    const visible = Math.abs(point.x) < 0.83 && Math.abs(point.y) < 0.83 && Math.abs(point.z) < 1;
    label.hidden = !visible;
    if (!visible) return;
    const view = this.#uniforms.uViewport.value;
    const x = Math.round((point.x + 1) * view.x / 2);
    const y = Math.round((1 - point.y) * view.y / 2);
    const transform = `translate(${x}px, ${y}px)`;
    if (label.style.transform !== transform) label.style.transform = transform;
  }
}
