import { TRAIL_LEVELS, TrailQuality } from "./trail-quality.js";
import "./style.css";
import "./inspector.css";
import "./study.css";
import { installStudy } from "./study-ui.js";
import { installInspector } from "./inspector-ui.js";
import { selectExpiration } from "./inspection.js";
import { CLIENT_COUNTS, supportsLayout } from "./galaxy.js";
import { demoOrigins, resolveOrigins } from "./origins.js";
import { DemoTraffic } from "./traffic.js";
import { GalaxyScene } from "./scene.js";

const byId = (id) => document.getElementById(id);
const format = new Intl.NumberFormat("es-ES", { useGrouping: "always" });
const decimal = new Intl.NumberFormat("es-ES", { maximumFractionDigits: 1, minimumFractionDigits: 1 });
const count = byId("count");
const groupInputs = Array.from(document.querySelectorAll('input[name="group-size"]'));
const focus = byId("focus");
const focusStatus = byId("focus-status");
const pause = byId("pause");
const measure = byId("measure");
const results = byId("results");
const measurementInfo = byId("measurement-info");
const appearanceInputs = ["speed", "depth", "glow", "trails"].map(byId);
const visualInputs = ["auto-orbit", "orbit-speed", "active-clients", "active-groups", "effect-intensity", "visual-quality"].map(byId);

let scene;
try {
  scene = new GalaxyScene(byId("view"), byId("server-label"), byId("emitter-label"));
} catch {
  const error = byId("error");
  error.textContent = "Esta vista necesita WebGL 2. Comprueba que el navegador permite la aceleración gráfica.";
  error.hidden = false;
  byId("studio").classList.add("unavailable");
}

start();

function start() {
  let focused = null;
  let source;
  let realRun = false;
  let visibleRun = null;
  let origins = null;
  const parameters = new URLSearchParams(location.search);
  const demo = parameters.get("demo") === "1" || import.meta.env.DEV && parameters.get("app") !== "1";
  const demoPCs = /^[1-5]$/.test(parameters.get("pcs")) ? Number(parameters.get("pcs")) : 4;
  const canvas = byId("view");
  const trailQuality = new TrailQuality();
  const trailControl = byId("replay-trail-limit");
  const trailPreference = "rac-studio:trail-limit";
  for (const limit of TRAIL_LEVELS) trailControl.add(new Option(format.format(limit), String(limit)));
  try { trailControl.value = sessionStorage.getItem(trailPreference) ?? "auto"; } catch {}
  if (!trailControl.value) trailControl.value = "auto";
  trailQuality.choice = trailControl.value;

  let benchmark = null;
  let previousFrame = null;
  let liveTime = 0;
  let liveFrames = 0;

  function updateLayout() {
    const clients = Number(count.value);
    const size = Number(groupInputs.find((input) => input.checked).value);
    if (!scene) return;
    const palette = demoOrigins(clients, demoPCs);
    const groups = scene.setLayout(clients, size, palette);
    showOriginLegend(palette);
    source = new DemoTraffic(clients, size);
    showTotals(clients, size, groups);
    byId("buffers").textContent = `${decimal.format(scene.bufferBytes / 1048576)} MiB`;
    focus.max = groups;
    if (Number(focus.value) > groups) focus.value = groups;
    if (focused !== null) {
      if (focused <= groups) {
        source.focus = focused - 1;
        showFocus(focused, size);
      } else resetView();
    }
  }

  function showTotals(clients, size, groups) {
    for (const [id, value] of [["clients-total", clients], ["groups-total", groups], ["group-size-total", size]]) {
      byId(id).textContent = value === null ? "—" : format.format(value);
    }
  }

  function showOriginLegend(palette) {
    const legend = byId("origin-legend");
    const entries = palette?.families ?? [];
    legend.replaceChildren(...entries.map(({ label, rgb }) => {
      const item = document.createElement("li");
      const swatch = document.createElement("span");
      swatch.className = "origin-swatch";
      swatch.style.color = `rgb(${rgb.join(" ")})`;
      swatch.setAttribute("aria-hidden", "true");
      item.append(swatch, label);
      return item;
    }));
    legend.hidden = entries.length === 0;
  }

  function showView(view) {
    byId("workflow").hidden = view === "result" || view === "demo";
    byId("setup-view").hidden = view !== "setup";
    byId("live-view").hidden = view !== "live";
    byId("studio").hidden = !["result", "demo"].includes(view);
    byId("app-header").hidden = view !== "demo";
    byId("scene-overview").hidden = view !== "demo";
    byId("result-actions").hidden = view !== "result";
    byId("title").textContent = view === "demo" ? "Galaxia de clientes" : "Resultado";
    document.querySelector(".frame-counter").hidden = view !== "demo" && !parameters.has("fps");
    byId("visual-effects").hidden = view !== "demo";
    byId("studio").classList.toggle("workbench", view === "demo");
    requestAnimationFrame(() => scene?.resize());
    const heading = { setup: "setup-title", live: "live-title", result: "title" }[view];
    if (heading) byId(heading).focus({ preventScroll: true });
  }

  function setExplorer(open) {
    byId("scene-controls").hidden = !open;
    if (open) byId("result-graphs").close();
    byId("replay-inspect").setAttribute("aria-expanded", String(open));
  }

  function resultNote(message) {
    byId("result-note").textContent = message;
    byId("result-note").hidden = !message;
  }

  function enterRun(run) {
    if (benchmark) finishMeasurement("Medición cancelada al abrir una ejecución.");
    realRun = true;
    if (visibleRun !== run) origins = run.origins ?? null;
    visibleRun = run;
    source = null;
    focused = null;
    showOverview();
    if (byId("studio").hidden || byId("studio").classList.contains("workbench")) showView("result");

    const ready = supportsLayout(run.n, run.v);
    canvas.hidden = !ready || !scene;
    const warning = byId("run-no-layout");
    warning.hidden = ready;
    if (!ready) {
      byId("server-label").hidden = true;
      warning.textContent = run.n === null || run.v === null
        ? "La topología requiere N y V en los informes."
        : "La topología de esta ejecución supera la capacidad del visor.";
    } else {
      scene?.setLayout(run.n, run.v, origins);
      trailQuality.resetWindow();
      updateTrailBudget();
    }
    showOriginLegend(ready ? origins : null);
    showTotals(run.n, run.v, run.n !== null && run.v !== null ? run.n / run.v : null);
    byId("traffic-legend").hidden = true;
    byId("scene-mode").textContent = "Informe de ejecución";
    const config = byId("replay-config");
    config.textContent = [Number.isInteger(run.v) ? `V ${run.v}` : "", Number.isInteger(run.i) ? `I ${run.i}` : ""].filter(Boolean).join(" · ");
    config.title = Number.isInteger(run.v) ? `${run.v - 1} vecinos por cliente · ${run.i ?? "—"} iteraciones` : "";
    config.hidden = !config.textContent;
    byId("demo-controls").hidden = true;
    scene?.setOrbit(!window.matchMedia("(prefers-reduced-motion: reduce)").matches, 1.7);
  }

  function setup() {
    inspector.reset();
    source = null;
    realRun = false;
    visibleRun = origins = null;
    showView("setup");
    setExplorer(false);
    resultNote("");
  }

  function leaveRun() {
    if (byId("open-graphs").hidden) setup();
    else {
      setExplorer(false);
      showOverview();
    }
  }

  function showOverview() {
    scene?.clearExpiration();
    scene?.resetView();
    updateOrbitStatus();
  }

  const inspector = installInspector({
    enterRun(run) {
      enterRun(run);
      setExplorer(true);
    },
    leaveRun, showOverview,
    hasReplay: (session) => study.hasReplay(session),
    replayOperation: (session, row) => study.inspect(session, row),
    showExpiration: (row) => {
      if (scene && !canvas.hidden) selectExpiration(scene, row);
      updateOrbitStatus();
    },
  });

  const study = installStudy({
    setup,
    resultNote,
    setExplorer,
    overview: showOverview,
    setComparing(active) {
      scene?.setComparing(active);
      updateOrbitStatus();
    },
    runActive() {
      inspector.reset();
      source = null;
      visibleRun = origins = null;
      showView("live");
      setExplorer(false);
    },
    showResult(run) {
      inspector.reset();
      enterRun(run);
      setExplorer(false);
      byId("open-graphs").hidden = false;
      byId("replay-group").hidden = true;
      byId("result-reports").hidden = Boolean(run.replay) || !(run.expired > 0);
      byId("replay-inspect").hidden = true;
      resultNote(run.reason ?? (run.replay ? "" : run.recording_removed
        ? "Reproducción no disponible. Se eliminó la grabación."
        : "Esta sesión no contiene una grabación."));
    },
    showOrigins(run, ownership) {
      if (run !== visibleRun || !supportsLayout(run.n, run.v)) return;
      origins = resolveOrigins(run.n, ownership);
      scene?.setOriginColors(origins);
      showOriginLegend(origins);
    },
    importReports() {
      enterRun({ n: null, v: null });
      byId("open-graphs").hidden = true;
      byId("result-reports").hidden = true;
      resultNote("");
      setExplorer(true);
      byId("open-inspector").click();
    },
    showReports: (files) => inspector.showFiles(files),
    openReplay(run, hasExpirations) {
      inspector.reset();
      enterRun(run);
      byId("replay-controls").hidden = false;
      byId("replay-timeline").hidden = false;
      byId("scene-controls").setAttribute("aria-labelledby", "replay-title");
      byId("replay-group").hidden = false;
      byId("replay-trail-field").hidden = false;
      const hasErrors = hasExpirations || run.expired > 0;
      byId("replay-title").textContent = "Detalle técnico";
      byId("replay-inspect").hidden = !hasErrors;
      byId("result-reports").hidden = true;
      byId("traffic-legend").hidden = false;
    },
    closeReplay() {
      byId("replay-controls").hidden = true;
      byId("replay-timeline").hidden = true;
      byId("replay-group").hidden = true;
      byId("replay-trail-field").hidden = true;
      byId("replay-inspect").hidden = true;
      byId("metrics-legend").hidden = true;
      byId("traffic-legend").hidden = true;
      if (!canvas.hidden) scene?.clearTraffic();
      setExplorer(false);
    },
    trailLimit: () => trailQuality.limit,
    present(time, positions, legs, timeline, expiry, finished, scale) {
      if (!canvas.hidden) return scene?.presentRecording(time, positions, legs, timeline, expiry, finished, scale);
    },
    focus: (client, size) => {
      scene?.clearExpiration();
      scene?.focus(Math.floor((client - 1) / size));
      updateOrbitStatus();
    },
    highlightOperation(row, pending) {
      if (!canvas.hidden) scene?.highlightExpiration(row.client, pending, 0xffe2b9);
    },
    showProposal(row) { if (!canvas.hidden) scene?.showProposal(row); },
    operationState(expired, ack) { scene?.setInspectionEmitter(expired ? 0xff515c : ack ? 0x8feede : 0xffe2b9); },
    clearExpiration: () => scene?.clearExpiration(),
  });

  byId("replay-inspect").addEventListener("click", () => setExplorer(byId("scene-controls").hidden));

  function updateTrailBudget() {
    trailControl.options[0].textContent = trailControl.value === "auto"
      ? `Automático · ${format.format(trailQuality.limit)}` : "Automático";
    if (scene) scene.trailLimit = trailQuality.limit;
  }

  trailControl.addEventListener("change", () => {
    trailQuality.choice = trailControl.value;
    try { sessionStorage.setItem(trailPreference, trailControl.value); } catch {}
    updateTrailBudget();
    study.refreshTrails();
  });

  function updateAppearance() {
    const appearance = Object.fromEntries(appearanceInputs.map((input) => [input.id, Number(input.value)]));
    scene.speed = appearance.speed;
    scene.appearance = appearance;
    for (const [key, value] of Object.entries(appearance)) {
      byId(`${key}-value`).textContent = key === "speed" ? `${decimal.format(value)}×` : `${Math.round(value * 100)} %`;
    }
  }

  function updateOrbitStatus() {
    byId("visual-overview").hidden = !scene?.inspecting;
    if (!scene) return;
    byId("orbit-status").textContent = !byId("auto-orbit").checked ? "Auto-orbit desactivado"
      : scene.orbiting ? "Auto-orbit activo" : "Auto-orbit en pausa durante la inspección";
  }

  function updateVisualEffects() {
    const speed = Number(byId("orbit-speed").value);
    const intensity = Number(byId("effect-intensity").value);
    scene.setOrbit(byId("auto-orbit").checked, speed);
    scene.effects = {
      intensity, halos: byId("active-clients").checked, groups: byId("active-groups").checked,
      light: byId("visual-quality").value === "light",
      breathe: !window.matchMedia("(prefers-reduced-motion: reduce)").matches,
    };
    byId("orbit-speed-value").textContent = `${decimal.format(speed)}°/s`;
    byId("effect-intensity-value").textContent = `${Math.round(intensity * 100)} %`;
    updateOrbitStatus();
  }

  function showFocus(group, size) {
    const first = (group - 1) * size + 1;
    focusStatus.hidden = false;
    focusStatus.textContent = `Grupo ${format.format(group)} · ID ${format.format(first)}–${format.format(first + size - 1)}`;
  }

  function resetView() {
    focused = null;
    if (source) source.focus = null;
    focusStatus.hidden = true;
    scene.resetView();
    updateOrbitStatus();
  }

  function setPaused(paused) {
    scene.paused = paused;
    pause.textContent = paused ? "Reanudar" : "Pausar";
  }

  function setMeasuring(disabled) {
    for (const input of [count, focus, pause, byId("reset"), byId("resolution"), byId("focus-form").querySelector("button"),
      ...groupInputs, ...appearanceInputs, ...visualInputs]) input.disabled = disabled;
    measure.textContent = disabled ? "Cancelar medición" : "Medir los seis tamaños";
  }

  function finishMeasurement(message) {
    const { originalCount, originalPause } = benchmark;
    benchmark = null;
    count.value = originalCount;
    updateLayout();
    setPaused(originalPause);
    setMeasuring(false);
    measurementInfo.textContent = message;
  }

  function beginMeasurement() {
    if (benchmark) {
      finishMeasurement("Medición cancelada.");
      return;
    }
    resetView();
    benchmark = { originalCount: count.value, originalPause: scene.paused, index: 0, time: 0, samples: [] };
    results.tBodies[0].replaceChildren();
    results.hidden = true;
    measurementInfo.hidden = false;
    setPaused(false);
    setMeasuring(true);
    measureStep();
  }

  function measureStep() {
    count.value = CLIENT_COUNTS[benchmark.index];
    updateLayout();
    const [width, height] = scene.drawingSize;
    benchmark.time = 0;
    benchmark.samples = [];
    measurementInfo.textContent = `Midiendo ${format.format(Number(count.value))} · ${width} × ${height} px`;
  }

  function collectSample(elapsed) {
    const warmup = 850;
    const sampleLength = 1800;
    if (benchmark.time >= warmup) benchmark.samples.push(elapsed);
    benchmark.time += elapsed;
    const samples = benchmark.samples;
    if (benchmark.time < warmup + sampleLength || samples.length < 2) return;

    const total = samples.reduce((sum, value) => sum + value, 0);
    samples.sort((a, b) => a - b);
    const fps = samples.length * 1000 / total;
    const p95 = samples[Math.ceil(samples.length * 0.95) - 1];
    const row = results.tBodies[0].insertRow();
    for (const value of [format.format(Number(count.value)), decimal.format(fps), decimal.format(p95)]) {
      row.insertCell().textContent = value;
    }
    results.hidden = false;
    benchmark.index++;
    if (benchmark.index === CLIENT_COUNTS.length) {
      const [width, height] = scene.drawingSize;
      const groupSize = groupInputs.find((input) => input.checked).value;
      finishMeasurement(`${width} × ${height} px · V=${groupSize}`);
    } else {
      measureStep();
    }
  }

  function frame(now) {
    requestAnimationFrame(frame);
    const elapsed = previousFrame === null ? 0 : now - previousFrame;
    previousFrame = now;
    if (byId("studio").hidden) { liveTime = liveFrames = 0; return; }
    const delta = Math.min(elapsed / 1000, 0.06);
    study.tick(delta);
    if (!canvas.hidden && scene) {
      scene.render(delta, source);
      if (realRun && !document.hidden && trailQuality.frame(elapsed, scene.renderedTrails, scene.trailDemand)) {
        updateTrailBudget();
        study.refreshTrails();
      }
    }
    if (!elapsed) return;
    liveTime += elapsed;
    liveFrames++;
    if (liveTime >= 650) {
      byId("fps").textContent = format.format(Math.round(liveFrames * 1000 / liveTime));
      byId("frame").textContent = decimal.format(liveTime / liveFrames);
      liveTime = 0;
      liveFrames = 0;
    }
    if (benchmark) collectSample(elapsed);
  }

  count.addEventListener("change", updateLayout);
  for (const input of groupInputs) input.addEventListener("change", updateLayout);
  for (const input of appearanceInputs) input.addEventListener("input", updateAppearance);
  for (const input of visualInputs) input.addEventListener("input", updateVisualEffects);
  byId("visual-overview").addEventListener("click", () => {
    if (realRun) {
      if (!study.overview()) inspector.overview();
    } else resetView();
  });
  byId("focus-form").addEventListener("submit", (event) => {
    event.preventDefault();
    focused = Number(focus.value);
    source.focus = focused - 1;
    scene.focus(focused - 1);
    updateOrbitStatus();
    showFocus(focused, Number(groupInputs.find((input) => input.checked).value));
  });
  pause.addEventListener("click", () => setPaused(!scene.paused));
  byId("reset").addEventListener("click", resetView);
  byId("resolution").addEventListener("change", (event) => {
    scene.resolution = Number(event.target.value);
  });
  measure.addEventListener("click", beginMeasurement);
  let clickStart;
  byId("view").addEventListener("pointerdown", (event) => {
    clickStart = event.isPrimary ? event : null;
    if (benchmark) finishMeasurement("Medición cancelada al mover la cámara.");
  });
  byId("view").addEventListener("pointerup", (event) => {
    if (event.pointerId !== clickStart?.pointerId
        || Math.hypot(event.clientX - clickStart.clientX, event.clientY - clickStart.clientY) > 5) return;
    const client = scene?.pickFocusedClient(event.clientX, event.clientY);
    if (client != null) study.selectClient(client);
  });
  window.addEventListener("resize", () => {
    if (benchmark) finishMeasurement("Medición cancelada al cambiar el tamaño de la ventana.");
  });
  document.addEventListener("visibilitychange", () => {
    if (benchmark && document.hidden) finishMeasurement("Medición cancelada al ocultar la pestaña.");
    previousFrame = null;
    trailQuality.resetWindow();
    liveTime = 0;
    liveFrames = 0;
  });

  if (demo && scene) {
    showView("demo");
    byId("scene-mode").textContent = "Tráfico sintético";
    setExplorer(true);
    byId("demo-controls").hidden = false;
    setPaused(window.matchMedia("(prefers-reduced-motion: reduce)").matches);
    updateLayout();
    updateAppearance();
    updateVisualEffects();
  } else {
    showView("setup");
    study.resume();
  }
  updateTrailBudget();
  requestAnimationFrame(frame);
}
