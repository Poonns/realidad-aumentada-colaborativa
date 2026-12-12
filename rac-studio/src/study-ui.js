import { installReplayComparison } from "./replay-comparison.js";
import { POSITION_TRANSITION_SECONDS, REPLAY_LEG_TAIL_SECONDS, loadBinaryTimeline, replaySource,
  replayTimeScale } from "./replay.js";
import { iterationSnapshot, operationEvidence, routeStages } from "./operation.js";
import { liveProgress, number, registrationRows, renderGraphs } from "./result.js";
import { installSaturation } from "./saturation-ui.js";
import { installLab } from "./lab-ui.js";
import { installResources } from "./resources-ui.js";
import { installStorage } from "./storage-ui.js";

const el = (id) => document.getElementById(id);
const reportUrl = (session, resource = "") => `/api/runs/${session}${resource ? "/" + resource : ""}`;
const detailMetrics = [
  ["Clientes registrados / iniciados", (r) => `${number(r.registered)} / ${number(r.started)}`],
  ["Iteraciones completas / esperadas", (r) => `${number(r.complete)} / ${number(r.iterations_expected)}`],
  ["Iniciadas", "iterations_started"], ["No iniciadas", "iterations_not_started"],
  ["Iniciadas sin desenlace", "iterations_unresolved"],
  ["Expiradas", "expired"], ["Expiradas / iniciadas (%)", "expiry_percent_started"], ["Integridad (%)", "integrity"],
  ["ACK únicos / esperados", (r) => `${number(r.acks_unique)} / ${number(r.acks_expected)}`],
  ["Retransmisiones", "retries"], ["Posiciones/s", "positions_per_s"], ["RTT medio (ms)", "rtt_mean_ms"],
  ["RTT p95 (ms)", "rtt_p95_ms"], ["RTT p99 (ms)", "rtt_p99_ms"],
  ["Registro (s)", "registration_s"], ["DATA (s)", "data_s"], ["Total (s)", "total_s"],
  ["CPU servidor (%)", "server_cpu_percent"], ["RSS servidor (KiB)", "server_rss_kib"],
  ["CPU servidor durante DATA (%)", "server_cpu_data_percent"],
  ["CPU generadores durante DATA, suma (%)", "generator_cpu_data_percent_sum"],
  ["CPU generadores, suma (%)", "generator_cpu_percent_sum"], ["Suma picos RSS G (KiB)", "generator_rss_kib_sum"],
  ["Descartes UDP S / G", (r) => `${number(r.server_udp_drops)} / ${number(r.generator_udp_drops)}`],
  ["Operaciones grabadas", "recorded"], ["Omisiones grabador", "recorder_drops"], ["Omisiones trazas por capacidad", "trace_cap_drops"],
  ["Cierre", (r) => r.administrative_close ? "Válido" : "Sin validar"],
  ["Certificado estricto", (r) => r.strict === null ? "—" : r.strict ? "Cumplido" : "Incumplido"],
  ["Motivo", (r) => r.reason ?? "—"], ["Fecha", (r) => r.started_at ?? "—"],
  ["Configuración", (r) => `${r.workers} workers · ${r.generators} generadores · ${r.mode}`],
  ["Git", (r) => r.git ?? "—"],
];

async function api(path, body, signal) {
  const options = body === undefined ? { signal } : {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
  };
  const response = await fetch(path, options);
  if (!response.headers.get("content-type")?.includes("application/json")) {
    throw new Error("Inicia el backend con npm --prefix rac-studio run studio.");
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error ?? `HTTP ${response.status}`);
  return data;
}

function button(label, action) {
  const element = document.createElement("button");
  element.type = "button";
  element.textContent = label;
  element.addEventListener("click", action);
  return element;
}

export function installStudy(view) {
  const dialog = el("study");
  const status = el("study-status");
  const form = el("study-form");
  let history = [];
  let active = null;
  let lanMode = false;
  let hasCommands = false;
  let polling = false;
  let tracking = false;
  let lastState;
  let actionPending = false;
  let actionRevision = 0;
  let playback = null;
  let replayVersion = 0;
  let sourceRequest;
  let focusRequest;
  let lease;
  installStorage(api);
  const resources = installResources(api);
  const saturation = installSaturation(api, () => history, async (payload) => {
    if (active) throw new Error("Ya hay una campaña activa");
    const response = await api("/api/runs", payload);
    running(response.session);
  });
  const lab = installLab(api, async (caseId) => {
    if (active) throw new Error("Ya hay una campaña activa");
    const state = await api("/api/lab/prepare", { case: caseId });
    running(state.session, true);
    drawLan(state);
  });
  const card = el("client-card");
  el("client-card-close").onclick = () => {
    if (!playback?.timeline) return;
    clearDetail();
    playback.selected = null;
    card.hidden = true;
    seek(playback.time);
  };
  el("client-card-technical").onclick = () => view.setExplorer(el("scene-controls").hidden);
  el("client-card-slow").onclick = () => setReplaySpeed("0.01");
  el("client-card-follow").onclick = () => {
    const position = playback?.pinned ?? playback?.timeline?.clientAt(playback?.selected, playback.time);
    if (position) inspectOperation(position, true);
  };
  const comparison = installReplayComparison({
    scrub,
    onOpen: view.setComparing,
    slow: () => setReplaySpeed("0.01"),
    focus(client) {
      clearDetail();
      el("replay-id").value = client;
      el("replay-group-id").value = Math.floor((client - 1) / playback.run.v) + 1;
      focusClient(client);
      seek(playback.time);
    },
  });

  function showResult(run) {
    const target = el("study-detail");
    target.replaceChildren();
    for (const [label, field] of detailMetrics) {
      const term = document.createElement("dt");
      const desc = document.createElement("dd");
      term.textContent = label;
      desc.textContent = typeof field === "function" ? field(run) : number(run[field]);
      if (!["—", "— / —"].includes(desc.textContent)) target.append(term, desc);
    }
  }

  async function openResult(run, { inspect = false } = {}) {
    if (run.experiment === "saturation") {
      dialog.close();
      return saturation.open(run);
    }
    const currentSession = run.session;
    exitReplay();
    dialog.close();
    el("result-graphs").close();
    resources.session(currentSession);
    showResult(run);
    el("result-reports").onclick = () => showReports(run).catch(failed);
    renderGraphs(el("graphs-content"), run);
    el("graphs-session").textContent = `${run.session} · N ${number(run.n)} · V ${run.v} · I ${run.i}`;
    view.showResult(run);
    api(reportUrl(currentSession, "origins")).then((ownership) => view.showOrigins(run, ownership)).catch(() => {});
    if (!run.replay) return;
    view.resultNote("Cargando la grabación…");
    try {
      await startReplay(run);
      if (inspect && playback?.run === run) view.setExplorer(true);
      view.resultNote("");
    } catch (error) {
      if (error.name !== "AbortError" && el("graphs-session").textContent.startsWith(currentSession)) view.resultNote(error.message);
    }
  }

  function drawHistory() {
    const body = el("study-table").tBodies[0];
    body.replaceChildren();
    for (const item of history) {
      const row = body.insertRow();
      row.insertCell().append(button(item.session.slice(0, 8), () => openResult(item).catch(failed)));
      row.insertCell().textContent = `${number(item.n)} / ${item.v} / ${item.i}`;
      row.insertCell().textContent = ["cancelada", "abandonada"].includes(item.outcome)
        ? item.outcome : item.experiment === "saturation"
        ? (Number.isFinite(item.integrity) ? `${number(item.integrity)} %` : "—")
        : item.classification;
      const actions = row.insertCell();
      actions.append(button("Abrir", () => openResult(item).catch(failed)),
        button("Informes", () => showReports(item).catch(failed)));
      if (item.replay) actions.append(button("Diagnóstico", () => openResult(item, { inspect: true }).catch(failed)));
    }
    el("history-status").textContent = history.length ? "" : "Todavía no hay ejecuciones.";
  }

  async function showReports(item) {
    const base = reportUrl(item.session, "reports");
    const names = await api(base);
    const files = await Promise.all(names.map(async (name, index) => {
      const response = await fetch(`${base}/${index}`);
      if (!response.ok) throw new Error(`Informe inaccesible: ${name}`);
      return new File([await response.blob()], name, { type: "application/json" });
    }));
    exitReplay();
    dialog.close();
    el("result-graphs").close();
    resources.session(item.session);
    showResult(item);
    el("result-reports").onclick = () => showReports(item).catch(failed);
    renderGraphs(el("graphs-content"), item);
    el("graphs-session").textContent = item.session;
    view.showResult(item);
    await view.showReports(files);
  }

  function failed(error) {
    if (dialog.open) el("history-status").textContent = error.message;
    else if (active && tracking) el("live-error").textContent = error.message;
    else if (el("setup-view").hidden) view.resultNote(error.message);
    else status.textContent = error.message;
  }

  async function refresh() {
    history = await api("/api/history");
    drawHistory();
  }

  let startedAt = null;
  function running(session, lan = false, follow = true) {
    active = session;
    actionRevision++;
    tracking = Boolean(session && follow);
    lastState = null;
    lanMode = lan;
    hasCommands = false;
    el("lan-live").hidden = !lan;
    el("study-start").disabled = Boolean(session);
    el("study-resume").hidden = !session || tracking;
    el("study-cancel").disabled = !session;
    el("study-cancel").textContent = "Cancelar simulación";
    el("live-error").textContent = "";
    if (tracking) {
      exitReplay();
      startedAt = Date.now();
      el("live-title").textContent = "Simulación en curso";
      el("live-phase").textContent = "Preparación";
      el("live-progress").removeAttribute("value");
      el("live-counts").replaceChildren();
      drawRegistration(null);
      el("live-time").textContent = "0 s";
      view.runActive();
    }
  }

  function drawRegistration(registration) {
    const { rows, notice, stalled } = registrationRows(registration);
    el("live-registration").hidden = !rows.length;
    el("live-registration-counts").replaceChildren(...rows.map(([label, value]) => {
      const row = document.createElement("div");
      const term = document.createElement("dt");
      const reading = document.createElement("dd");
      term.textContent = label;
      reading.textContent = value;
      row.append(term, reading);
      return row;
    }));
    const message = el("live-registration-notice");
    message.hidden = !notice;
    message.textContent = notice ?? "";
    message.dataset.stalled = stalled ? "true" : "false";
  }

  function drawProgress(state) {
    const progress = liveProgress(state);
    const phase = { preparación: "Preparación", registro: "Registro", INICIO: "Inicio", DATA: "Simulación", cierre: "Cierre y recopilación" };
    el("live-phase").textContent = phase[state.phase] ?? state.phase;
    el("live-error").textContent = state.error ?? "";
    el("study-cancel").disabled = actionPending || state.phase === "Cancelando simulación";
    const started = Date.parse(state.request.started_at);
    const seconds = Math.floor(Math.max(0, Date.now() - (Number.isFinite(started) ? started : startedAt)) / 1000);
    el("live-time").textContent = `${number(seconds)} s`;
    const bar = el("live-progress");
    if (progress.complete === null && progress.expired === null) bar.removeAttribute("value");
    else bar.value = progress.ratio;
    const counts = el("live-counts");
    const rows = [
      ["Clientes iniciados", `${number(progress.started)} / ${number(state.request.n)}`],
      ["Iteraciones completadas", `${number(progress.complete)} / ${number(progress.planned)}`],
      ["Iteraciones expiradas", number(progress.expired)],
      [progress.partial ? "Integridad provisional · informes parciales" : "Integridad provisional",
        progress.integrity === null ? "—" : `${number(progress.integrity)} %`],
    ];
    counts.replaceChildren(...rows.map(([label, value]) => {
      const row = document.createElement("div");
      const term = document.createElement("dt");
      const reading = document.createElement("dd");
      term.textContent = label;
      reading.textContent = value;
      row.append(term, reading);
      return row;
    }));
    drawRegistration(state.registration ?? (progress.registered === null ? null : {
      expected: state.request.n, confirmed: progress.registered, global_timeout_disabled: true }));
  }

  function drawLan(state) {
    const teams = state.teams ?? [];
    const server = teams.find((team) => team.id === "server")?.server ?? {};
    const peers = teams.filter((team) => team.id !== "server");
    const sum = (key) => {
      const readings = peers.map((team) => team.local?.[key]).filter(Number.isFinite);
      return readings.length ? readings.reduce((a, b) => a + b, 0) : null;
    };
    const completed = server.complete ?? sum("complete");
    const expired = server.expired ?? sum("expired");
    const target = state.n * state.i;
    const settled = (completed ?? 0) + (expired ?? 0);
    el("live-title").textContent = state.phase === "Esperando participantes" ? "Sesión preparada" : "Seguimiento de la simulación";
    el("live-phase").textContent = state.phase;
    el("live-progress").max = target;
    if (completed == null && expired == null) el("live-progress").removeAttribute("value");
    else el("live-progress").value = settled;
    el("live-time").textContent = Number.isFinite(server.elapsed_s) ? `${number(server.elapsed_s)} s` : "—";
    const counts = [
      ["Iteraciones completas", `${number(completed)} / ${number(target)}`],
      ["Expiradas", number(expired)],
      ["Integridad observada", settled && completed != null && expired != null ? `${number(100 * completed / settled)} %` : "—"],
      ["CPU servidor · un núcleo", Number.isFinite(server.cpu_percent) ? `${number(server.cpu_percent)} %` : "—"],
      ["RSS servidor", Number.isFinite(server.rss_kib) ? `${number(server.rss_kib / 1024)} MiB` : "—"],
    ];
    el("live-counts").replaceChildren(...counts.flatMap(([label, value]) => {
      const dt = document.createElement("dt"), dd = document.createElement("dd");
      dt.textContent = label;
      dd.textContent = value;
      return [dt, dd];
    }));
    drawRegistration(state.registration ?? ((server.registered ?? sum("registered")) == null ? null : {
      expected: state.n, confirmed: server.registered ?? sum("registered"), global_timeout_disabled: true }));
    el("lan-teams").replaceChildren(...teams.map((team) => {
      const row = document.createElement("li");
      const cpu = team.local?.cpu_percent, rss = team.local?.rss_peak_kib;
      const check = team.preflight;
      row.textContent = `${team.id === "server" ? "Servidor" : team.id} · ${team.state}`
        + (Number.isFinite(cpu) ? ` · CPU procesos ${number(cpu)} % de un núcleo` : "")
        + (Number.isFinite(rss) ? ` · RSS pico acumulado ${number(rss / 1024)} MiB` : "")
        + (check?.ok ? (team.id === "server"
          ? ` · Docker ${check.container?.effective_cpus ?? "—"} CPU efectivas · ${check.workers} workers`
          : ` · ${number(check.clients)} clientes · ${number(check.sockets)} sockets UDP reservables`) : "")
        + (check?.warnings?.length || check?.resources?.warnings?.length ? ` · ${(check.warnings ?? check.resources.warnings).join(" · ")}` : "")
        + (team.stop_unconfirmed ? " · detención sin confirmar" : "")
        + (team.error ? ` · ${team.error}` : "");
      return row;
    }));
    const pending = state.pending_stops ?? [];
    const cancelling = state.decision === "cancel";
    el("lan-error").textContent = [state.error, cancelling && pending.length ?
      `Esperando confirmación de ${pending.join(", ")}. Si están inaccesibles, usa Ctrl+C en sus terminales y descarta la sesión tras verificar el cierre.` : null]
      .filter(Boolean).join(" ");
    el("lan-retry").hidden = cancelling || !state.error;
    el("lan-start").hidden = !state.lab || cancelling || state.decision === "start";
    el("lan-start").disabled = actionPending || !state.can_start;
    el("study-cancel").disabled = actionPending || cancelling;
    el("lan-discard").hidden = !state.can_discard;
    el("lan-discard").disabled = actionPending;
    el("lan-instructions").hidden = cancelling;
    if (state.lab && state.can_start) el("live-phase").textContent = "Preflight válido · espera tu confirmación";
    if (state.plan) {
      hasCommands = true;
      const plan = state.plan;
      el("lan-commands").textContent = [
        plan.server_local ? "Servidor administrado por Studio." : `Servidor remoto · ejecuta allí
${plan.server.join(" ")}`,
        ...plan.participants.map((pc) => pc.local ? `${pc.id} · administrado por Studio` : `${pc.id} · ${number(pc.clients)} clientes
${pc.command.join(" ")}`),
      ].join("\n\n");
      el("lan-instructions").open = true;
    }
  }

  async function applyState(session, state) {
    if (session !== active) return;
    lastState = state;
    if (state.result) {
      const wasTracking = tracking;
      const result = state.result;
      running(null);
      history = [result, ...history.filter((run) => run.session !== result.session)];
      if (["cancelada", "abandonada"].includes(result.outcome) || !wasTracking) {
        view.setup();
        status.textContent = result.reason ?? "La sesión ha finalizado. Consulta el historial.";
        lab.refresh();
      } else if (result.experiment === "saturation") {
        view.setup();
        await saturation.open(result);
        lab.refresh();
      } else await openResult(result);
    } else if (lanMode) drawLan(state);
    else drawProgress(state);
  }

  async function lanAction(action, extra = {}) {
    if (!active || actionPending) return;
    const session = active;
    actionPending = true;
    actionRevision++;
    try {
      const state = await api(`/api/lan/${action}`, { session, ...extra });
      actionPending = false;
      await applyState(session, state);
    } catch (error) {
      el("live-error").textContent = error.message;
    } finally {
      actionPending = false;
    }
  }

  el("lan-start").onclick = () => lanAction("start");
  el("lan-retry").onclick = () => lanAction("retry");
  el("lan-discard").onclick = () => {
    const pending = lastState?.pending_stops ?? [];
    const message = pending.length
      ? `Studio no ha confirmado la detención de ${pending.join(", ")}. Comprueba en esos equipos que los lanzadores de esta sesión han terminado. ¿Confirmas el cierre manual y quieres descartar la sesión? Se conservarán los informes disponibles.`
      : "¿Descartar esta sesión incompleta y volver al inicio? Se conservarán los informes disponibles.";
    if (window.confirm(message)) lanAction("discard", { confirmed: Boolean(pending.length) });
  };
  el("study-home").onclick = () => {
    tracking = false;
    view.setup();
    status.textContent = "Hay una sesión pendiente. Reanuda el seguimiento para gestionarla.";
    el("study-resume").hidden = !active;
  };
  el("study-resume").onclick = async () => {
    if (!active) return;
    tracking = true;
    el("study-resume").hidden = true;
    view.runActive();
    if (lanMode && lastState?.recovering) await lanAction("resume");
    await poll();
  };

  async function poll() {
    if (!active || polling || actionPending) return;
    polling = true;
    const session = active;
    const revision = actionRevision;
    try {
      const state = await api(reportUrl(session) + (lanMode && !hasCommands ? "?commands=1" : ""));
      if (!actionPending && revision === actionRevision) await applyState(session, state);
    } catch (error) {
      failed(error);
    } finally {
      polling = false;
    }
  }

  async function resume() {
    try {
      const { session, lan } = await api("/api/active");
      if (session && session !== active) {
        running(session, Boolean(lan), false);
        status.textContent = "Hay una sesión recuperable. Reanuda el seguimiento para continuar, cancelar o descartar.";
      }
      await poll();
    } catch {
      // Standalone demo and JSON import also work without a backend.
    }
  }

  el("open-study").addEventListener("click", () => {
    dialog.showModal();
    refresh().catch(failed);
  });
  el("import-from-history").addEventListener("click", () => {
    dialog.close();
    view.importReports();
  });
  const graphs = el("result-graphs");
  el("open-graphs").addEventListener("click", () => {
    if (graphs.open) graphs.close();
    else {
      view.setExplorer(false);
      resources.close();
      graphs.show();
      el("open-graphs").setAttribute("aria-expanded", "true");
    }
  });
  graphs.addEventListener("close", () => el("open-graphs").setAttribute("aria-expanded", "false"));
  for (const id of ["new-run", "demo-home"]) el(id).addEventListener("click", () => {
    exitReplay();
    graphs.close();
    resources.session(null);
    view.setup();
  });
  function teamFields(count) {
    const teams = el("team-options");
    if (!Number.isInteger(count) || count < 1 || count > 64) return;
    while (teams.children.length > count) teams.lastElementChild.remove();
    for (let index = teams.children.length; index < count; index++) {
      const row = document.createElement("div");
      row.className = "team-fields";
      const name = document.createElement("strong");
      const processes = document.createElement("select");
      const clients = document.createElement("input");
      name.textContent = `Equipo ${index + 1}`;
      processes.setAttribute("aria-label", `Procesos del equipo ${index + 1}`);
      const initial = count > 32 ? 1 : 2;
      processes.replaceChildren(...[1, 2, 4, 8].map((n) => new Option(n === 1 ? "1 proceso" : `${n} procesos`, n, n === initial, n === initial)));
      clients.type = "number";
      clients.min = 1;
      clients.placeholder = "Clientes automáticos";
      clients.setAttribute("aria-label", `Clientes del equipo ${index + 1}`);
      row.append(name, processes, clients);
      teams.append(row);
    }
  }

  function estimate() {
    const { n, v, i, scope } = form.elements;
    const groups = Number(n.value) / Number(v.value);
    const distributed = scope.value === "distribuido";
    const options = el("distributed-options");
    options.hidden = options.disabled = !distributed;
    if (distributed) {
      const count = Number(form.elements.machines.value);
      teamFields(count);
      const local = el("local-generator");
      if (Number.isInteger(count) && count > 0 && count <= 64 && local.options.length !== count + 1) {
        const selected = local.options.length === 1 ? 1 : Number(local.value);
        local.replaceChildren(new Option("Ninguno", 0), ...Array.from({ length: count }, (_, i) => new Option(`PC${i + 1}`, i + 1)));
        local.value = selected <= count ? selected : 0;
      }
    }
    el("study-start").textContent = distributed ? "Preparar despliegue" : "Ejecutar simulación";
    el("study-estimate").textContent = groups > 0 && Number.isInteger(groups)
      ? `${number(groups)} grupos · ${number(Number(n.value) * Number(i.value))} iteraciones previstas`
      : "N debe ser un múltiplo positivo de V.";
  }
  form.addEventListener("input", estimate);
  estimate();
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const payload = Object.fromEntries(new FormData(form));
    for (const key of ["n", "v", "i", "machines", "workers"]) {
      if (key in payload) payload[key] = Number(payload[key]);
    }
    if (payload.scope === "distribuido") {
      payload.managed = true;
      payload.local_pc = Number(el("local-generator").value);
      payload.local_server = el("local-server").checked;
      payload.teams = [...el("team-options").children].map((row) => {
        const [processes, clients] = row.querySelectorAll("select, input");
        return { processes: Number(processes.value), clients: clients.value ? Number(clients.value) : null };
      });
    }
    const benchmark = new URLSearchParams(location.search).get("benchmark") === "1";
    const record = payload.scope === "distribuido" ? el("lan-recording").checked : !benchmark;
    payload.profile = record ? "replay" : "benchmark";
    el("study-start").disabled = true;
    el("study-plan").hidden = true;
    status.textContent = "Preparando…";
    try {
      const response = await api("/api/runs", payload);
      if (response.plan && response.session) {
        running(response.session, true);
        drawLan(response);
      } else if (response.plan) {
        const { plan } = response;
        el("study-plan").textContent = [
          `Servidor · espera ${plan.participants.length} equipos
${plan.server.join(" ")}`,
          ...plan.participants.map((pc) => `${pc.id} · ${number(pc.clients)} clientes · ${pc.processes} ${pc.processes === 1 ? "proceso" : "procesos"} · ${number(pc.sockets)} sockets
${pc.command.join(" ")}
${pc.children.map((child, index) => `  P${index + 1}: ${number(child.assigned)} clientes · ${child.load.position_window} DATA · ${number(child.load.request_rate)} solicitudes/s · ${number(child.load.registration_rate)} registros/s · ${number(child.load.retry_rate)} reintentos/s`).join("\n")}`),
          plan.note,
        ].join("\n\n");
        el("study-plan").hidden = false;
        status.textContent = "Despliegue preparado.";
      } else {
        status.textContent = "";
        running(response.session);
        await poll();
      }
    } catch (error) {
      failed(error);
    } finally {
      el("study-start").disabled = Boolean(active);
    }
  });
  el("study-cancel").onclick = async () => {
    if (!active || actionPending) return;
    if ((!lanMode || lastState?.connected?.length || lastState?.pending_stops?.length)
        && !window.confirm("¿Cancelar esta simulación y conservar los informes parciales?")) return;
    if (lanMode) {
      await lanAction("cancel");
      return;
    }
    const session = active;
    actionPending = true;
    actionRevision++;
    try {
      await api("/api/cancel", { session });
      if (active === session) {
        el("live-phase").textContent = "Cancelando simulación";
        el("study-cancel").disabled = true;
      }
    } catch (error) {
      failed(error);
    } finally {
      actionPending = false;
    }
    await poll();
  };
  setInterval(poll, 1000);

  el("replay-drawn").parentElement.addEventListener("toggle", (event) => {
    if (event.currentTarget.open) seek(playback?.time);
  });

  function setReplaySpeed(value) {
    el("replay-speed").value = value;
    if (playback) labelReplayStep(playback.step);
    seek(playback?.time);
  }

  function visualScale(speed) {
    return Math.max(0.015, speed);
  }

  function replayEnd(scale) {
    const { inspection, timeline } = playback;
    if (inspection?.end === undefined) return timeline.endAt(scale);
    return Math.max(inspection.end, timeline.seconds(inspection.times.at(-1)) + REPLAY_LEG_TAIL_SECONDS * scale);
  }

  function seek(time) {
    if (!playback?.timeline || !Number.isFinite(time)) return;
    const { timeline } = playback;
    const { start = timeline.start } = playback.inspection ?? {};
    const scale = visualScale(replayTimeScale(Number(el("replay-speed").value)));
    const end = replayEnd(scale);
    playback.time = Math.max(start, Math.min(time, end));
    const slider = el("replay-seek");
    if (Number(slider.max) !== end) slider.max = end;
    slider.value = playback.time;
    el("replay-time").textContent = `${playback.time.toFixed(3)} / ${end.toFixed(3)} s`;
    const following = playback.inspection?.start !== undefined;
    const finished = !following && playback.time >= end;
    const phase = following ? "Detalle de la operación" : timeline.phaseAt(playback.time, playback.completeCapture, scale);
    const phaseText = !following && playback.group !== null && playback.focusStatus
      ? `${phase} · ${playback.focusStatus}` : phase;
    if (el("replay-phase").textContent !== phaseText) el("replay-phase").textContent = phaseText;
    const changes = timeline.expiryChanges(playback.time);
    const legs = finished ? [] : timeline.collectLegs(playback.time, playback.group ?? null, playback.run.v, view.trailLimit(), scale);
    const drawn = view.present(playback.time, timeline.seek(playback.time), legs, timeline, changes, finished, scale);
    const counter = el("replay-drawn");
    if (drawn && counter.parentElement.open) {
      const [position, forwarded, ack, returned, metrics] = drawn;
      const context = legs.reduce((count, leg) => count + Number(Boolean(leg.globalSample)), 0);
      const text = `Estelas activas · POSICION al servidor ${position}${context ? ` (${context} de contexto global)` : ""}, a vecinos ${forwarded} · ACK al servidor ${ack}, al emisor ${returned} · MÉTRICAS ${metrics} · observaciones elegibles fuera de cupo ${finished ? 0 : timeline.traceOmitted}.`;
      if (counter.textContent !== text) counter.textContent = text;
    }
    if (changes.ids.length || playback.shownExpired !== timeline.expiredNow) {
      playback.shownExpired = timeline.expiredNow;
      el("replay-expired-clients").textContent = `Clientes con expiración registrada · ${number(timeline.expiredClientCount)} en la fuente · ${number(timeline.expiredNow)} hasta este instante.`;
    }
    const client = Number(el("replay-id").value);
    const position = el("scene-controls").hidden ? null : playback.pinned ?? timeline.clientAt(client, playback.time);
    updateObservation();
    const instant = Math.round(timeline.origin + playback.time * 1e9);
    if (!card.hidden) drawClientCard(instant);
    const proposed = playback.pinned;
    view.showProposal(proposed && proposed.generated_ns <= instant
      && !(proposed.end_ns != null && proposed.end_ns <= instant) ? proposed : null);
    if (playback.selected != null) {
      const accepted = playback.evidence?.acceptTimes.findLast((stamp) => stamp <= instant);
      const ackAge = accepted == null ? Infinity : (instant - accepted) / 1e9;
      const expired = playback.pinned ? proposed.state === "expirada" && proposed.end_ns != null && proposed.end_ns <= instant
        : timeline.expiredAt(playback.selected) <= playback.time;
      view.operationState(expired, ackAge < 0.06 * scale);
    }
    const observedState = position?.end_ns && position.end_ns <= instant ? position.state
      : position?.sent_ns && position.sent_ns <= instant ? "enviada" : "generada";
    const rtt = observedState === "completa" ? ` · RTT ${number(position.rtt_ms)} ms` : "";
    el("replay-position").textContent = position
      ? `Cliente ${client} · grupo ${position.group} · I${position.iteration} · coordenadas RAC (${position.coords.join(", ")}) · generación +${number(timeline.seconds(position.generated_ns) * 1000)} ms · ${observedState}${rtt}`
      : `Cliente ${client} · posición registrada todavía no disponible en esta fuente.`;
    comparison.update(playback.time);
    if (client !== playback.expiryClient) {
      playback.expiryClient = client;
      const target = el("replay-client-expirations");
      const expirations = timeline.clientExpirations(client);
      target.replaceChildren(...expirations.map((row) => button(`Expiración I${row.iteration}`, () => inspectOperation(row))));
      target.hidden = !expirations.length;
    }
  }

  async function loadReplay() {
    const current = playback;
    const version = ++replayVersion;
    const { source, catalog: { sources } } = current;
    const count = sources.reduce((total, item) => total + item.rows, 0);
    const url = reportUrl(current.run.session);
    sourceRequest?.abort();
    focusRequest?.abort();
    sourceRequest = new AbortController();
    const { signal } = sourceRequest;
    el("replay-note").textContent = "Leyendo posiciones binarias…";
    current.playing = false;
    current.timeline = null;
    comparison.reset();
    current.pinned = current.inspection = current.group = current.selected = null;
    card.hidden = true;
    current.expiryClient = current.shownExpired = null;
    current.focusLoaded = false;
    el("replay-operation").hidden = true;
    el("replay-play").textContent = "Reproducir";
    const response = await fetch(`${url}/positions.racbin?generator=${encodeURIComponent(source)}`, { signal });
    if (!response.ok) throw new Error((await response.json()).error);
    let percent = -1;
    const model = await loadBinaryTimeline(response.body, count, current.run.n, current.catalog.record_bytes, (loaded) => {
      const progress = Math.floor(loaded * 100 / count);
      if (version !== replayVersion || progress === percent) return;
      percent = progress;
      const message = `Leyendo posiciones binarias · ${progress} %`;
      el("replay-note").textContent = message;
      view.resultNote(message);
    });
    if (version !== replayVersion) return;
    let trace = null;
    let traceError = "";
    if (current.catalog.detail && (current.catalog.aligned || current.catalog.remote)) {
      try {
        trace = await api(`${url}/trace?overview=1&drawing=1&generator=${encodeURIComponent(source)}`, undefined, signal);
      } catch (error) {
        traceError = ` Error al leer la traza · ${error.message}`;
      }
    }
    if (version !== replayVersion) return;
    view.openReplay(current.run, !model.expirations().next().done);
    current.timeline = model;
    current.overview = trace;
    model.setTrace(trace);
    const first = current.timeline.operation(0);
    comparison.setSource(model, current.run.n, current.run.v, first.group);
    const duration = current.timeline.duration;
    current.step = duration <= 5 ? 0.005 : 0.5;
    if (current.initialSpeed === undefined) {
      current.initialSpeed = duration <= 0.5 ? "0.01" : duration <= 5 ? "0.05" : "1";
      el("replay-speed").value = current.initialSpeed;
    }
    labelReplayStep(current.step);
    current.expiryStarts = [0];
    current.expiryPage = 0;
    showExpirations();
    el("replay-iteration").max = current.run.i;
    el("replay-id").max = current.run.n;
    el("replay-id").value = first.client;
    el("replay-group-id").max = current.run.n / current.run.v;
    el("replay-group-id").value = first.group;
    el("replay-seek").min = playback.timeline.start;
    el("replay-seek").max = duration;
    el("replay-seek").step = duration < 0.5 ? ".0001" : ".001";
    const dropped = trace?.sources.reduce((sum, source) => sum + (source.cap ?? 0) + (source.outside_window ?? 0), 0) ?? 0;
    const { positionForwarded, ackInbound, ackReceived, ackForwarded, metrics, metricsSent } = current.timeline.traceCoverage;
    el("metrics-legend").hidden = !(metrics || metricsSent);
    el("metrics-legend-label").textContent = metricsSent
      ? "MÉTRICAS · envío y pulso al recibir" : "MÉTRICAS · pulso de recepción";
    const traceWindow = Math.max(0, ...(trace?.sources.map((source) => source.window ?? 0) ?? []));
    const traceGroups = new Set(trace?.events.map(({ group, origin, target, kind }) =>
      group ?? Math.floor(((kind === "ACK" ? target : origin) - 1) / current.run.v) + 1) ?? []);
    const uncorrelated = Object.entries(trace?.uncorrelated ?? {});
    const excluded = uncorrelated.length
      ? ` Sin correlación temporal · ${uncorrelated.map(([type, count]) => `${type} ${number(count)}`).join(", ")}.` : "";
    const phaseCoverage = trace?.timed
      ? `Vista parcial · ${number(trace.events.length)}/${number(trace.matching)} observaciones comparables incluidas en la muestra, ${number(traceGroups.size)}/${number(current.run.n / current.run.v)} grupos con traza. Muestra · reenvíos POSICION ${number(positionForwarded)}, ACK vecino → servidor ${number(ackInbound)} (${number(ackReceived)} recepciones), ACK servidor → emisor ${number(ackForwarded)}, MÉTRICAS enviadas ${number(metricsSent)}, recibidas ${number(metrics)}. Omisiones de captura por límite o ventana ${number(dropped)}.${traceWindow ? ` Ventanas de captura de hasta ${number(traceWindow)} s por fuente.` : ""}`
      : "Actividad de grupos calculada con los envíos de POSICION grabados. Los reenvíos, ACK y MÉTRICAS requieren trazas con reloj correlacionado.";
    const omitted = sources.reduce((sum, item) => sum + item.dropped, 0);
    const generated = sources.reduce((sum, item) => sum + item.generated, 0);
    const expected = current.catalog.expected || sources.reduce((sum, item) => sum + item.expected, 0);
    const holes = sources.reduce((sum, item) => sum + item.gaps.length, 0);
    const partial = omitted || count < expected || sources.some((item) => item.error);
    current.completeCapture = !partial && count === current.run.n * current.run.i
      && (current.run.complete ?? 0) + (current.run.expired ?? 0) === count;
    el("replay-coverage").textContent = `${partial ? "Captura parcial" : "Captura estándar"} · ${number(count)}/${number(expected)} operaciones previstas en esta selección · ${number(generated)} generadas · ${number(omitted)} omitidas${holes ? ` en ${number(holes)} tramos registrados` : ""}.`;
    const causal = trace?.causal;
    const sampledClosures = causal ? ` Muestra causal · ${number(causal.planned)} operaciones seleccionadas · cierres grabados por origen ${Object.entries(causal.closed_by_source).map(([source, count]) => `${source} ${number(count)}`).join(", ") || "sin registro"}.` : "";
    el("replay-trace-coverage").textContent = phaseCoverage + sampledClosures + (trace?.approximate
      ? ` Cronología estimada.${trace.ambiguous_pairs ? ` ${number(trace.ambiguous_pairs)} pares con orden incierto en esta muestra.` : ""}` : "") + excluded + traceError;
    const clocks = current.catalog.clocks ?? {};
    el("replay-clocks").textContent = current.catalog.remote
      ? Object.entries(clocks).map(([name, clock]) => `${name} · ±${number(clock.uncertainty_ns / 1e6)} ms en anclas · ${clock.rejected} rechazos`).join(" | ")
        + (current.catalog.aligned ? "" : " Única fuente con posiciones.")
      : "";
    el("replay-motion").textContent = `Transición visual de hasta ${POSITION_TRANSITION_SECONDS * 1000} ms desde el instante registrado.`;
    el("replay-note").textContent = "";
    el("replay-events").replaceChildren();
    el("replay-events-more").hidden = true;
    el("replay-pending").hidden = true;
    el("replay-focus-coverage").hidden = true;
    seek(current.timeline.start);
  }

  function reserveReplay(session) {
    return new Promise((resolve, reject) => {
      const connection = new EventSource(reportUrl(session, "lease"));
      const fail = (error) => {
        connection.close();
        reject(error);
      };
      const reservation = { close: () => fail(new DOMException("Cambio de vista", "AbortError")) };
      lease = reservation;
      connection.onerror = () => fail(new Error("La grabación está en uso, se ha eliminado o el servidor no responde."));
      connection.onmessage = ({ data }) => {
        if (data !== "locked") return;
        connection.onerror = () => {
          if (lease !== reservation) return;
          exitReplay();
          view.resultNote("Se perdió la conexión con la grabación. Vuelve a abrirla desde Historial.");
        };
        resolve();
      };
    });
  }

  window.addEventListener("pagehide", exitReplay);
  window.addEventListener("pageshow", (event) => { if (event.persisted) location.reload(); });

  async function startReplay(run) {
    const version = ++replayVersion;
    await reserveReplay(run.session);
    if (version !== replayVersion) throw new DOMException("Cambio de vista", "AbortError");
    let catalog, source;
    try {
      catalog = await api(reportUrl(run.session, "replay"));
      source = replaySource(catalog);
    } catch (error) {
      if (version === replayVersion) exitReplay();
      throw error;
    }
    if (version !== replayVersion) throw new DOMException("Cambio de vista", "AbortError");
    playback = { run, catalog, source, playing: false, time: 0 };
    try {
      await loadReplay();
    } catch (error) {
      if (playback?.run === run) exitReplay();
      throw error;
    }
    dialog.close();
    view.resultNote("");
  }

  function exitReplay() {
    replayVersion++;
    lease?.close();
    lease = null;
    if (!playback) return;
    sourceRequest?.abort();
    focusRequest?.abort();
    comparison.reset();
    playback = null;
    card.hidden = true;
    view.closeReplay();
  }

  el("replay-close").addEventListener("click", () => view.setExplorer(false));
  function scrub(time) {
    if (!playback?.timeline) return;
    playback.playing = false;
    el("replay-play").textContent = "Reproducir";
    seek(time);
  }
  el("replay-seek").addEventListener("input", (event) => scrub(Number(event.target.value)));
  function labelReplayStep(step) {
    for (const [id, sign, action] of [
      ["replay-back", "−", "Retroceder"], ["replay-next", "+", "Avanzar"],
    ]) {
      const button = el(id);
      const stepLabel = Number(el("replay-speed").value) <= 0.01 ? "1 ms" : step < 0.01 ? "5 ms" : "0,5 s";
      button.title = sign + stepLabel;
      button.setAttribute("aria-label", `${action} ${stepLabel}`);
    }
  }

  function stepReplay(direction) {
    if (!playback) return;
    const slow = Number(el("replay-speed").value) <= 0.01;
    scrub(playback.time + direction * (slow ? 0.001 : playback.step));
  }

  el("replay-speed").addEventListener("change", () => {
    if (!playback) return;
    labelReplayStep(playback.step);
    seek(playback.time);
  });
  el("replay-back").addEventListener("click", () => stepReplay(-1));
  el("replay-next").addEventListener("click", () => stepReplay(1));
  el("replay-play").addEventListener("click", () => {
    if (!playback?.timeline) return;
    if (playback.time >= replayEnd(visualScale(replayTimeScale(Number(el("replay-speed").value))))) {
      seek(playback.inspection?.start ?? 0);
    }
    playback.playing = !playback.playing;
    el("replay-play").textContent = playback.playing ? "Pausa" : "Reproducir";
  });
  function drawClientCard(instant) {
    const { run, timeline, selected, cardRows, pinned, evidence } = playback;
    const active = timeline.clientAt(selected, playback.time);
    const iteration = pinned?.iteration ?? active?.iteration ?? 1;
    for (const [index, control] of [...el("client-iterations").children].entries()) {
      const row = cardRows[index];
      const state = iterationSnapshot(row, instant, run).state;
      control.dataset.state = state;
      control.title = row ? state : "Sin posición en esta fuente";
      control.setAttribute("aria-label", `I${index + 1} · ${control.title}`);
      control.setAttribute("aria-pressed", String(index + 1 === iteration));
    }
    const row = cardRows[iteration - 1];
    const snapshot = iterationSnapshot(row, instant, run, pinned ? evidence : null);
    const { state, pending, received, expected, partialCount, rtt, retries } = snapshot;
    const pendingKey = pending ? `${iteration}:${pending.join(",")}` : "";
    if (playback.shownPending !== pendingKey) {
      playback.shownPending = pendingKey;
      view.highlightOperation({ client: selected }, pending ?? []);
    }
    const fields = [
      ["Estado", state],
      ["Destino propuesto", row && state !== "No iniciada" ? row.coords.join(", ") : null],
      ["ACK aceptados", expected == null ? null : `${partialCount ? "≥" : ""}${received ?? "—"} / ${expected}`],
      ["RTT", rtt == null ? null : `${number(rtt)} ms`],
      ["Reintentos", retries],
      ["Vecinos pendientes", pending?.join(", ")],
    ].filter(([, value]) => value != null);
    const coverage = !row ? "Sin posición en esta fuente."
      : evidence ? `${evidence.partial ? "Traza parcial" : "Recorrido observado"} · ${number(100 * evidence.primarySeen / evidence.primaryExpected)} % del recorrido principal · ${evidence.observedAccepted}/${run.v - 1} ACK con aceptación observada.` : "";
    const signature = JSON.stringify([fields, coverage]);
    if (playback.cardSignature !== signature) {
      playback.cardSignature = signature;
      el("client-card-data").replaceChildren(...fields.flatMap(([label, value]) => {
        const dt = document.createElement("dt"), dd = document.createElement("dd");
        dt.textContent = label;
        dd.textContent = value;
        return [dt, dd];
      }));
      el("client-card-coverage").textContent = coverage;
    }
    el("client-card-follow").disabled = !row;
  }

  function selectClient(client) {
    if (!playback?.timeline || !Number.isInteger(client) || client < 1 || client > playback.run.n) return;
    clearDetail();
    openClientCard(client);
    focusClient(client);
    view.highlightOperation({ client }, []);
    seek(playback.time);
  }

  function openClientCard(client) {
    const current = playback;
    current.selected = client;
    current.cardSignature = null;
    current.shownPending = null;
    const group = Math.floor((client - 1) / current.run.v) + 1;
    el("replay-id").value = client;
    el("replay-group-id").value = group;
    el("client-card-title").textContent = `Cliente ${client} · Grupo ${group}`;
    current.cardRows = Array.from({ length: current.run.i }, (_, index) => {
      const entry = current.timeline.indexOf(client, index + 1);
      return entry < 0 ? null : current.timeline.operation(entry);
    });
    el("client-iterations").replaceChildren(...current.cardRows.map((row, index) => {
      const control = button(`I${index + 1}`, () => inspectOperation(row, false));
      control.disabled = !row;
      return control;
    }));
    card.hidden = false;
  }

  function focusClient(client) {
    const current = playback;
    const group = Math.floor((client - 1) / current.run.v);
    view.focus(client, current.run.v);
    if (current.group === group && current.focusLoaded && !current.pinned) return;
    current.group = group;
    current.focusStatus = null;
    current.focusLoaded = false;
    focusRequest?.abort();
    current.timeline.setFocusedTrace(group, null);
    const label = el("replay-focus-coverage");
    label.hidden = Boolean(current.pinned);
    if (current.pinned) return;
    const covered = current.overview?.sources.some((row) => row.comparable && (!row.detailed
      || row.groups.includes(group + 1) || row.clients.some((id) => Math.floor((id - 1) / current.run.v) === group)));
    if (!covered) {
      label.textContent = `Grupo ${group + 1} · solo envíos de POSICION en esta grabación.`;
      current.focusStatus = "Solo envíos de POSICION";
      return;
    }
    focusRequest = new AbortController();
    const { signal } = focusRequest;
    label.textContent = `Grupo ${group + 1} · cargando la traza selectiva…`;
    current.focusStatus = "Cargando traza del grupo";
    const url = reportUrl(current.run.session, `trace?overview=1&drawing=1&group=${group + 1}&generator=${encodeURIComponent(current.source)}`);
    api(url, undefined, signal).then((trace) => {
      if (signal.aborted || current !== playback || !current.timeline || current.pinned || current.group !== group) return;
      current.focusLoaded = true;
      const causal = trace.causal != null;
      current.focusStatus = trace.matching ? (causal ? "Muestra causal" : "Traza selectiva") : "Solo envíos de POSICION";
      current.timeline.setFocusedTrace(group, trace);
      const forwarded = trace.observed?.["ACK/offer"] ?? 0;
      const accepted = trace.observed?.["ACK/accept"] ?? 0;
      const expected = current.run.v * current.run.i;
      label.textContent = `Grupo ${group + 1} · ${causal ? `${number(trace.causal.planned)}/${number(expected)} iteraciones seleccionadas · ` : ""}${number(trace.events.length)}/${number(trace.matching)} observaciones comparables. ${number(accepted)}/${number(expected * (current.run.v - 1))} ACK únicos registrados en el emisor · ${number(forwarded)} reenvíos observados en el servidor. MÉTRICAS · ${number(trace.observed?.["METRICAS/send"] ?? 0)} envíos, ${number(trace.observed?.["METRICAS/receive"] ?? 0)} recepciones.`;
      seek(current.time);
    }).catch((error) => {
      if (!signal.aborted && current === playback) {
        label.textContent = error.message;
        current.focusStatus = "Traza del grupo inaccesible";
        seek(current.time);
      }
    });
  }
  el("replay-find").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!playback?.timeline) return;
    selectClient(Number(el("replay-id").value));
  });
  el("replay-group").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!playback?.timeline) return;
    const group = Number(el("replay-group-id").value);
    const client = (group - 1) * playback.run.v + 1;
    comparison.suggest(group);
    card.hidden = true;
    playback.selected = null;
    el("replay-id").value = client;
    clearDetail();
    focusClient(client);
    seek(playback.time);
  });
  function showExpirations() {
    const current = playback;
    const select = el("replay-expired");
    select.replaceChildren(new Option("Seleccionar", ""));
    const page = current.expiryPage;
    let visible = 0;
    let next = null;
    for (const index of current.timeline.expirations(current.expiryStarts[page])) {
      if (visible === 100) { next = index; break; }
      const row = current.timeline.operation(index);
      select.add(new Option(`Cliente ${row.client}, I${row.iteration}`, String(index)));
      visible++;
    }
    current.expiryStarts[page + 1] = next;
    el("replay-expired-prev").hidden = page === 0;
    el("replay-expired-next").hidden = next === null;
  }

  function clearDetail() {
    if (playback.pinned) playback.timeline.setTrace(playback.overview);
    playback.pinned = playback.inspection = playback.evidence = null;
    el("replay-seek").min = playback.timeline.start;
    el("replay-seek").max = playback.timeline.duration;
    el("replay-operation").hidden = true;
    el("replay-events").replaceChildren();
    el("replay-events-more").hidden = true;
    el("replay-events-more").onclick = null;
    el("replay-pending").hidden = true;
    el("replay-note").textContent = "";
    view.clearExpiration();
  }

  el("replay-expired-prev").addEventListener("click", () => { playback.expiryPage--; showExpirations(); });
  el("replay-expired-next").addEventListener("click", () => { playback.expiryPage++; showExpirations(); });
  el("replay-expired").addEventListener("change", (event) => {
    if (event.target.value !== "" && playback?.timeline) {
      const row = playback.timeline.operation(Number(event.target.value));
      view.setExplorer(false);
      inspectOperation(row, true, row.end_ns ?? row.generated_ns);
    }
  });

  function chooseOperation(client, iteration) {
    const index = playback.timeline.indexOf(client, iteration);
    if (index < 0) {
      clearDetail();
      el("replay-note").textContent = "La fuente carece de la posición de esta operación. El informe de errores conserva el desenlace conocido.";
      return;
    }
    return inspectOperation(playback.timeline.operation(index));
  }

  el("replay-jump").addEventListener("submit", (event) => {
    event.preventDefault();
    if (playback?.timeline) chooseOperation(Number(el("replay-id").value), Number(el("replay-iteration").value));
  });

  function showNeighbors(position, evidence) {
    const list = el("replay-pending-list");
    list.replaceChildren();
    const summary = document.createElement("li");
    summary.textContent = evidence.serverPosition ? "POSICION original recibida en servidor · observada."
      : "Recepción de POSICION en servidor · sin evidencia.";
    list.append(summary);
    for (const [id, stages] of evidence.neighbors) {
      const item = document.createElement("li");
      const known = routeStages.slice(1).filter(([stage]) => stages.has(stage)).map(([, title]) => title);
      const absent = routeStages.slice(1).filter(([stage]) => !stages.has(stage)).map(([, title]) => title);
      if (stages.has("late")) known.push("ACK tardío en emisor");
      if (stages.has("duplicate")) known.push("ACK duplicado en emisor");
      const final = evidence.pending?.includes(id) ? " · pendiente al expirar según máscara" : "";
      item.textContent = `Vecino ${id}${final}. ${known.length ? `Observado · ${known.join(", ")}. ` : ""}${absent.length ? `Sin evidencia · ${absent.join(", ")}.` : ""}`;
      list.append(item);
    }
    el("replay-pending").open = false;
    el("replay-pending").hidden = false;
  }

  function updateObservation() {
    const inspection = playback.inspection;
    if (!inspection) return;
    const instant = Math.round(playback.timeline.origin + playback.time * 1e9);
    const index = inspection.times.findLastIndex((at) => at <= instant);
    el("replay-operation-prev").disabled = !(inspection.times[0] < instant);
    el("replay-operation-next").disabled = !(inspection.times.at(-1) > instant);
    if (inspection.index === index) return;
    for (const control of inspection.buttons.get(inspection.times[inspection.index]) ?? []) {
      control.setAttribute("aria-current", "false");
    }
    inspection.index = index;
    const names = inspection.labels.get(inspection.times[index]);
    el("replay-operation-event").textContent = names?.length
      ? `${index + 1}/${inspection.times.length} · ${names[0]}${names.length > 1 ? ` (+${names.length - 1} en este instante)` : ""}`
      : "Antes de la primera observación";
    for (const control of inspection.buttons.get(inspection.times[index]) ?? []) control.setAttribute("aria-current", "true");
  }

  function stepObservation(direction) {
    const { timeline, time, inspection } = playback ?? {};
    if (!inspection) return;
    const at = Math.round(timeline.origin + time * 1e9);
    const next = direction > 0 ? inspection.times.find((stamp) => stamp > at)
      : inspection.times.findLast((stamp) => stamp < at);
    if (next !== undefined) scrub(timeline.seconds(next));
  }

  el("replay-operation-prev").addEventListener("click", () => stepObservation(-1));
  el("replay-operation-next").addEventListener("click", () => stepObservation(1));
  function overview() {
    if (!playback?.timeline) return false;
    el("replay-compare").open = false;
    view.setComparing(false);
    card.hidden = true;
    playback.selected = null;
    clearDetail();
    playback.group = null;
    playback.focusLoaded = false;
    focusRequest?.abort();
    playback.timeline.setFocusedTrace(null, null);
    el("replay-focus-coverage").hidden = true;
    view.overview();
    scrub(playback.time);
    return true;
  }


  function drawOperation(current, position, data, follow) {
    const { timeline, run } = current;
    const evidence = current.evidence = operationEvidence(position, run, data);
    const labels = new Map();
    for (const entry of evidence.entries) {
      if (!entry.comparable) continue;
      if (!labels.has(entry.at)) labels.set(entry.at, []);
      labels.get(entry.at).push(entry.label);
    }
    const start = timeline.seconds(Math.min(position.generated_ns, evidence.times[0] ?? position.generated_ns));
    const end = Math.max(timeline.seconds(evidence.end), timeline.seconds(evidence.times.at(-1)) + REPLAY_LEG_TAIL_SECONDS);
    const inspection = current.inspection = {
      ...(follow ? { start, end } : {}), times: evidence.times, labels, buttons: new Map(),
    };
    timeline.setTrace(evidence.trace, position);
    if (follow) {
      el("replay-seek").min = start;
      el("replay-seek").max = end;
    }
    el("replay-operation").hidden = false;
    const { pending: missing, accredited, observedAccepted } = evidence;
    const stamp = (value) => value == null ? "sin registro" : `+${number(timeline.seconds(value) * 1000)} ms`;
    const closure = position.state === "completa" ? "Confirmación" : position.state === "expirada" ? "Expiración" : "Cierre";
    const counters = accredited === null ? "Cierre sin total acreditado."
      : `${accredited}/${run.v - 1} acreditados al cierre · ${evidence.accreditedWithoutTrace} sin observación individual de aceptación.`;
    el("replay-operation-result").textContent = `Envío ${stamp(position.sent_ns)} · ${closure} ${stamp(position.end_ns)}. ${observedAccepted} ACK únicos con aceptación observada. ${counters}${missing ? ` Pendientes al expirar · ${missing.join(", ")}.` : ""}`;
    const observed = [...evidence.neighbors.values()];
    const counts = (stage) => observed.filter((stages) => stages.has(stage)).length;
    const timeout = evidence.deadline === null ? "" : " Plazo de 5 s desde el envío.";
    el("replay-note").textContent = `${evidence.partial ? "Diagnóstico parcial" : "Recorrido observado"} · ${number(100 * evidence.primarySeen / evidence.primaryExpected)} % del recorrido principal (${evidence.primarySeen}/${evidence.primaryExpected}) · ${counts("neighborPosition")}/${run.v - 1} recepciones POSICION en vecinos · ACK observados generados ${counts("generateAck")}, recibidos en servidor ${counts("serverAck")}, recibidos en emisor ${counts("originAck")}, aceptados ${counts("accept")}. Omisiones globales en fuentes de captura ${number(evidence.omitted)}, en esta consulta ${number(data?.truncated ?? 0)}.${timeout}`;
    view.highlightOperation(position, []);
    current.shownPending = null;
    showNeighbors(position, evidence);
    const reference = position.sent_ns ?? position.generated_ns;
    const list = el("replay-events");
    list.replaceChildren();
    const more = el("replay-events-more");
    let shown = 0;
    const showMore = () => {
      if (current !== playback || current.inspection !== inspection) return;
      for (const entry of evidence.entries.slice(shown, shown + 200)) {
        const row = document.createElement("li");
        if (entry.event?.phase === "late") row.className = "late-ack";
        const uncertainty = entry.event?.uncertainty_ns;
        const stamp = entry.comparable ? `${number((entry.at - reference) / 1e6)} ms${uncertainty ? ` ±${number(uncertainty / 1e6)} ms` : ""}`
          : `t local ${entry.at} ns`;
        const packet = entry.event?.datagram;
        const physical = packet ? ` · mensaje lógico de datagrama #${packet.id} de ese receptor (${packet.members > 1 ? `lote de ${packet.members}` : "individual"}, ${packet.bytes} B)`
          : entry.event ? " · mensaje lógico" : "";
        const ordering = entry.event?.order_uncertain ? " · orden entre productores indeterminado" : "";
        const label = `${stamp} · Observado · ${entry.label}${physical}${ordering}`;
        if (entry.comparable) {
          const control = button(label, () => scrub(timeline.seconds(entry.at)));
          control.setAttribute("aria-current", String(entry.at === inspection.times[inspection.index]));
          if (!inspection.buttons.has(entry.at)) inspection.buttons.set(entry.at, []);
          inspection.buttons.get(entry.at).push(control);
          row.append(control);
        } else {
          row.textContent = label;
        }
        list.append(row);
      }
      shown += 200;
      more.hidden = shown >= evidence.entries.length;
      if (more.hidden) more.onclick = null;
    };
    more.onclick = showMore;
    showMore();
    seek(current.time);
  }

  async function inspectOperation(position, follow = true, target = position.generated_ns) {
    const current = playback;
    clearDetail();
    openClientCard(position.client);
    current.pinned = position;
    el("replay-id").value = position.client;
    el("replay-iteration").value = position.iteration;
    el("replay-group-id").value = position.group;
    focusClient(position.client);
    scrub(current.timeline.seconds(position.generated_ns));
    drawOperation(current, position, null, follow);
    if (target !== position.generated_ns) scrub(current.timeline.seconds(target));
    if (!current.catalog.detail) return;
    const selected = current.inspection;
    try {
      const data = await api(reportUrl(current.run.session, `trace?client=${position.client}&iteration=${position.iteration}&generator=${encodeURIComponent(current.source)}`));
      if (current === playback && current.inspection === selected) drawOperation(current, position, data, follow);
    } catch (error) {
      if (current === playback && current.inspection === selected) el("replay-note").textContent += ` Traza inaccesible · ${error.message}`;
    }
  }

  return {
    overview,
    resume,
    selectClient,
    hasReplay: (session) => history.some((run) => run.session === session && run.replay),
    async inspect(session, row) {
      const run = history.find((item) => item.session === session && item.replay);
      if (!run) throw new Error("Grabación local ausente para este informe.");
      await startReplay(run);
      const index = playback.timeline.indexOf(row.client, row.iteration);
      if (index < 0) return chooseOperation(row.client, row.iteration);
      const position = playback.timeline.operation(index);
      await inspectOperation(position, true, position.end_ns ?? position.generated_ns);
    },
    refreshTrails() { if (playback?.timeline) seek(playback.time); },
    tick(dt) {
      if (!playback?.timeline || !playback.playing || dialog.open) return;
      const speed = replayTimeScale(Number(el("replay-speed").value));
      seek(playback.time + dt * speed);
      if (playback.time >= replayEnd(visualScale(speed))) {
        playback.playing = false;
        el("replay-play").textContent = "Reproducir";
      }
    },
  };
}
