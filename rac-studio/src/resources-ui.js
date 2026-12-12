import { number } from "./result.js";

const el = (id) => document.getElementById(id);
const MiB = 1024 ** 2;
const metrics = {
  cpu_core_pct: ["CPU · un núcleo", "%"],
  cpu_capacity_pct: ["CPU · capacidad total", "%"],
  worker_core_pct: ["CPU del worker · un núcleo", "%"],
  observed_threads_core_pct: ["CPU de hilos observados · un núcleo", "%"],
  rss_bytes: ["RSS", "MiB"],
  host_used_bytes: ["RAM usada del equipo", "MiB"],
  cgroup_bytes: ["Memoria imputada al cgroup", "MiB"],
  memory_capacity_pct: ["Ocupación de RAM", "%"],
  udp_drops: ["Descartes UDP acumulados", ""],
};

function reading(key, value) {
  if (!Number.isFinite(value)) return "—";
  const unit = metrics[key]?.[1];
  return `${number(unit === "MiB" ? value / MiB : value)}${unit ? " " + unit : ""}`;
}

function dataList(element, pairs) {
  element.replaceChildren(...pairs.filter(([, value]) => value != null).flatMap(([label, value]) => {
    const dt = document.createElement("dt"), dd = document.createElement("dd");
    dt.textContent = label;
    dd.textContent = value;
    return [dt, dd];
  }));
}

export function chartSegments(points) {
  const segments = [];
  let segment = [];
  for (const point of points) {
    if (point[1] != null) segment.push(point);
    else if (segment.length) {
      segments.push(segment);
      segment = [];
    }
  }
  if (segment.length) segments.push(segment);
  return segments;
}

function drawChart(target, key, points) {
  target.replaceChildren();
  const title = document.createElement("p");
  title.textContent = metrics[key][0];
  target.append(title);
  const segments = chartSegments(points);
  const data = segments.flat();
  if (!data.length) return;
  const graph = (name, attrs, parent) => {
    const node = document.createElementNS("http://www.w3.org/2000/svg", name);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
    parent.append(node);
    return node;
  };
  const plot = graph("svg", { viewBox: "0 0 370 112", role: "img",
    "aria-label": `${title.textContent} a lo largo del tiempo local` }, target);
  const maxTime = data.at(-1)[0];
  const maximum = Math.max(1, ...data.map((point) => point[1]));
  const x = (t) => 61 + (maxTime ? 300 * t / maxTime : 0);
  const y = (value) => 82 - 64 * value / maximum;
  graph("path", { d: "M60 12 V83 H362", fill: "none", stroke: "#564c42" }, plot);
  graph("text", { x: 56, y: 20, "text-anchor": "end" }, plot).textContent = reading(key, maximum);
  graph("text", { x: 56, y: 87, "text-anchor": "end" }, plot).textContent = "0";
  graph("text", { x: 361, y: 103, "text-anchor": "end" }, plot).textContent = `${number(maxTime)} s`;
  for (const segment of segments) {
    if (segment.length === 1) {
      graph("circle", { cx: x(segment[0][0]), cy: y(segment[0][1]), r: 2, fill: "#e5be94" }, plot);
    } else {
      graph("polyline", { points: segment.map(([t, value]) => `${x(t)},${y(value)}`).join(" "),
        fill: "none", stroke: "#e5be94", "stroke-width": 1.4 }, plot);
    }
  }
}

function showPreflight(memory) {
  const panel = el("resources-preflight");
  panel.hidden = !memory;
  panel.open = Boolean(memory?.margin_bytes < 0);
  if (!memory) return;
  const mib = (value) => `${number(value / MiB)} MiB`;
  const parts = memory.estimate;
  dataList(panel.querySelector("dl"), [
    ["RAM disponible", memory.available_bytes == null ? "—" : mib(memory.available_bytes)],
    ["Estimación preventiva", mib(memory.estimated_bytes)],
    ["Reserva", mib(memory.reserve_bytes)],
    ["Base genérica por cliente", `${number(memory.generic_per_client_bytes / 1024)} KiB`],
    ["Historial por cliente", `${number(memory.history_per_client_bytes / 1024)} KiB`],
    ["Margen resultante", memory.margin_bytes == null ? "—" : mib(memory.margin_bytes)],
    ["Estimación por roles · orientativa", mib(parts.total_bytes)],
    ["Servidor", mib(parts.server_bytes)],
    ...parts.generators.map((g) => [`${g.id} · ${number(g.clients)} clientes`, mib(g.estimated_bytes)]),
    ["Puertos por proceso + margen", `${number(memory.sockets_per_generator + memory.socket_margin)} / ${number(memory.ephemeral_ports)}`],
    ["Descriptores por contenedor", number(memory.nofile_per_container)],
    ["Reserva de sockets", memory.port_reservation_verified ? "Probada" : "Presupuesto calculado"],
  ]);
}

export function installResources(api) {
  const dialog = el("result-resources"), open = el("open-resources");
  const domainSelect = el("resources-domain"), componentSelect = el("resources-component");
  let session, controller, data, domain;
  const close = () => dialog.close();
  function fillComponent() {
    const row = domain?.components[Number(componentSelect.value)];
    const table = el("resources-summary"), series = el("resources-series");
    table.tBodies[0].replaceChildren();
    table.hidden = !row;
    series.replaceChildren();
    dataList(el("resources-capacity"), []);
    if (!row) return;
    dataList(el("resources-capacity"), [
      ["Clientes asignados", row.assigned == null ? null : number(row.assigned)],
      ["Capacidad efectiva", row.effective_cores == null ? null : `${number(row.effective_cores)} CPU`],
      ["Base de capacidad", row.capacity_source],
      ["Afinidad", row.affinity_cores == null ? null : number(row.affinity_cores)],
      ["Cuota CPU", row.quota_cores == null ? null : number(row.quota_cores)],
      ["RAM total / límite observado", row.memory_limit_bytes == null ? null : reading("rss_bytes", row.memory_limit_bytes)],
      ["RSS pico del informe", row.rss_peak_bytes == null ? null : reading("rss_bytes", row.rss_peak_bytes)],
      ["CPU media de vida · un núcleo", row.lifetime_cpu_core_pct == null ? null : reading("cpu_core_pct", row.lifetime_cpu_core_pct)],
      ["CPU media de vida · capacidad", row.lifetime_cpu_capacity_pct == null ? null : reading("cpu_core_pct", row.lifetime_cpu_capacity_pct)],
      ["Períodos limitados por cuota CPU", row.throttled_periods == null ? null : number(row.throttled_periods)],
      ["Errores de socket del proceso", row.socket_errors == null ? null : number(row.socket_errors)],
      ["Descartes UDP observados", row.udp_drops == null ? null : number(row.udp_drops)],
      ["Errores UDP de entrada", row.udp_input_errors == null ? null : number(row.udp_input_errors)],
      ["Errores UDP de búfer TX", row.udp_send_errors == null ? null : number(row.udp_send_errors)],
      ["Ámbito UDP", row.udp_drops != null || row.udp_input_errors != null || row.udp_send_errors != null ? row.udp_scope : null],
    ]);
    const available = Object.entries(metrics).filter(([key]) => row.metrics[key]);
    if (!available.length) {
      table.hidden = true;
      series.textContent = "Sin serie periódica disponible para este componente.";
      return;
    }
    for (const [key, [label]] of available) {
      const stats = row.metrics[key], line = table.tBodies[0].insertRow();
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = label;
      button.title = `Muestras válidas durante ${number(stats.covered_s)} s`;
      button.onclick = () => {
        for (const tab of table.querySelectorAll("button")) tab.setAttribute("aria-pressed", String(tab === button));
        drawChart(series, key, stats.points);
      };
      line.insertCell().append(button);
      line.insertCell().textContent = key === "udp_drops" ? "—" : reading(key, stats.mean);
      line.insertCell().textContent = reading(key, stats.peak);
    }
    table.querySelector("button").click();
  }

  function fillDomain() {
    domain = data?.domains[Number(domainSelect.value)];
    componentSelect.replaceChildren(...(domain?.components ?? []).map((row, i) => new Option(row.label, i)));
    const first = domain?.first_pressure;
    el("resources-pressure").textContent = first
      ? `Primer indicio en este reloj · ${first.components.join(", ")} · ${metrics[first.metric][0]} ≥90 % desde +${number(first.since_s)} s. No prueba la causa.`
      : domain ? "Sin indicio sostenido en las muestras de este equipo." : "";
    if (domain?.sample_error) el("resources-pressure").textContent += " Serie parcial por un error del monitor.";
    fillComponent();
  }

  open.addEventListener("click", async () => {
    if (!session) return;
    if (dialog.open) return close();
    el("result-graphs").close();
    dialog.show();
    open.setAttribute("aria-expanded", "true");
    el("resources-note").textContent = "Cargando mediciones…";
    controller?.abort();
    controller = new AbortController();
    const { signal } = controller;
    try {
      data = await api(`/api/runs/${session}/resources`, undefined, signal);
      if (signal.aborted) return;
      el("resources-note").textContent = data.domains.length
        ? "Cada serie usa el tiempo local del equipo. El orden entre equipos queda indeterminado."
        : "Esta ejecución no contiene mediciones de recursos.";
      el("resources-selectors").hidden = !data.domains.length;
      domainSelect.replaceChildren(...data.domains.map((row, i) => new Option(row.label, i)));
      showPreflight(data.preflight_memory);
      fillDomain();
    } catch (error) {
      if (!signal.aborted) el("resources-note").textContent = error.message;
    }
  });
  dialog.addEventListener("close", () => {
    controller?.abort();
    open.setAttribute("aria-expanded", "false");
  });
  domainSelect.onchange = fillDomain;
  componentSelect.onchange = fillComponent;
  return {
    close,
    session(id) {
      close();
      session = id;
      open.hidden = !id;
      domain = data = null;
      fillDomain();
      el("resources-selectors").hidden = el("resources-preflight").hidden = true;
    },
  };
}
