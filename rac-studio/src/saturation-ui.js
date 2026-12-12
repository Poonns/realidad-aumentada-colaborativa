import { number } from "./result.js";

export function saturationPoints(history, profile) {
  return history.filter((run) => run.experiment === "saturation"
    && ["v", "i", "workers", "generators"].every((key) => run[key] === profile[key]))
    .sort((a, b) => a.n - b.n);
}

const percent = (value) => {
  if (!Number.isFinite(value)) return "—";
  const formatted = number(value);
  if (value < 100 && formatted === "100") return "<100 %";
  if (value > 0 && formatted === "0") return ">0 %";
  return `${formatted} %`;
};
const mib = (kib) => Number.isFinite(kib) ? number(kib / 1024) : "—";
const countWithRate = (count, rate) => Number.isFinite(count) && Number.isFinite(rate)
  ? `${number(count)} · ${percent(rate)}` : number(count);

function notes(run) {
  if (run.outcome === "cierre válido" && run.administrative_close === true
    && Number.isInteger(run.iterations_started) && run.iterations_started > 0
    && run.expired === run.iterations_started && run.complete === 0 && run.iterations_unresolved === 0) {
    return "100 % de iteraciones expiradas";
  }
  const lines = [];
  if (run.outcome !== "cierre válido" || run.iterations_unresolved !== 0) lines.push("Faltan resultados.");
  if (run.reason && run.reason !== "integridad inferior al 99 %") lines.push(run.reason);
  if (run.iterations_unresolved > 0) lines.push(`${number(run.iterations_unresolved)} iniciadas sin desenlace.`);
  const partial = run.partial_iterations;
  if (partial) {
    lines.push(`Lecturas disponibles (${partial.generators}/${run.generators} generadores) · iniciadas ${number(partial.started)} · completadas ${number(partial.complete)} · expiradas ${number(partial.expired)}.`);
  }
  return lines.join("\n") || "—";
}

export function saturationRow(run) {
  const ownCpu = run.server_cpu_data_percent;
  const completeRate = Number.isFinite(run.complete) && run.iterations_started > 0
    ? 100 * run.complete / run.iterations_started : null;
  const generatorLines = [
    `CPU DATA ${percent(run.generator_cpu_data_percent_sum)}`,
    `Suma picos RSS ${mib(run.generator_rss_kib_sum)} · UDP ${number(run.generator_udp_drops)}`,
    ...Object.entries(run.generator_resources ?? {}).map(([id, usage]) =>
      `${id} · CPU proceso ${percent(usage.cpu_lifetime_percent)} · RSS pico ${mib(usage.rss_peak_kib)} · UDP ${number(usage.udp_drops)}`),
  ];
  return [
    number(run.n), number(run.iterations_expected), number(run.iterations_started),
    countWithRate(run.complete, completeRate), countWithRate(run.expired, run.expiry_percent_started),
    percent(run.integrity),
    [run.rtt_mean_ms, run.rtt_p95_ms, run.rtt_p99_ms].map(number).join(" / "),
    number(run.positions_per_s),
    `CPU ${Number.isFinite(ownCpu) ? `DATA ${percent(ownCpu)}` : percent(run.server_cpu_percent)}\nRSS pico ${mib(run.server_rss_kib)} · UDP ${number(run.server_udp_drops)}`,
    generatorLines.join("\n"), notes(run),
  ];
}

function element(tag, text, parent) {
  const node = document.createElement(tag);
  node.textContent = text;
  parent.append(node);
  return node;
}

function draw(target, runs) {
  target.replaceChildren();
  if (!runs.length) {
    target.textContent = "Sin mediciones de saturación para esta configuración.";
    return;
  }
  const low = runs[0].n, high = runs.at(-1).n;
  const svg = (name, attributes, parent) => {
    const node = document.createElementNS("http://www.w3.org/2000/svg", name);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    parent.append(node);
    return node;
  };
  const chart = svg("svg", { viewBox: "0 0 540 200", role: "img",
    "aria-label": "Porcentaje observado de expiraciones sobre iniciadas frente a clientes N" }, target);
  for (const rate of [0, 25, 50, 75, 100]) {
    const y = 164 - rate * 1.45;
    svg("line", { x1: 60, x2: 505, y1: y, y2: y, stroke: "#504942" }, chart);
    svg("text", { x: 53, y: y + 4, "text-anchor": "end" }, chart).textContent = percent(rate);
  }
  for (const run of runs) {
    if (!Number.isFinite(run.expiry_percent_started)) continue;
    const x = low === high ? 282 : 65 + 435 * (run.n - low) / (high - low);
    const y = 164 - run.expiry_percent_started * 1.45;
    const marker = svg("circle", { cx: x, cy: y, r: 5, fill: "#dfc7a9", stroke: "#161514" }, chart);
    svg("title", {}, marker).textContent = `N=${number(run.n)} · ${percent(run.expiry_percent_started)}`;
  }
  for (const [x, value] of low === high ? [[282, low]] : [[65, low], [500, high]]) {
    svg("text", { x, y: 187, "text-anchor": "middle" }, chart).textContent = number(value);
  }
  svg("text", { x: 524, y: 187 }, chart).textContent = "N";
  const table = element("table", "", target);
  table.setAttribute("aria-label", "Mediciones de saturación");
  const headings = element("tr", "", element("thead", "", table));
  for (const label of ["N", "Previstas", "Iniciadas", "Completadas", "Expiradas", "Integridad",
    "RTT medio / p95 / p99 (ms)", "Posiciones/s", "Servidor", "Generadores", "Observaciones"]) {
    element("th", label, headings).scope = "col";
  }
  const body = element("tbody", "", table);
  for (const run of runs) {
    const row = element("tr", "", body);
    for (const value of saturationRow(run)) element("td", value, row);
  }
}

export function installSaturation(api, history, start) {
  const dialog = document.getElementById("saturation");
  const form = document.getElementById("saturation-form");
  const target = document.getElementById("saturation-chart");
  const status = document.getElementById("saturation-status");
  let rows = [];
  const profile = () => Object.fromEntries([...new FormData(form)].map(([key, value]) => [key, Number(value)]));
  const update = () => draw(target, saturationPoints(rows, { ...profile(), workers: 6 }));
  async function open(run = null) {
    if (run) {
      for (const field of ["n", "v", "i", "generators"]) form.elements.namedItem(field).value = run[field];
    }
    if (!dialog.open) dialog.showModal();
    rows = history();
    update();
    try {
      rows = await api("/api/history");
      update();
    } catch (error) {
      status.textContent = error.message;
    }
  }
  document.getElementById("open-saturation").addEventListener("click", () => open());
  form.addEventListener("input", update);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const submit = form.querySelector("[type=submit]");
    submit.disabled = true;
    try {
      status.textContent = "";
      await start({ ...profile(), profile: "saturation" });
      if (dialog.open) dialog.close();
    } catch (error) {
      status.textContent = error.message;
    } finally {
      submit.disabled = false;
    }
  });
  return { open };
}
