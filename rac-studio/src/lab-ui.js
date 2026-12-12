const pcColors = ["#69e0da", "#f084be", "#f6c680", "#ab9dfa", "#9bde81"];
const columns = ["Nivel", "N", "V", "I", "Workers", "Cuotas PC1–PC5", "Mediciones", ""];

const series = (label, key) => ({ label, value: (run) => run[key] });
const throughput = [series("Posiciones/s", "positions_per_s")];
const latency = ["medio", "p95", "p99"].map((label, index) => series(label,
  ["rtt_mean_ms", "rtt_p95_ms", "rtt_p99_ms"][index]));
const metrics = [
  ["Throughput frente a N", "B", "n", "posiciones/s", throughput],
  ["RTT frente a N", "B", "n", "ms", latency],
  ["Expiraciones frente a N", "B", "n", "% de iniciadas", [series("Expiradas", "expiry_percent_started")]],
  ["CPU servidor frente a N", "B", "n", "% de un núcleo en DATA", [series("Servidor", "server_cpu_data_percent")]],
  ["CPU de cada PC frente a N", "B", "n", "% de CPU lógica del equipo", pcColors.map((_, j) => ({
    label: `PC${j + 1}`, value: (run) => run.physical_resources?.[`PC${j + 1}`]?.cpu_capacity_percent,
  }))],
  ["Throughput frente a V", "C", "v", "posiciones/s", throughput],
  ["RTT frente a V", "C", "v", "ms", latency],
  ["Duración DATA frente a I", "D", "i", "s", [series("DATA", "data_s")]],
  ["Throughput frente a workers", "E", "workers", "posiciones/s", throughput],
  ["Tráfico frente a throughput", "B", "positions_per_s", "MiB por sesión",
    ["rx", "tx"].map((direction) => ({
      label: direction.toUpperCase(),
      value: (run) => Number.isFinite(run[`server_${direction}_bytes`]) ? run[`server_${direction}_bytes`] / 2 ** 20 : null,
    }))],
];
const number = new Intl.NumberFormat("es-ES", { maximumFractionDigits: 2 });
const readList = (value) => value.split(",").map((part) => part.trim() === "" ? NaN : Number(part.trim()));
const node = (tag, text, parent) => {
  const item = document.createElement(tag);
  item.textContent = text;
  parent.append(item);
  return item;
};

export function labPoints(catalog, metric, caseSuite) {
  const [, suite, axis, , definitions] = metrics[metric];
  const cases = catalog.cases.filter((item) => item.suite === (suite === "B" && caseSuite === "F" ? "F" : suite));
  const measured = new Map(catalog.results.map((result) => [result.session, result]));
  const output = [];
  for (const [index, definition] of definitions.entries()) {
    const groups = new Map();
    for (const item of cases) for (const id of item.results ?? []) {
      const row = measured.get(id);
      if (!row || row.outcome !== "cierre válido") continue;
      const x = row[axis], y = definition.value(row);
      if (!Number.isFinite(x) || !Number.isFinite(y)) continue;
      const label = suite === "C" ? `${definition.label} · N=${number.format(row.n)}` : definition.label;
      if (!groups.has(label)) groups.set(label, []);
      groups.get(label).push({ x, y, id });
    }
    for (const [label, points] of groups) {
      output.push({ label, points, color: pcColors[metric === 4 ? index : output.length % pcColors.length] });
    }
  }
  return output;
}

function chart(target, metric, data) {
  target.replaceChildren();
  const [title, , xLabel, unit] = metrics[metric];
  const points = data.flatMap(({ points }) => points);
  if (!points.length) {
    node("p", "Todavía no hay mediciones válidas para esta comparación.", target);
    return null;
  }
  const svg = (name, attributes, parent) => {
    const child = document.createElementNS("http://www.w3.org/2000/svg", name);
    for (const [key, value] of Object.entries(attributes)) child.setAttribute(key, value);
    parent.append(child);
    return child;
  };
  const out = svg("svg", { xmlns: "http://www.w3.org/2000/svg", viewBox: "0 0 640 320", role: "img", "aria-label": title }, target);
  svg("rect", { width: 640, height: 320, fill: "#181716" }, out);
  const label = (x, y, value, fill = "#f4ede5", align = "start") => {
    svg("text", { x, y, fill, "text-anchor": align, "font-family": "system-ui", "font-size": 13 }, out).textContent = value;
  };
  label(65, 20, `${title} · ${unit}`);
  const min = Math.min(...points.map(({ x }) => x)), max = Math.max(...points.map(({ x }) => x));
  const highest = Math.max(1, ...points.map(({ y }) => y));
  for (let rank = 0; rank <= 4; rank++) {
    const y = 235 - 45 * rank;
    svg("line", { x1: 65, x2: 610, y1: y, y2: y, stroke: "#514b46" }, out);
    label(59, y + 4, number.format(highest * rank / 4), undefined, "end");
  }
  for (const value of min === max ? [min] : [min, max]) {
    const x = min === max ? 330 : value === min ? 70 : 600;
    label(x, 255, number.format(value), undefined, "middle");
  }
  label(330, 275, xLabel === "positions_per_s" ? "Posiciones completas/s" : xLabel.toUpperCase(), undefined, "middle");
  for (const [index, { label: name, points: samples, color }] of data.entries()) {
    label(18 + (index % 3) * 207, 295 + Math.floor(index / 3) * 17, name, color);
    for (const { x, y, id } of samples) {
      const dot = svg("circle", { cx: min === max ? 330 : 70 + 530 * (x - min) / (max - min),
        cy: 235 - 180 * y / highest, r: 4, fill: color }, out);
      svg("title", {}, dot).textContent = `${name} · ${number.format(x)} / ${number.format(y)} · ${id.slice(0, 8)}`;
    }
  }
  return out;
}

export function installLab(api, prepare) {
  const panel = document.getElementById("lab-panel");
  const form = document.getElementById("lab-settings");
  const selector = document.getElementById("lab-suite");
  const metric = document.getElementById("lab-metric");
  const status = document.getElementById("lab-status");
  const levels = document.getElementById("lab-levels");
  const exportGraph = document.getElementById("lab-export");
  const graph = document.getElementById("lab-graph");
  let catalog, drawing;
  metrics.forEach(([label], index) => metric.add(new Option(label, index)));

  function show() {
    if (!catalog) return;
    levels.replaceChildren();
    const configuration = catalog.settings;
    const table = node("table", "", levels);
    const header = node("tr", "", node("thead", "", table));
    for (const label of columns) node("th", label, header).scope = "col";
    const body = node("tbody", "", table);
    for (const item of catalog.cases.filter(({ suite }) => suite === selector.value)) {
      const tr = node("tr", "", body);
      for (const value of [item.id, item.n, item.v, item.i, item.workers, item.quotas.join(" / "),
        item.error ?? `${item.results?.length ?? 0}/${configuration.repeats}`]) node("td", String(value), tr);
      const button = node("button", "Preparar", node("td", "", tr));
      button.type = "button";
      button.disabled = !configuration.host || Boolean(item.error);
      button.onclick = async () => {
        button.disabled = true;
        try {
          await prepare(item.id);
          panel.closest("dialog").close();
        } catch (error) {
          status.textContent = error.message;
        } finally {
          button.disabled = false;
        }
      };
    }
    drawing = chart(graph, Number(metric.value), labPoints(catalog, Number(metric.value), selector.value));
    exportGraph.disabled = !drawing;
    const attempts = catalog.results.filter((run) => run.lab.suite === selector.value && run.outcome !== "cierre válido");
    for (const run of attempts) node("p", `${run.lab.case} · ${run.outcome} · ${run.reason ?? "falta un cierre validado"}`, levels);
  }

  async function load() {
    catalog = await api("/api/lab");
    for (const [key, value] of Object.entries(catalog.settings)) {
      form.elements.namedItem(key).value = key === "quotas"
        ? Object.entries(value).map(([n, quotas]) => `${n}: ${quotas.join(",")}`).join("\n")
        : value;
    }
    show();
  }

  panel.addEventListener("toggle", () => { if (panel.open) load().catch((error) => { status.textContent = error.message; }); });
  selector.addEventListener("change", show);
  metric.addEventListener("change", show);
  form.onsubmit = async (event) => {
    event.preventDefault();
    try {
      const data = Object.fromEntries(new FormData(form));
      const lines = data.quotas.split("\n").filter((line) => line.trim());
      const quotas = Object.fromEntries(lines.map((line) => {
        const [n, list, tail] = line.split(":");
        if (!n || !list || tail !== undefined) throw new Error("Formato de cuota: N: PC1,PC2,PC3,PC4,PC5");
        return [n.trim(), readList(list)];
      }));
      if (Object.keys(quotas).length !== lines.length) throw new Error("Hay cuotas duplicadas para el mismo N");
      data.quotas = quotas;
      data.processes = readList(data.processes);
      for (const key of ["repeats", "workers_n", "lower", "upper", "increment"]) data[key] = Number(data[key]);
      catalog = await api("/api/lab/settings", data);
      status.textContent = "Configuración guardada. Preparar un nivel no inicia DATA.";
      show();
    } catch (error) {
      status.textContent = error.message;
    }
  };
  exportGraph.onclick = () => {
    if (!drawing) return;
    const url = URL.createObjectURL(new Blob([new XMLSerializer().serializeToString(drawing)], { type: "image/svg+xml" }));
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `rac-grafica-${metric.value}.svg`;
    anchor.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  return { refresh: () => { if (panel.open) load().catch((error) => { status.textContent = error.message; }); } };
}
