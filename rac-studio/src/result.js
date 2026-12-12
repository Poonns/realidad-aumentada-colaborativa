const format = new Intl.NumberFormat("es-ES", { useGrouping: "always", maximumFractionDigits: 4 });
export const number = (value) => Number.isFinite(value) ? format.format(value) : "—";

export function liveProgress(state) {
  const rows = state.processes ?? [];
  const sumObserved = (key) => {
    const values = rows.map((row) => row[key]).filter(Number.isFinite);
    return values.length ? values.reduce((a, b) => a + b, 0) : null;
  };
  const complete = sumObserved("complete"), expired = sumObserved("expired");
  const planned = state.request.n * state.request.i;
  const settled = (complete ?? 0) + (expired ?? 0);
  return {
    registered: sumObserved("registered"), started: sumObserved("started"),
    complete, expired, planned, ratio: Math.min(settled / planned, 1),
    integrity: settled ? (100 * (complete ?? 0)) / settled : null,
    partial: rows.length < state.request.generators,
  };
}

const duration = (seconds) => {
  if (!Number.isFinite(seconds)) return "—";
  const whole = Math.floor(seconds);
  const minutes = Math.floor(whole / 60);
  return minutes ? `${number(minutes)} min ${number(whole % 60)} s` : `${number(whole)} s`;
};

// REGISTRO no tiene plazo global: estas filas solo informan. Nunca deciden una cancelación.
export function registrationRows(registration) {
  if (!registration) return { rows: [], notice: null, stalled: false, complete: false };
  const r = registration;
  const rate = Number.isFinite(r.rate_per_s)
    ? `${number(Math.round(r.rate_per_s * 10) / 10)} clientes/s${r.rate_scope === "media" ? " (media)" : ""}`
    : "—";
  return {
    rows: [
      ["Clientes esperados", number(r.expected)],
      ["Clientes registrados", number(r.confirmed)],
      ["Clientes pendientes", Number.isFinite(r.unassigned) && Number.isFinite(r.pending) && r.pending > 0
        ? `${number(r.pending)} (${number(r.unassigned)} sin asignar)` : number(r.pending)],
      ["Completado", Number.isFinite(r.percent) ? `${number(Math.floor(r.percent * 10) / 10)} %` : "—"],
      ["Velocidad de registro", rate],
      ["Tiempo de REGISTRO", duration(r.elapsed_s)],
      ["Plazo global", r.global_timeout_disabled === false && Number.isFinite(r.global_timeout_seconds)
        ? `${number(r.global_timeout_seconds)} s (prueba)` : "Desactivado"],
    ],
    notice: r.notice ?? null,
    stalled: Boolean(r.stalled),
    complete: Boolean(r.complete),
  };
}

export function resultGraphs(run) {
  const value = (label, key, divisor = 1) => [label, Number.isFinite(run[key]) ? run[key] / divisor : null];
  const expected = (label, seen, total) => [
    value(label, seen),
    ["Pendientes", Number.isFinite(run[seen]) && Number.isFinite(run[total])
      ? Math.max(0, run[total] - run[seen]) : null],
  ];
  return [
    ["Posiciones completas", "pos/s", [value("Throughput", "positions_per_s")]],
    ["RTT" + (run.rtt_bucket_ms === 0.1 ? " · percentiles a 0,1 ms" : ""), "ms", [value("Media", "rtt_mean_ms"), value("p95", "rtt_p95_ms"), value("p99", "rtt_p99_ms")]],
    ["Integridad", "%", [value("Iteraciones completadas", "integrity")]],
    ["Iteraciones", "", [value("Completadas", "complete"), value("Expiradas", "expired")]],
    ["ACK únicos", "", expected("Recibidos", "acks_unique", "acks_expected")],
    ["Retransmisiones", "", [value("Total", "retries")]],
    ["CPU media del proceso", "%", [value("Servidor", "server_cpu_percent"), value("Suma de generadores", "generator_cpu_percent_sum")]],
    ["Memoria pico", "MiB", [value("Servidor", "server_rss_kib", 1024), value("Suma de picos de generadores", "generator_rss_kib_sum", 1024)]],
    ["Descartes UDP", "", [value("Servidor", "server_udp_drops"), value("Generadores", "generator_udp_drops")]],
  ].map(([title, unit, values]) => ({ title, unit, values: values.filter(([, n]) => Number.isFinite(n)) }))
    .filter((card) => card.values.length);
}

export function renderGraphs(target, run) {
  target.replaceChildren();
  const groups = resultGraphs(run);
  if (!groups.length) {
    target.textContent = "Esta ejecución no tiene mediciones disponibles.";
    return;
  }
  for (const { title, unit, values } of groups) {
    const card = document.createElement("section");
    const heading = document.createElement("h3");
    heading.textContent = title;
    card.append(heading);
    const max = Math.max(1e-6, ...values.map(([, value]) => value));
    for (const [label, value] of values) {
      const row = document.createElement("div");
      row.className = "graph-bar";
      const caption = document.createElement("span");
      caption.textContent = label;
      const reading = document.createElement("strong");
      reading.textContent = number(value) + (unit ? " " + unit : "");
      const bar = document.createElement("div");
      bar.className = "graph-track";
      bar.setAttribute("aria-hidden", "true");
      const fill = document.createElement("div");
      fill.style.width = (100 * value / max) + "%";
      bar.append(fill);
      row.append(caption, reading, bar);
      card.append(row);
    }
    target.append(card);
  }
}
