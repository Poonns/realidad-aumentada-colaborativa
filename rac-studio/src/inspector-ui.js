import { isRunReport, parseRun, projectReport } from "./reports.js";

const byId = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("es-ES", { useGrouping: "always" });
const percentage = new Intl.NumberFormat("es-ES", { maximumFractionDigits: 5 });
const display = (value) => value === null ? "—" : number.format(value);
const PAGE_SIZE = 50;

function showFacts(target, facts) {
  target.replaceChildren();
  for (const [label, value, color] of facts) {
    const row = document.createElement("div");
    const term = document.createElement("dt");
    const description = document.createElement("dd");
    term.textContent = label;
    description.textContent = value;
    if (color) description.className = color;
    row.append(term, description);
    target.append(row);
  }
}

export function installInspector({ enterRun, leaveRun, showExpiration, showOverview, hasReplay, replayOperation }) {
  const toggle = byId("open-inspector");
  const panel = byId("run-inspector");
  const message = byId("run-message");
  const content = byId("run-content");
  const list = byId("run-expirations");
  const detail = byId("run-case");
  let run = null;
  let opened = false;
  let selected = null;
  let page = 0;
  let loadId = 0;

  function setOpen(open) {
    opened = open;
    panel.hidden = !open;
    byId("demo-controls").hidden = open;
    toggle.setAttribute("aria-expanded", String(open));
    byId("scene-controls").setAttribute("aria-labelledby", open ? "inspector-title" : "controls-title");
  }

  function drawPage() {
    const offset = page * PAGE_SIZE;
    const pages = Math.ceil(run.rows.length / PAGE_SIZE);
    list.replaceChildren();
    const fragment = document.createDocumentFragment();
    for (const [index, row] of run.rows.slice(offset, offset + PAGE_SIZE).entries()) {
      const cell = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      button.dataset.index = offset + index;
      button.setAttribute("aria-pressed", String(row.key === selected));
      button.textContent = `Cliente ${display(row.client)} · I${row.iteration}`;
      const pending = document.createElement("span");
      pending.textContent = `${display(row.missing)} ACK`;
      button.append(pending);
      cell.append(button);
      fragment.append(cell);
    }
    list.append(fragment);
    byId("run-pages").hidden = pages <= 1;
    byId("run-page").textContent = `${page + 1}/${pages}`;
    byId("run-prev").disabled = page === 0;
    byId("run-next").disabled = page + 1 >= pages;
  }

  function drawRun(importIssues) {
    const { summary } = run;
    const global = summary.scope === "global";
    const loaded = run.expectedGenerators === null ? display(run.generatorCount)
      : `${display(run.generatorCount)}/${display(run.expectedGenerators)}`;
    const available = summary.expired === null ? `${display(run.rows.length)} con detalle`
      : `${display(run.rows.length)} de ${display(summary.expired)} con detalle`;
    showFacts(byId("run-summary"), [
      ["Sesión", run.session],
      ["N / V / I", [run.n, run.v, run.i].map(display).join(" / ")],
      ["Completadas", summary.expected === null ? display(summary.completed)
        : `${display(summary.completed)} / ${display(summary.expected)}`],
      ["Expiradas", display(summary.expired)],
      [global ? "Integridad por iteraciones" : "Integridad del subtotal", run.completion === null ? "—" : `${percentage.format(run.completion)} %`],
      ["Certificado estricto", summary.strict === null ? "—" : summary.strict ? "Cumplido" : "Incumplido"],
      ...(summary.campaign === null ? [] : [["Criterio de campaña", summary.campaign ? "Cumplido" : "Incumplido"]]),
    ]);
    const coverage = summary.source
      ? `${global ? "Totales globales" : "Subtotal disponible"} · ${summary.source}${summary.final ? "" : " (sin cierre final)"}.`
      : "Recuentos de iteraciones sin importar.";
    byId("run-coverage").textContent = `${coverage} Detalle de generadores: ${loaded}.`;

    const issues = [...importIssues, ...run.issues];
    if (!global) issues.push("Los informes cargados no acreditan la integridad global.");
    if (run.missingGenerators.length) issues.push(`Faltan informes de ${run.missingGenerators.join(", ")}.`);
    if (summary.expired !== null && run.rows.length < summary.expired) {
      issues.push(`${display(summary.expired - run.rows.length)} expiraciones no tienen detalle importado.`);
    }
    const issueList = byId("run-issue-list");
    issueList.replaceChildren();
    for (const issue of issues) {
      const item = document.createElement("li");
      item.textContent = issue;
      issueList.append(item);
    }
    byId("run-issues").hidden = issues.length === 0;
    byId("run-expiry-title").textContent = `Iteraciones expiradas · ${available}`;
    const empty = byId("run-expiry-empty");
    empty.hidden = run.rows.length > 0;
    empty.textContent = summary.expired === 0 ? "El informe indica cero expiraciones."
      : "Los archivos importados carecen de filas de expiración que se puedan inspeccionar.";
    page = 0;
    selected = null;
    detail.hidden = true;
    content.hidden = false;
    drawPage();
  }

  async function openFiles(files) {
    if (!files.length) return;
    const id = ++loadId;
    const candidates = Array.from(files).filter((file) => isRunReport(file.name));
    message.hidden = false;
    message.textContent = "Leyendo informes RAC…";

    const imports = [];
    const issues = [];
    for (const file of candidates) {
      try {
        imports.push(projectReport(file.name, JSON.parse(await file.text())));
      } catch (error) {
        issues.push(`${file.name}: ${error instanceof SyntaxError ? "JSON inválido." : error.message}`);
      }
      if (id !== loadId) return;
    }

    try {
      if (!candidates.length) throw new Error("Selecciona manifest.json, server.json, snapshot.json o generator.json.");
      if (!imports.length) throw new Error(issues.join(" "));
      const parsed = parseRun(imports);
      enterRun(parsed);
      run = parsed;
      drawRun(issues);
      message.hidden = true;
    } catch (error) {
      message.textContent = error.message;
    }
  }

  toggle.addEventListener("click", () => {
    if (!opened) setOpen(true);
  });
  byId("show-demo").addEventListener("click", () => {
    loadId++;
    run = null;
    content.hidden = true;
    message.hidden = false;
    message.textContent = "Elige la carpeta de una sesión RAC o sus informes JSON.";
    setOpen(false);
    leaveRun();
    toggle.focus();
  });
  for (const [button, input] of [["choose-folder", "run-folder"], ["choose-files", "run-files"]]) {
    const picker = byId(input);
    byId(button).addEventListener("click", () => picker.click());
    picker.addEventListener("change", () => {
      openFiles(Array.from(picker.files));
      picker.value = "";
    });
  }

  list.addEventListener("click", (event) => {
    const button = event.target.closest("button");
    if (!button) return;
    const row = run.rows[Number(button.dataset.index)];
    selected = row.key;
    list.querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed", "false");
    button.setAttribute("aria-pressed", "true");
    showExpiration(row);
    showFacts(byId("run-case-summary"), [
      ["Emisor", display(row.client), "emitter"],
      ["Grupo / iteración", `${display(row.group)} / ${display(row.iteration)}`],
      ["ACK pendientes al expirar", display(row.missing), "pending"],
      ["ACK recibidos al expirar", display(row.received)],
      ["Generador", row.generator],
    ]);
    byId("run-pending-ids").textContent = row.pendingIds === null ? "No se pueden identificar los vecinos pendientes con este informe."
      : `IDs con ACK pendiente: ${row.pendingIds.map(display).join(", ")}.`;
    byId("run-replay-operation").hidden = !hasReplay(run.session);
    detail.hidden = false;
  });

  byId("run-replay-operation").addEventListener("click", async () => {
    const row = run?.rows.find((entry) => entry.key === selected);
    if (!row) return;
    try {
      await replayOperation(run.session, row);
    } catch (error) {
      message.hidden = false;
      message.textContent = error.message;
    }
  });

  function overview() {
    selected = null;
    list.querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed", "false");
    detail.hidden = true;
    showOverview();
  }
  byId("run-overview").addEventListener("click", overview);
  byId("run-prev").addEventListener("click", () => { page--; drawPage(); });
  byId("run-next").addEventListener("click", () => { page++; drawPage(); });

  return {
    overview,
    showFiles(files) {
      setOpen(true);
      return openFiles(files);
    },
    reset() {
      loadId++;
      run = null;
      content.hidden = true;
      message.hidden = false;
      message.textContent = "Elige la carpeta de una sesión RAC o sus informes JSON.";
      setOpen(false);
    },
  };
}
