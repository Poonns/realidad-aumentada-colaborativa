const el = (id) => document.getElementById(id);

function bytes(size) {
  for (const [factor, unit] of [[1024 ** 3, "GiB"], [1024 ** 2, "MiB"], [1024, "KiB"]]) {
    if (size >= factor) return `${(size / factor).toLocaleString("es-ES", { maximumFractionDigits: 2 })} ${unit}`;
  }
  return `${size} B`;
}

export function installStorage(api) {
  const dialog = el("storage");
  const list = el("storage-list");
  const confirm = el("storage-confirm");
  const old = el("storage-old");
  const status = el("storage-state");
  const apply = el("storage-apply");
  let selected = null;
  let busy = false;

  function makeButton(label, action, session) {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = label;
    button.addEventListener("click", () => preview(action, session));
    if (action === "session") button.className = "danger";
    return button;
  }

  async function load() {
    const { sessions, unsafe } = await api("/api/storage");
    const total = sessions.reduce((sum, row) => sum + row.total_bytes, 0);
    const heavy = sessions.reduce((sum, row) => sum + row.recording_bytes, 0);
    el("storage-space").textContent = `${bytes(total)} en sesiones gestionadas · ${bytes(heavy)} de grabaciones`;
    const recordings = sessions.filter((row) => row.recording_bytes && !row.staged);
    old.disabled = !recordings.some((row) => row.removed) && recordings.length <= 1;
    list.replaceChildren();
    for (const row of sessions) {
      const item = document.createElement("div");
      item.className = "storage-row";
      const title = document.createElement("strong");
      title.textContent = row.session.slice(0, 12) + (row.n ? ` · ${row.n.toLocaleString("es-ES")} clientes` : "");
      title.title = row.session;
      const info = document.createElement("span");
      const labels = row.staged ? "Borrado de sesión pendiente"
        : row.removed && row.recording_bytes ? `Grabación pendiente de borrar · ${bytes(row.recording_bytes)}`
        : row.recording_bytes ? `Grabación ${bytes(row.recording_bytes)}` : "Solo resultados";
      info.textContent = `${labels} · total ${bytes(row.total_bytes)}`;
      const actions = document.createElement("div");
      actions.className = "storage-actions";
      if (row.recording_bytes && !row.staged) {
        actions.append(makeButton(row.removed ? "Completar borrado de grabación" : "Borrar grabación", "recording", row.session));
      }
      actions.append(makeButton(row.staged ? "Completar borrado de sesión" : "Borrar sesión", "session", row.session));
      item.append(title, info, actions);
      list.append(item);
    }
    if (!sessions.length) list.textContent = "Todavía no hay sesiones cerradas.";
    if (unsafe) status.textContent = `${unsafe} carpetas fuera del inventario seguro.`;
  }

  function cancel() {
    selected = null;
    confirm.hidden = true;
  }

  async function preview(action, session = null) {
    if (busy) return;
    cancel();
    busy = true;
    status.textContent = "Calculando espacio…";
    try {
      const payload = { action, session };
      const plan = await api("/api/storage/preview", payload);
      if (!dialog.open) return;
      selected = { ...payload, receipt: plan.receipt };
      const full = action === "session";
      el("storage-confirm-title").textContent = full ? "Borrar sesión completa" : "Borrar grabaciones";
      const scope = action === "old-recordings" ? `${plan.sessions.length} sesiones · se conserva la grabación más reciente disponible.`
        : `Sesión ${plan.sessions[0].slice(0, 12)}.`;
      el("storage-confirm-copy").textContent = `${scope} ${bytes(plan.bytes)} en ${plan.files} archivos. ${full
        ? "Se eliminarán los informes, certificados, CSV de la sesión y su fila del CSV global."
        : "Se conservan estadísticas, informes, gráficas y CSV."}`;
      status.textContent = "";
      confirm.hidden = false;
      el("storage-cancel").focus();
      confirm.scrollIntoView({ block: "nearest" });
    } catch (error) {
      status.textContent = error.message;
    } finally {
      busy = false;
    }
  }

  el("open-storage").addEventListener("click", () => {
    dialog.showModal();
    status.textContent = "Leyendo almacenamiento…";
    load().then(() => {
      if (status.textContent === "Leyendo almacenamiento…") status.textContent = "";
    }).catch((error) => { status.textContent = error.message; });
  });
  old.addEventListener("click", () => preview("old-recordings"));
  el("storage-cancel").addEventListener("click", cancel);
  dialog.addEventListener("close", cancel);
  apply.addEventListener("click", async () => {
    if (!selected || busy) return;
    busy = apply.disabled = true;
    try {
      const result = await api("/api/storage/delete", selected);
      status.textContent = `Borrado completado · ${bytes(result.bytes)} en ${result.sessions.length} sesiones.`;
    } catch (error) {
      status.textContent = error.message;
    } finally {
      cancel();
      await load().catch((error) => { status.textContent = error.message; });
      busy = apply.disabled = false;
    }
  });
}
