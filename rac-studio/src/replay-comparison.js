const MAX_CLIENTS = 5;

export function comparisonClients(value, n, groupSize) {
  const ids = value.trim().split(/[\s,]+/).map((token) => /^[0-9]+$/.test(token) ? Number(token) : NaN);
  if (ids.length < 2 || ids.length > MAX_CLIENTS || new Set(ids).size !== ids.length
      || ids.some((id) => !Number.isInteger(id) || id < 1 || id > n)) {
    throw new RangeError("Introduce entre dos y cinco IDs distintos de la ejecución.");
  }
  const groupOf = (id) => Math.floor((id - 1) / groupSize) + 1;
  const group = groupOf(ids[0]);
  if (ids.some((id) => groupOf(id) !== group)) {
    throw new RangeError("Los clientes deben pertenecer al mismo grupo.");
  }
  return { ids, group };
}

const el = (id) => document.getElementById(`replay-compare-${id}`);
const format = new Intl.NumberFormat("es-ES", { useGrouping: false, maximumFractionDigits: 6 });
const milliseconds = (time) => `${format.format(time * 1000)} ms`;

export function installReplayComparison({ scrub, slow, focus, onOpen }) {
  const panel = document.getElementById("replay-compare");
  const message = el("message");
  const view = el("view");
  const idsInput = el("ids");
  const lanes = el("lanes");
  const axis = el("axis");
  const spanInput = el("span");
  const previous = el("prev");
  const next = el("next");
  let source, n, groupSize;
  let tracks = [];
  let eventTimes = [];
  let time = 0;
  let interval = null;

  function suggest(group) {
    if (!source || tracks.length) return;
    const start = (group - 1) * groupSize + 1;
    idsInput.value = Array.from({ length: Math.min(MAX_CLIENTS, groupSize) }, (_, index) => start + index).join(", ");
  }

  function reset() {
    source = null;
    tracks = [];
    eventTimes = [];
    interval = null;
    time = 0;
    panel.open = false;
    onOpen(false);
    view.hidden = true;
    message.textContent = "";
    lanes.replaceChildren();
  }

  function makeTrack(id) {
    const item = document.createElement("li");
    const caption = document.createElement("div");
    const name = document.createElement("strong");
    const state = document.createElement("span");
    const plot = document.createElement("div");
    name.textContent = String(id);
    caption.className = "compare-caption";
    plot.className = "compare-plot";
    caption.append(name, state);
    item.append(caption, plot);
    lanes.append(item);
    return { id, state, plot, events: source.clientPositions(id), current: undefined };
  }

  function drawInterval(start, end) {
    axis.textContent = `${milliseconds(start)} – ${milliseconds(end)}`;
    const width = end - start || 1;
    for (const track of tracks) {
      track.plot.replaceChildren();
      for (const event of track.events) {
        if (event.time < start || event.time > end) continue;
        const marker = document.createElement("button");
        marker.type = "button";
        marker.className = "compare-marker";
        marker.style.left = `${100 * (event.time - start) / width}%`;
        const label = `Cliente ${track.id}, I${event.iteration}, ${milliseconds(event.time)}`;
        marker.setAttribute("aria-label", label);
        marker.title = `${label} · ${event.generatedNs} ns monotónicos`;
        marker.addEventListener("click", () => scrub(event.time));
        track.plot.append(marker);
      }
    }
  }

  function update(instant) {
    time = instant;
    if (!source || !panel.open || !tracks.length) return;
    const duration = source.duration;
    const span = Number(spanInput.value);
    const start = span ? Math.min(Math.floor(time / span) * span, Math.max(0, duration - span)) : 0;
    const end = span ? Math.min(duration, start + span) : duration;
    if (interval?.start !== start || interval?.end !== end) {
      interval = { start, end };
      drawInterval(start, end);
    }
    lanes.style.setProperty("--compare-cursor", `${100 * (time - start) / (end - start || 1)}%`);
    for (const track of tracks) {
      const current = track.events.findLast((event) => event.time <= time) ?? null;
      if (track.current === current) continue;
      track.current = current;
      track.state.textContent = current
        ? `I${current.iteration} · +${milliseconds(current.time)}`
        : track.events.length ? "Aún sin POSICION" : "Sin datos en la fuente";
      track.state.title = current ? `${current.generatedNs} ns monotónicos` : "";
    }
    previous.disabled = !(eventTimes[0] < time);
    next.disabled = !(eventTimes.at(-1) > time);
  }

  el("form").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!source) return;
    try {
      const { ids, group } = comparisonClients(idsInput.value, n, groupSize);
      lanes.replaceChildren();
      tracks = ids.map(makeTrack);
      eventTimes = [...new Set(tracks.flatMap((track) => track.events.map((item) => item.time)))].sort((a, b) => a - b);
      interval = null;
      view.hidden = false;
      message.textContent = `Grupo ${group} · última POSICION generada`;
      focus(ids[0]);
    } catch (error) {
      message.textContent = error.message;
    }
  });
  panel.addEventListener("toggle", () => {
    onOpen(panel.open);
    update(time);
  });
  spanInput.addEventListener("change", () => update(time));
  el("slow").addEventListener("click", slow);
  previous.addEventListener("click", () => {
    const target = eventTimes.findLast((at) => at < time);
    if (target !== undefined) scrub(target);
  });
  next.addEventListener("click", () => {
    const target = eventTimes.find((at) => at > time);
    if (target !== undefined) scrub(target);
  });

  return {
    reset, suggest, update,
    setSource(timeline, count, size, group) {
      source = timeline;
      n = count;
      groupSize = size;
      suggest(group);
    },
  };
}
