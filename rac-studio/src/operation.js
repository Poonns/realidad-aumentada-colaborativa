import { decodeExpiry } from "./reports.js";

const lifecycle = [
  ["generated_ns", "POSICION original generada"], ["sent_ns", "POSICION admitida por el transporte"],
  ["timeout_ns", "Timeout ARQ"], ["retry_ns", "Retransmisión admitida por el transporte"],
  ["end_ns", "Resultado registrado"],
];

export function traceStage(event, client) {
  const server = event.process === "server" || event.process?.startsWith("server/");
  if (event.kind === "POSICION") {
    if (event.phase === "receive") return server ? "serverPosition" : "neighborPosition";
    if (server && event.phase === "offer") return "forwardPosition";
  }
  if (event.kind === "ACK") {
    if (event.phase === "generate") return "generateAck";
    if (server && event.phase === "receive") return "serverAck";
    if (server && event.phase === "offer") return "forwardAck";
    if (event.target === client && !server) {
      if (event.phase === "decode") return "originAck";
      if (["accept", "duplicate", "late"].includes(event.phase)) return event.phase;
    }
  }
  return null;
}

export const routeStages = [
  ["serverPosition", "POSICION recibida en servidor"], ["forwardPosition", "POSICION ofrecida al vecino"],
  ["neighborPosition", "POSICION recibida en vecino"], ["generateAck", "ACK generado por vecino"],
  ["serverAck", "ACK recibido en servidor"], ["forwardAck", "ACK ofrecido al emisor"],
  ["originAck", "ACK recibido en emisor"], ["accept", "ACK aceptado"],
];

export function operationEvidence(row, run, trace = null) {
  if (trace?.session && run.session && trace.session !== run.session) trace = null;
  const deadline = row.sent_ns == null ? null : row.sent_ns + 5e9;
  const pending = row.state === "expirada" ? decodeExpiry(row, run).pendingIds : null;
  const neighbors = new Map();
  for (let id = (row.group - 1) * run.v + 1; id <= row.group * run.v; id++) {
    if (id !== row.client) neighbors.set(id, new Set());
  }
  let serverPosition = false;
  const firstAccept = new Map();
  const events = (trace?.events ?? []).filter((event) => {
    const metrics = event.kind === "METRICAS" && row.iteration === run.i && event.origin === row.client;
    const exchange = event.iteration === row.iteration && (event.kind === "POSICION" && event.origin === row.client
      || event.kind === "ACK" && event.target === row.client);
    return (metrics || exchange) && (event.group == null || event.group === row.group)
      && (!event.comparable || event.at_ns >= row.generated_ns - (event.uncertainty_ns ?? 0));
  });
  for (const event of events) {
    const stage = traceStage(event, row.client);
    if (stage === "serverPosition") serverPosition = true;
    if (stage) {
      const seen = neighbors.get(event.kind === "POSICION" ? event.target : event.origin);
      seen?.add(stage);
      if (seen && stage === "accept" && event.comparable) {
        firstAccept.set(event.origin, Math.min(firstAccept.get(event.origin) ?? Infinity, event.at_ns));
      }
      // The origin callback's outcome is direct evidence of reception.
      if (["accept", "late", "duplicate"].includes(stage)) seen?.add("originAck");
    }
  }
  const entries = lifecycle.flatMap(([field, label]) => row[field] == null ? [] :
    [{ at: row[field], comparable: true, label: field === "end_ns" ? ({
      completa: "Confirmación registrada", expirada: "Expiración registrada",
    }[row.state] ?? label) : label }]);
  const phases = { generate: "generado", decode: "decodificado", receive: "recibido", offer: "ofrecido al envío",
    send: "admitido por el transporte", accept: "aceptado", late: "tardío", duplicate: "duplicado" };
  for (const event of events) {
    const stage = traceStage(event, row.client);
    const returning = ["forwardAck", "originAck", "accept", "late", "duplicate"].includes(stage);
    const fromServer = returning || (event.kind === "POSICION" && event.target != null && event.phase !== "generate");
    const route = fromServer ? `servidor → ${event.target} (origen lógico ${event.origin})`
      : `${event.origin} → servidor`;
    entries.push({ at: event.at_ns, comparable: event.comparable, event,
      label: `${event.kind} ${phases[event.phase] ?? event.phase} · ${event.process} · ${route}` });
  }
  entries.sort((a, b) => Number(b.comparable) - Number(a.comparable)
    || (a.comparable ? a.at - b.at : a.event.process.localeCompare(b.event.process) || a.at - b.at));
  const times = [...new Set(entries.filter((entry) => entry.comparable).map((entry) => entry.at))];
  const end = Math.max(times.at(-1) ?? row.generated_ns, row.state === "expirada" ? deadline ?? 0 : 0);
  const omitted = (trace?.sources ?? []).reduce((sum, source) => sum + (source.cap ?? 0) + (source.outside_window ?? 0), 0);
  const completePath = serverPosition && [...neighbors.values()]
    .every((stages) => routeStages.slice(1).every(([stage]) => stages.has(stage)));
  const partial = !completePath || row.sent_ns == null || row.end_ns == null || !trace?.timed
    || events.some((event) => !event.comparable) || (trace?.truncated ?? 0) > 0;
  const principalStages = ["forwardPosition", "serverAck", "forwardAck"];
  const primarySeen = Number(row.sent_ns != null) + Number(row.end_ns != null)
    + [...neighbors.values()].reduce((sum, stages) => sum + principalStages.filter((stage) => stages.has(stage)).length, 0);
  const primaryExpected = 2 + 3 * neighbors.size;
  const accredited = row.state === "completa" ? neighbors.size
    : pending ? neighbors.size - pending.length : null;
  const observedAccepted = [...neighbors.values()].filter((stages) => stages.has("accept")).length;
  return { trace: { timed: trace?.timed, topology: { v: run.v, i: run.i }, causal: trace?.causal,
      events: events.filter((event) => event.comparable) },
    entries, times, pending, end, deadline, neighbors, serverPosition, partial, omitted, accredited, observedAccepted,
    primarySeen, primaryExpected,
    accreditedWithoutTrace: accredited === null ? null : Math.max(0, accredited - observedAccepted),
    acceptTimes: [...firstAccept.values()].sort((a, b) => a - b) };
}

// State at the replay cursor. Terminal counts are only available at end_ns.
export function iterationSnapshot(row, instant, run, evidence = null) {
  if (!row) return { state: "Sin registro" };
  if (row.generated_ns > instant) return { state: "No iniciada" };
  const expected = run.v - 1;
  const sent = row.sent_ns != null && row.sent_ns <= instant;
  const settled = row.end_ns != null && row.end_ns <= instant;
  const expired = settled && row.state === "expirada";
  const complete = settled && row.state === "completa";
  const pending = expired ? decodeExpiry(row, run).pendingIds : null;
  const times = evidence?.acceptTimes ?? [];
  const later = times.findIndex((at) => at > instant);
  const accepted = later < 0 ? times.length : later;
  return {
    state: expired ? "Expirada" : complete ? "Completada" : !sent ? "POSICION generada"
      : instant === row.sent_ns ? "Enviada" : "Esperando ACK",
    expected, pending,
    received: complete ? expected : pending ? expected - pending.length : accepted || null,
    partialCount: !complete && !pending && accepted > 0,
    rtt: complete ? row.rtt_ms : null,
    retries: row.retry_ns != null && row.retry_ns <= instant ? 1 : 0,
  };
}
