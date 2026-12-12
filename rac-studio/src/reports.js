import { CLIENT_COUNTS } from "./galaxy.js";
import { resolveOrigins } from "./origins.js";

const REPORT_NAMES = new Set(["manifest.json", "server.json", "generator.json", "snapshot.json"]);
const isObject = (value) => value !== null && typeof value === "object" && !Array.isArray(value);
const count = (value) => Number.isSafeInteger(value) && value >= 0 ? value : null;
const positive = (value) => Number.isSafeInteger(value) && value > 0 ? value : null;
const flag = (value) => typeof value === "boolean" ? value : null;
const identifier = (value) => typeof value === "string" && /^[\w-]{1,64}$/.test(value) ? value : null;
const product = (a, b) => a !== null && b !== null ? count(a * b) : null;

export const isRunReport = (name) => REPORT_NAMES.has(name);

function metadata(data) {
  const n = positive(data.n);
  const globalN = positive(data.n_global);
  if (n !== null && globalN !== null && n !== globalN) throw new Error("N y n_global son distintos.");
  return { session: identifier(data.session), n: globalN ?? n, v: positive(data.v), i: positive(data.i) };
}

function totals(complete, expired, { strict, administrative, campaign, final } = {}) {
  return {
    completed: count(complete),
    expired: count(expired) ?? (strict === true ? 0 : null),
    strict: flag(strict),
    administrative: flag(administrative),
    campaign: flag(campaign),
    final: final === true,
  };
}

function monitorTotals(data) {
  return isObject(data) ? totals(data.complete, data.expired, data) : null;
}

function routeClaims(rows) {
  const sources = new Map();
  for (const row of Array.isArray(rows) ? rows : []) {
    const id = identifier(row?.generator);
    const client = positive(row?.id);
    if (!id || client === null || client > 0xffffffff) continue;
    if (!sources.has(id)) sources.set(id, []);
    sources.get(id).push(client);
  }
  return Array.from(sources, ([id, clients]) => ({ id, clients: Uint32Array.from(clients) }));
}

// Keep logical IDs only. Network addresses and raw monitor histories are discarded.
export function projectReport(name, raw) {
  if (!isRunReport(name) || !isObject(raw)) throw new Error("Formato de informe desconocido.");
  const config = metadata(raw);
  if (!config.session) throw new Error("Falta un identificador de sesión válido.");

  if (name === "manifest.json") {
    return {
      name, config, specs: Array.isArray(raw.generators)
        ? raw.generators.map((item) => ({ id: identifier(item?.id), clients: positive(item?.clients) }))
        : [],
    };
  }
  if (name === "generator.json") {
    const id = identifier(raw.generator);
    if (!id) throw new Error("Falta el identificador del generador.");
    const rows = Array.isArray(raw.expired_positions) ? raw.expired_positions.map((row) => ({
      client: row?.client, iteration: row?.iteration, missing_ack_mask: row?.missing_ack_mask,
      missing_acks: row?.missing_acks, received_acks: row?.received_acks,
    })) : null;
    return {
      name, config, id, rows,
      clients: Uint32Array.from((Array.isArray(raw.endpoints) ? raw.endpoints : [])
        .map((row) => row?.id).filter((id) => positive(id) !== null && id <= 0xffffffff)),
      localN: positive(raw.n_local), digest: identifier(raw.manifest_sha256),
      ...totals(raw.completed_iterations, raw.expired_iterations, {
        strict: raw.server_certificate_validated === true ? true : null, final: raw.success,
      }),
    };
  }
  if (name === "server.json") {
    return {
      name, config, digest: identifier(raw.distributed?.manifest_sha256 ?? raw.manifest_sha256),
      routes: routeClaims(raw.distributed?.endpoints ?? raw.endpoints),
      ...totals(raw.completed_iterations, raw.expired_iterations, {
        strict: raw.simulation_complete, administrative: raw.administrative_complete, final: true,
      }),
    };
  }

  let upstream = isObject(raw.upstream) && raw.upstream.session ? raw.upstream : null;
  if (upstream) {
    const info = metadata(upstream);
    if (info.session !== config.session || (raw.digest && upstream.digest && raw.digest !== upstream.digest)
      || ["n", "v", "i"].some((key) => info[key] !== null && config[key] !== null && info[key] !== config[key])) {
      throw new Error("La telemetría del snapshot pertenece a otra configuración.");
    }
    for (const key of ["n", "v", "i"]) config[key] ??= info[key];
  } else if (isObject(raw.global_data) || isObject(raw.server)) {
    upstream = raw; // Snapshot del coordinador.
  }

  const monitor = monitorTotals(upstream?.global_data);
  const server = monitorTotals(upstream?.server);
  const global = server?.final || !monitor ? server : monitor;
  if (global && monitor?.final) {
    global.completed ??= monitor.completed;
    global.expired ??= monitor.expired;
    global.campaign ??= monitor.campaign;
  }
  return {
    name, config, global, local: monitorTotals(raw.local), localN: positive(raw.local?.assigned),
    expectedProcesses: positive(upstream?.expected_processes),
    digest: identifier(raw.digest ?? upstream?.digest),
  };
}

export function decodeExpiry(row, { n, v, i }) {
  const client = positive(row.client);
  const iteration = positive(row.iteration);
  if (client === null || iteration === null || (n !== null && client > n) || (i !== null && iteration > i)) {
    throw new RangeError("ID de cliente o iteración fuera del informe.");
  }
  const group = v === null ? null : Math.floor((client - 1) / v) + 1;
  const first = group === null ? null : (group - 1) * v + 1;
  const missing = count(row.missing_acks);
  const received = count(row.received_acks);
  const summary = { client, iteration, group, missing, received, pendingIds: null };

  if (v === null || typeof row.missing_ack_mask !== "string" || !/^0x[0-9a-f]+$/i.test(row.missing_ack_mask)
    || row.missing_ack_mask.length > 2 + Math.ceil(v / 4)) return summary;

  let bits = BigInt(row.missing_ack_mask.toLowerCase());
  if (!bits || bits >> BigInt(v) || ((bits >> BigInt(client - first)) & 1n)) return summary;
  const pendingIds = [];
  for (let neighbor = first; bits; neighbor++, bits >>= 1n) {
    if (bits & 1n) pendingIds.push(neighbor);
  }

  const confirmed = v - 1 - pendingIds.length;
  if ((missing !== null && pendingIds.length !== missing) || (received !== null && confirmed !== received)) return summary;
  return { ...summary, pendingIds, missing: pendingIds.length, received: confirmed };
}

function agree(values, field) {
  const distinct = new Set(values.filter((value) => value !== null && value !== undefined));
  if (distinct.size > 1) throw new Error(`Los informes contienen valores distintos para ${field}.`);
  return distinct.values().next().value ?? null;
}

function sumKnown(rows, key) {
  return rows.length && rows.every((row) => row[key] !== null)
    ? count(rows.reduce((total, row) => total + row[key], 0)) : null;
}

export function parseRun(reports) {
  if (!reports.length) throw new Error("No se encontraron informes válidos de RAC.");
  const config = {};
  for (const key of ["session", "n", "v", "i"]) config[key] = agree(reports.map((row) => row.config[key]), key);
  const { n, v, i } = config;
  if (n !== null && v !== null && n % v) throw new Error("N no es múltiplo de V en los informes.");
  agree(reports.map((row) => row.digest), "la huella del manifiesto");

  const issues = [];
  const manifest = reports.find((row) => row.name === "manifest.json");
  const specs = new Map(manifest?.specs.filter(({ id, clients }) => id && clients !== null)
    .map(({ id, clients }) => [id, clients]));
  const generatorReports = reports.filter((row) => row.name === "generator.json");
  const uniqueGenerators = new Map();
  for (const row of generatorReports) {
    if (specs.size && (!specs.has(row.id) || (row.localN !== null && specs.get(row.id) !== row.localN))) {
      issues.push(`${row.id} no coincide con la asignación del manifiesto.`);
    } else if (!uniqueGenerators.has(row.id)) {
      uniqueGenerators.set(row.id, { ...row, localN: row.localN ?? specs.get(row.id) ?? null });
    }
  }
  if (uniqueGenerators.size < generatorReports.length && generatorReports.some(
    (row, index) => generatorReports.findIndex((item) => item.id === row.id) !== index,
  )) issues.push("Se contó un solo informe por generador.");

  const generators = [...uniqueGenerators.values()];
  const missingGenerators = [...specs.keys()].filter((id) => !uniqueGenerators.has(id));
  const localN = sumKnown(generators, "localN");
  const expected = product(n, i);
  const coversAll = n !== null && localN === n && missingGenerators.length === 0;
  const localTotals = {
    ...totals(sumKnown(generators, "completed"), sumKnown(generators, "expired"),
      { final: generators.length > 0 && generators.every((row) => row.final) }),
    scope: coversAll ? "global" : "parcial",
    source: generators.length > 0 ? "generator.json" : null,
    expected: product(localN, i),
  };

  const server = reports.filter((row) => row.name === "server.json");
  const snapshots = reports.filter((row) => row.name === "snapshot.json");
  const globalOptions = [
    ...server.map((row) => ({ ...row, source: "server.json" })),
    ...snapshots.flatMap((row) => row.global ? [{ ...row.global, source: "snapshot.json" }] : []),
    ...(coversAll ? [localTotals] : []),
  ].filter((row) => row.completed !== null || row.expired !== null || row.strict !== null);
  globalOptions.sort((a, b) => Number(b.administrative === true || b.strict === true) - Number(a.administrative === true || a.strict === true)
    || Number(b.final) - Number(a.final));

  let summary = localTotals;
  if (globalOptions.length) {
    const selected = globalOptions[0];
    summary = { ...selected, scope: "global", expected };
    if (globalOptions.some((row) => row.final && selected.final
      && ["completed", "expired"].some((key) => row[key] !== null && selected[key] !== null && row[key] !== selected[key]))) {
      issues.push("Los recuentos globales finales difieren entre informes.");
    }
  } else if (!generators.length) {
    const row = snapshots.find((item) => item.local);
    if (row) summary = { ...row.local, scope: "parcial", source: "snapshot.json", expected: product(row.localN, i) };
  }

  const covered = summary.expected;
  const tooMany = covered !== null && (summary.completed ?? 0) + (summary.expired ?? 0) > covered;
  if (tooMany) issues.push("Los recuentos superan el total de iteraciones previsto.");
  const completion = !tooMany && covered > 0 && summary.completed !== null
    ? summary.completed * 100 / covered : null;

  let invalidRows = 0;
  let unresolvedMasks = 0;
  const expirations = new Map();
  const conflicting = new Set();
  for (const report of generators) {
    for (const row of report.rows ?? []) {
      let result;
      try {
        result = decodeExpiry(row, config);
      } catch {
        invalidRows++;
        continue;
      }
      const key = `${result.client}:${result.iteration}`;
      if (expirations.has(key)) {
        const previous = expirations.get(key);
        if (previous.generator !== report.id || previous.mask !== row.missing_ack_mask) conflicting.add(key);
        continue;
      }
      if (result.pendingIds === null) unresolvedMasks++;
      expirations.set(key, { ...result, key, generator: report.id, mask: row.missing_ack_mask });
    }
  }
  for (const key of conflicting) expirations.delete(key);
  if (invalidRows) issues.push(`${invalidRows} filas con ID o iteración fuera de los límites.`);
  if (conflicting.size) issues.push(`${conflicting.size} iteraciones tienen detalles contradictorios.`);
  if (unresolvedMasks) issues.push(`${unresolvedMasks} filas carecen de una máscara de ACK utilizable.`);

  const rows = [...expirations.values()].sort((a, b) => a.client - b.client || a.iteration - b.iteration);
  if (summary.scope === "global" && summary.expired !== null && rows.length > summary.expired) {
    issues.push("El detalle de expiraciones supera el recuento global elegido.");
  }
  const observed = new Map();
  for (const { client, generator } of rows) {
    if (!observed.has(generator)) observed.set(generator, []);
    observed.get(generator).push(client);
  }
  const origins = n !== null && n <= CLIENT_COUNTS.at(-1) ? resolveOrigins(n, {
    routes: server.flatMap((report) => report.routes).filter(({ id }) => !specs.size || specs.has(id)),
    generators: [...generators.map(({ id, clients }) => ({ id, clients })),
      ...Array.from(observed, ([id, clients]) => ({ id, clients }))],
  }) : null;
  return { ...config, summary, completion, rows, issues, origins, generatorCount: generators.length,
    expectedGenerators: specs.size || snapshots.find((row) => row.expectedProcesses !== null)?.expectedProcesses || null,
    missingGenerators };
}
