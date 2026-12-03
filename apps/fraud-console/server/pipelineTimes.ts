// ---------------------------------------------------------------------------
// The pipeline's own timestamps for the Live stream's probe events. Each streaming online table in Lakebase records,
// per key, the event_time it aggregated and when the row was written to Lakebase (commit_time). Data freshness is
// commit_time - event_time. The table name is resolved at runtime from the Feature Engineering API (it carries a
// generated suffix and changes when a feature is re-materialized), never hardcoded. Needs a Postgres role for the
// app service principal with SELECT on the online tables; without it the tiles show the Feature Serving timing only.
// ---------------------------------------------------------------------------
import { createLakebasePool } from '@databricks/lakebase';
import type { FreshRow } from './stream.js';

type Pool = ReturnType<typeof createLakebasePool>;
export interface PipelineTimesDeps {
  api: <T>(method: string, path: string) => Promise<T>; // app service principal
  endpoint: string; // projects/<online store>/branches/production/endpoints/primary
  catalog: string; // FE syncs each catalog's online tables into a Postgres database of the same name
  schema: string;
  feature: string; // the streaming feature whose online table is read, e.g. customer_txn_count_5m
}

const RESOLVE_MS = 5 * 60_000;
let deps: PipelineTimesDeps | null = null;
let pool: Promise<Pool> | null = null;
let table: { at: number; name?: string } | null = null;
let lastError: string | null = null;

export function startPipelineTimes(d: PipelineTimesDeps) {
  deps = d;
}
export const pipelineTimesError = () => lastError;

async function getPool(d: PipelineTimesDeps): Promise<Pool> {
  pool ??= (async () => {
    const ep = await d.api<{ status?: { hosts?: { host?: string } } }>('GET', `/api/2.0/postgres/${d.endpoint}`);
    const host = ep.status?.hosts?.host;
    if (!host) throw new Error(`Lakebase endpoint ${d.endpoint} has no host`);
    return createLakebasePool({ endpoint: d.endpoint, host, database: d.catalog, max: 2, idleTimeoutMillis: 5 * 60_000 });
  })();
  pool.catch(() => { pool = null; });
  return pool;
}

/** Postgres table of the streaming (Real-Time Mode) online materialization of the feature. */
async function streamingTable(d: PipelineTimesDeps): Promise<string | undefined> {
  if (table && Date.now() - table.at < RESOLVE_MS) return table.name;
  const r = await d.api<{ materialized_features?: { table_name?: string; streaming_mode?: unknown; is_online?: boolean }[] }>(
    'GET', `/api/2.0/feature-engineering/materialized-features?feature_name=${encodeURIComponent(`${d.catalog}.${d.schema}.${d.feature}`)}`);
  const m = (r.materialized_features ?? []).find((x) => x.streaming_mode && x.is_online && x.table_name);
  table = { at: Date.now(), name: m?.table_name?.split('.').pop() };
  return table.name;
}

const ident = (s: string) => `"${s.replace(/"/g, '""')}"`;

/** One query on a fresh pool, throwing on failure: Warm up uses it to know Lakebase accepts connections again.
 *  The old pool is dropped first, since its connections died when the compute was disabled. */
export async function pingLakebase(): Promise<void> {
  const d = deps;
  if (!d) return;
  const old = pool;
  pool = null;
  void old?.then((p) => p.end()).catch(() => undefined);
  try {
    await (await getPool(d)).query('SELECT 1');
    lastError = null;
  } catch (e) {
    pool = null;
    throw e;
  }
}

/** Open the Lakebase connection and resolve the online table ahead of the first probe. */
export async function warmPipelineTimes(): Promise<void> {
  const d = deps;
  if (!d) return;
  try {
    await streamingTable(d);
    await (await getPool(d)).query('SELECT 1');
    lastError = null;
  } catch (e) {
    lastError = String(e).slice(0, 300);
    table = null;
  }
}

/** Data freshness rows by probe key: event_time and commit_time of each key's row in the streaming online table.
 *  Every probe has its own fresh key, so the row holds that event's first commit. */
export async function freshnessRows(keys: string[]): Promise<Map<string, FreshRow> | null> {
  const d = deps;
  if (!d || !keys.length) return null;
  try {
    const name = await streamingTable(d);
    if (!name) throw new Error(`no online streaming table for ${d.feature} yet`);
    const { rows } = await (await getPool(d)).query(
      // EXTRACT(EPOCH ...) reads the stored UTC timestamps as epoch seconds, independent of the session time zone.
      `SELECT customer_id, EXTRACT(EPOCH FROM event_time) * 1000 AS event_ms, EXTRACT(EPOCH FROM commit_time) * 1000 AS commit_ms
       FROM ${ident(d.schema)}.${ident(name)} WHERE customer_id = ANY($1::text[]) AND event_time IS NOT NULL`, [keys]);
    const out = new Map<string, FreshRow>();
    for (const r of rows as { customer_id: string; event_ms: string; commit_ms: string }[]) {
      out.set(r.customer_id, { event_ms: Number(r.event_ms), commit_ms: Number(r.commit_ms) });
    }
    lastError = null;
    return out;
  } catch (e) {
    lastError = String(e).slice(0, 300);
    table = null;
    return null;
  }
}
