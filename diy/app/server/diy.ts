// ---------------------------------------------------------------------------
// DIY decisions: the Spark Real-Time Mode job reads the payments topic, scores every payment in-stream and upserts
// the decision into Lakebase (managed streaming sink). This module reads that table from the app: an incremental
// poll on (commit_ts, txn_id), a bounded in-memory window for the map, feed and counters, and per-customer state.
// It runs only while someone is using the app, so the DIY Lakebase project can scale to zero the rest of the time.
// Missing table = the job has not written yet: status "waiting", never a crash.
// ---------------------------------------------------------------------------
import { createLakebasePool } from '@databricks/lakebase';
import type { Decision } from './stream.js';
import { producedAt } from './ledger.js';
import { aggregateView, flaggedDecision, pct, type ViewRow } from './view.js';

export const DIY_WINDOW_MS = 120_000;
const LOOKBACK_MS = 2_000; // re-read this far before the cursor: rows commit out of order across Spark tasks
const PAGE = 5_000;
const MAX_PAGES = 20;
const POLL_MS = 1_000;
const MAX_BACKOFF_MS = 30_000;
const MAX_ROWS = 50_000;
const DECISIONS = new Set<string>(['APPROVE', 'STEP_UP', 'DECLINE']);

export type DiyStatusKind = 'off' | 'waiting' | 'ok' | 'error';

/** One DIY decision as the app serves it. The ViewRow fields make it drawable by the shared map and feed. */
export interface DiyDecision extends ViewRow {
  customer_id: string;
  payment_type: string;
  merchant_category: string;
  event_time: string;
  scenario: null; // the generator's scenario is not in the Kafka payload, so the DIY job cannot know it
  score_ms: number | null; // processing_latency_ms: Spark's in-stream processing time for this payment
  rule_score: number | null;
  reasons: string[];
  model_version: string | null;
  txn_count_5m: number | null;
  amount_sum_10m: number | null;
  amount_z: number | null;
  is_new_dest: boolean | null;
  visible_ms: number | null; // produce -> visible in Lakebase, on this app's clock (null when not produced here)
  seen_at: number; // when this app read the row
  // The job's own timestamps, epoch ms (null when the column is missing or empty). Stage math: landing.ts below.
  event_at: number | null; // event_ts: the payment's event time, set by the producer
  kafka_at: number | null; // kafka_ts: broker write, as the job reads it back
  decision_at: number | null; // decision_ts: per-row clock when the job scored it
  commit_at: number | null; // commit_ts: Lakebase clock_timestamp() when the managed sink committed the row
}
/** A parsed row before the app adds its own read time. */
export type NewDecision = Omit<DiyDecision, 'visible_ms' | 'seen_at'>;

export interface CustomerState {
  customer_id: string;
  txn_count_5m: number | null;
  amount_sum_10m: number | null;
  amount_n: number | null;
  amount_mean: number | null;
  amount_std: number | null;
  last_event_ms: number | null;
  last_decision: Decision | null;
  last_fraud_probability: number | null;
  updated_ts: string | null;
}

/** The pg Pool surface this module uses; tests inject a fake. */
export interface Queryable {
  query(text: string, values?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
  end?: () => Promise<void>;
}

export interface DiyDeps {
  api: <T>(method: string, path: string) => Promise<T>; // app service principal (resolves the Lakebase host)
  endpoint: string; // projects/<project>/branches/production/endpoints/primary
  database: string;
  schema: string;
  watched?: () => boolean; // polls only while true (someone is using the app)
  makePool?: () => Promise<Queryable>; // tests inject a fake pool
  mock?: boolean; // MOCK=1: the window is filled by mock.ts, nothing is read
}

// ── row parsing ──────────────────────────────────────────────────────────────
const str = (v: unknown) => (typeof v === 'string' ? v : typeof v === 'number' || typeof v === 'boolean' ? String(v) : '');

/** Numbers arrive as numbers (double) or strings (bigint, numeric). */
export function toNum(v: unknown): number | null {
  if (v === null || v === undefined || v === '') return null;
  const n = typeof v === 'number' ? v : Number(v);
  return Number.isFinite(n) ? n : null;
}

/** timestamptz arrives as a Date from pg, or as text. Returns epoch ms. */
export function toMs(v: unknown): number | null {
  if (v instanceof Date) {
    const t = v.getTime();
    return Number.isFinite(t) ? t : null;
  }
  if (typeof v === 'number') return Number.isFinite(v) ? v : null;
  if (typeof v === 'string' && v.trim()) {
    // pg text form "2026-12-03 10:00:00.123+00" -> ISO
    const t = Date.parse(v.trim().replace(' ', 'T').replace(/([+-]\d{2})$/, '$1:00'));
    return Number.isFinite(t) ? t : null;
  }
  return null;
}

export function toDecision(v: unknown): Decision | null {
  const s = str(v).trim().toUpperCase();
  return DECISIONS.has(s) ? (s as Decision) : null;
}

/** reasons is "; "-joined text. */
export function toReasons(v: unknown): string[] {
  return str(v).split(';').map((s) => s.trim()).filter(Boolean);
}

function toBool(v: unknown): boolean | null {
  if (v === true || v === 't' || v === 'true') return true;
  if (v === false || v === 'f' || v === 'false') return false;
  return null;
}

/** One row of `<schema>.decisions`. Null when the row has no txn_id or no timestamp (not a usable decision).
 *  `at` is commit_ts: Lakebase stamps it (DEFAULT clock_timestamp()) when the managed sink commits the row, so it is
 *  monotonic in commit order (a safe keyset cursor) and commit_ts - event_ts is the true end-to-end latency.
 *  decision_ts is the fallback for tables created before commit_ts existed. */
export function parseDecision(r: Record<string, unknown>): NewDecision | null {
  const txn_id = str(r.txn_id);
  const event = toMs(r.event_ts);
  const kafka = toMs(r.kafka_ts);
  const decision = toMs(r.decision_ts);
  const commit = toMs(r.commit_ts);
  const at = commit ?? decision;
  if (!txn_id || at === null) return null;
  return {
    txn_id,
    customer_id: str(r.customer_id),
    amount: toNum(r.amount) ?? 0,
    payment_type: str(r.payment_type),
    merchant_category: str(r.merchant_category),
    origin: str(r.origin_country).toUpperCase(),
    dest: str(r.dest_country).toUpperCase(),
    event_time: event === null ? '' : new Date(event).toISOString(),
    at,
    p: toNum(r.fraud_probability),
    decision: toDecision(r.decision),
    scenario: null,
    score_ms: toNum(r.processing_latency_ms),
    rule_score: toNum(r.rule_score),
    reasons: toReasons(r.reasons),
    model_version: r.model_version === null || r.model_version === undefined ? null : str(r.model_version),
    txn_count_5m: toNum(r.txn_count_5m),
    amount_sum_10m: toNum(r.amount_sum_10m),
    amount_z: toNum(r.amount_z),
    is_new_dest: toBool(r.is_new_dest),
    event_at: event,
    kafka_at: kafka,
    decision_at: decision,
    commit_at: commit,
  };
}

export function parseCustomerState(r: Record<string, unknown>): CustomerState | null {
  const customer_id = str(r.customer_id);
  if (!customer_id) return null;
  const updated = toMs(r.updated_ts);
  return {
    customer_id,
    txn_count_5m: toNum(r.txn_count_5m),
    amount_sum_10m: toNum(r.amount_sum_10m),
    amount_n: toNum(r.amount_n),
    amount_mean: toNum(r.amount_mean),
    amount_std: toNum(r.amount_std),
    last_event_ms: toNum(r.last_event_ms),
    last_decision: toDecision(r.last_decision),
    last_fraud_probability: toNum(r.last_fraud_probability),
    updated_ts: updated === null ? null : new Date(updated).toISOString(),
  };
}

// ── cursor ───────────────────────────────────────────────────────────────────
/** Keyset cursor over (commit_ts, txn_id). ts in epoch ms. */
export interface Cursor { ts: number; id: string }

export const startCursor = (now: number): Cursor => ({ ts: now - DIY_WINDOW_MS, id: '' });

/** Where a read starts: the cursor, minus a lookback for rows that commit late. */
export const readFrom = (c: Cursor): Cursor => ({ ts: c.ts - LOOKBACK_MS, id: '' });

/** A poll after a quiet spell starts from the window, not from whenever the last poll ran. */
export const clampCursor = (c: Cursor, now: number): Cursor => (c.ts < now - DIY_WINDOW_MS ? startCursor(now) : c);

/** The largest (commit_ts, txn_id) among rows, never behind `c`. */
export function advanceCursor(c: Cursor, rows: { at: number; txn_id: string }[]): Cursor {
  let best = c;
  for (const r of rows) {
    if (r.at > best.ts || (r.at === best.ts && r.txn_id > best.id)) best = { ts: r.at, id: r.txn_id };
  }
  return best;
}

// ── landing: payment -> decision -> Lakebase, from the job's own timestamps ─────
// Stages: In Kafka = kafka_ts - event_ts; Scored = kafka_ts -> decision_ts; In Lakebase = decision_ts -> commit_ts.
// Milestones are cumulative from event_ts (In Kafka, Scored, In Lakebase). Negative gaps (clock skew between the
// broker, Spark and Lakebase) clamp to 0. A stage with a missing endpoint is null and left out of its percentiles.

export interface DiyTimeline {
  in_kafka: number | null; // event -> kafka_ts (cumulative)
  scored: number | null; // event -> decision_ts (cumulative)
  in_lakebase: number | null; // event -> commit_ts (cumulative); the headline number
  stages: { kafka: number | null; scoring: number | null; lakebase: number | null }; // per stage, not cumulative
}

const nonNeg = (v: number) => Math.max(0, v);
const gap = (from: number | null, to: number | null) => (from === null || to === null ? null : nonNeg(to - from));

export function timeline(d: Pick<DiyDecision, 'event_at' | 'kafka_at' | 'decision_at' | 'commit_at'>): DiyTimeline {
  return {
    in_kafka: gap(d.event_at, d.kafka_at),
    scored: gap(d.event_at, d.decision_at),
    in_lakebase: gap(d.event_at, d.commit_at),
    stages: {
      kafka: gap(d.event_at, d.kafka_at),
      scoring: gap(d.kafka_at, d.decision_at),
      lakebase: gap(d.decision_at, d.commit_at),
    },
  };
}

/** One payment's stage bars: the three stage durations and the total, all in ms. */
export interface DiyLandingRow {
  key: string; // txn_id
  at: number; // commit time (or decision time when the table has no commit_ts)
  kafka_ms: number | null;
  scoring_ms: number | null;
  lakebase_ms: number | null;
  total_ms: number | null; // event -> commit
}

export interface DiyLanding {
  n: number; // payments in the last 60 s with an event time
  newest: DiyLandingRow | null; // newest payment with a commit time: the headline "<N> ms to Lakebase"
  milestones: {
    in_kafka_p50: number | null; in_kafka_p95: number | null;
    scored_p50: number | null; scored_p95: number | null;
    in_lakebase_p50: number | null; in_lakebase_p95: number | null;
  };
  recent: DiyLandingRow[]; // newest first, payments with an event time and at least one later timestamp
}

const LANDING_RECENT = 8;

function landingRow(d: DiyDecision): DiyLandingRow {
  const t = timeline(d);
  return {
    key: d.txn_id,
    at: d.at,
    kafka_ms: t.stages.kafka,
    scoring_ms: t.stages.scoring,
    lakebase_ms: t.stages.lakebase,
    total_ms: t.in_lakebase,
  };
}

/** Landing view over the window: newest breakdown, last-60 s milestone percentiles, and the recent list. */
export function diyLanding(now = Date.now()): DiyLanding {
  const all = windowRows(now).filter((r) => r.event_at !== null);
  const last60 = all.filter((r) => r.at >= now - 60_000);
  const tl = last60.map(timeline);
  const pick = (f: (t: DiyTimeline) => number | null) => tl.map(f).filter((v): v is number => v !== null);
  const inKafka = pick((t) => t.in_kafka);
  const scored = pick((t) => t.scored);
  const inLakebase = pick((t) => t.in_lakebase);
  const withCommit = all.filter((r) => r.commit_at !== null);
  const recent = all.filter((r) => r.kafka_at !== null || r.decision_at !== null || r.commit_at !== null).slice(-LANDING_RECENT).reverse().map(landingRow);
  return {
    n: last60.length,
    newest: withCommit.length ? landingRow(withCommit[withCommit.length - 1]) : null,
    milestones: {
      in_kafka_p50: pct(inKafka, 50), in_kafka_p95: pct(inKafka, 95),
      scored_p50: pct(scored, 50), scored_p95: pct(scored, 95),
      in_lakebase_p50: pct(inLakebase, 50), in_lakebase_p95: pct(inLakebase, 95),
    },
    recent,
  };
}

// ── window ───────────────────────────────────────────────────────────────────
const rows = new Map<string, DiyDecision>(); // by txn_id
let sorted: DiyDecision[] | null = null; // oldest first, rebuilt when rows change

/** The decision for one payment, once the poller has read it from Lakebase. */
export const decisionFor = (txnId: string): DiyDecision | undefined => rows.get(txnId);

/** Add decisions read at `seenAt`. Rows already in the window are kept as they were. Returns how many were new. */
export function ingestDecisions(list: NewDecision[], seenAt = Date.now()): number {
  let added = 0;
  for (const n of list) {
    if (rows.has(n.txn_id)) continue;
    const produced = producedAt(n.txn_id);
    rows.set(n.txn_id, { ...n, visible_ms: produced === undefined ? null : Math.max(0, seenAt - produced), seen_at: seenAt });
    added += 1;
  }
  if (added) sorted = null;
  prune(seenAt);
  return added;
}

function prune(now: number) {
  const cut = now - DIY_WINDOW_MS;
  let changed = false;
  for (const [id, r] of rows) {
    if (r.at < cut) {
      rows.delete(id);
      changed = true;
    }
  }
  if (rows.size > MAX_ROWS) {
    for (const id of rows.keys()) {
      if (rows.size <= MAX_ROWS) break;
      rows.delete(id);
      changed = true;
    }
  }
  if (changed) sorted = null;
}

/** The window, oldest first. */
export function windowRows(now = Date.now()): DiyDecision[] {
  prune(now);
  if (!sorted) {
    sorted = [...rows.values()].sort((a, b) => a.at - b.at || (a.txn_id < b.txn_id ? -1 : a.txn_id > b.txn_id ? 1 : 0));
  }
  return sorted;
}

/** Map, feed and flagged list over the window. */
export const diyView = (now = Date.now()) => aggregateView(windowRows(now), now);

/** Counters over the window. Latency: Spark's processing time. Visible: produce -> seen in Lakebase, matched by txn_id. */
export function diyStats(now = Date.now()) {
  const all = windowRows(now);
  const since60 = now - 60_000;
  const last60 = all.filter((r) => r.at >= since60);
  const count = (k: Decision) => all.filter((r) => r.decision === k).length;
  const latency = last60.map((r) => r.score_ms).filter((v): v is number => v !== null);
  const visible = last60.map((r) => r.visible_ms).filter((v): v is number => v !== null);
  const newest = all.length ? all[all.length - 1].at : null;
  return {
    decisions_60s: last60.length,
    decisions_120s: { APPROVE: count('APPROVE'), STEP_UP: count('STEP_UP'), DECLINE: count('DECLINE'), total: all.length },
    flagged_60s: last60.filter(flaggedDecision).length,
    flagged_120s: all.filter(flaggedDecision).length,
    latency_p50: pct(latency, 50), latency_p95: pct(latency, 95), latency_n: latency.length,
    visible_p50: pct(visible, 50), visible_p95: pct(visible, 95), visible_n: visible.length,
    // Decisions in the last minute for payments this app produced; the rest came from elsewhere.
    matched_60s: visible.length,
    newest_decision_at: newest,
    // How far behind the newest decision this app's last read was (the DIY job's freshness as seen here).
    read_lag_ms: newest === null ? null : Math.max(0, now - newest),
  };
}

/** Customer state derived from the window, for MOCK mode (the real one is read from customer_state). */
export function windowState(customerId: string, now = Date.now()): CustomerState | null {
  const mine = windowRows(now).filter((r) => r.customer_id === customerId);
  if (!mine.length) return null;
  const amounts = mine.map((r) => r.amount);
  const mean = amounts.reduce((a, b) => a + b, 0) / amounts.length;
  const std = Math.sqrt(amounts.reduce((a, b) => a + (b - mean) ** 2, 0) / amounts.length);
  const last = mine[mine.length - 1];
  return {
    customer_id: customerId,
    txn_count_5m: mine.filter((r) => r.at >= now - 300_000).length,
    amount_sum_10m: Math.round(mine.filter((r) => r.at >= now - 600_000).reduce((a, r) => a + r.amount, 0) * 100) / 100,
    amount_n: mine.length,
    amount_mean: Math.round(mean * 100) / 100,
    amount_std: Math.round(std * 100) / 100,
    last_event_ms: Date.parse(last.event_time) || null,
    last_decision: last.decision,
    last_fraud_probability: last.p,
    updated_ts: new Date(last.at).toISOString(),
  };
}

// ── Lakebase ─────────────────────────────────────────────────────────────────
let deps: DiyDeps | null = null;
let pool: Promise<Queryable> | null = null;
let generation = 0; // each startDiy starts a loop; stopDiy bumps it so the old loop exits
let started = false;
let lastError: string | null = null;
let status: DiyStatusKind = 'off';
let detail: string | null = null;
let cursor: Cursor | null = null; // set on the first poll: two minutes back from that poll
let lastOkAt: number | null = null;
let failures = 0;

const ident = (s: string) => `"${s.replace(/"/g, '""')}"`;
const table = () => (deps ? `${ident(deps.schema)}.${ident('decisions')}` : '');
export const diyTable = () => (deps ? `${deps.schema}.decisions` : '');
/** Last error other than "table not created yet" (like pipelineTimesError). */
export const diyError = () => lastError;

async function realPool(d: DiyDeps): Promise<Queryable> {
  const ep = await d.api<{ status?: { hosts?: { host?: string } } }>('GET', `/api/2.0/postgres/${d.endpoint}`);
  const host = ep.status?.hosts?.host;
  if (!host) throw new Error(`Lakebase endpoint ${d.endpoint} has no host`);
  const p = createLakebasePool({ endpoint: d.endpoint, host, database: d.database, max: 2, idleTimeoutMillis: 5 * 60_000 });
  return {
    query: (text, values) => p.query(text, values),
    end: () => p.end(),
  };
}

function getPool(d: DiyDeps): Promise<Queryable> {
  pool ??= (d.makePool ?? (() => realPool(d)))();
  pool.catch(() => { pool = null; });
  return pool;
}

function resetPool() {
  const old = pool;
  pool = null;
  void old?.then((p) => p.end?.()).catch(() => undefined);
}

/** A missing schema or table: the DIY job has not created it yet. */
export function isMissingTable(e: unknown): boolean {
  const code = (e as { code?: unknown })?.code;
  const msg = String((e as Error)?.message ?? e);
  return code === '42P01' || code === '3F000' || /(relation|schema) .*does not exist/i.test(msg);
}

const SQL_DECISIONS = `SELECT txn_id, customer_id, amount, payment_type, merchant_category, origin_country, dest_country,
  txn_count_5m, amount_sum_10m, amount_z, is_new_dest, rule_score, reasons, fraud_probability, decision, model_version,
  event_ts, kafka_ts, decision_ts, processing_latency_ms, commit_ts
FROM __TABLE__
WHERE (commit_ts, txn_id) > ($1::timestamptz, $2::text)
ORDER BY commit_ts, txn_id
LIMIT ${PAGE}`;

// >>> how:app_diy_read
/** One incremental read: every decision after the cursor (less the lookback), paged, then into the window. */
export async function pollOnce(now = Date.now()): Promise<number> {
  const d = deps;
  if (!d) throw new Error('DIY store not started');
  const q = await getPool(d);
  cursor = clampCursor(cursor ?? startCursor(now), now);
  let from = readFrom(cursor);
  const fresh: NewDecision[] = [];
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const res = await q.query(SQL_DECISIONS.replace('__TABLE__', table()), [new Date(from.ts).toISOString(), from.id]);
    const parsed = res.rows.map(parseDecision).filter((x): x is NewDecision => x !== null);
    fresh.push(...parsed);
    if (res.rows.length < PAGE) break;
    from = advanceCursor(from, parsed);
  }
  const seenAt = now; // the poll's clock: every row of one read is seen at the same time
  ingestDecisions(fresh, seenAt);
  cursor = advanceCursor(cursor, fresh);
  status = 'ok';
  detail = null;
  lastError = null;
  lastOkAt = seenAt;
  failures = 0;
  return fresh.length;
}
// <<< how:app_diy_read

/**
 * The scoring service's ready heartbeat (RTM_03 writes `service_status` once its RTM queries are live). Null when the
 * row or the table is not there yet: the service has not reached ready, which is not an error.
 */
export async function serviceHeartbeat(): Promise<{ ready_at: number; job_run_id: string | null } | null> {
  const d = deps;
  if (!d) return null;
  try {
    const q = await getPool(d);
    const res = await q.query(
      `SELECT job_run_id, (extract(epoch FROM ready_at) * 1000)::float8 AS ready_ms
       FROM ${ident(d.schema)}.${ident('service_status')} WHERE service = $1`, ['diy_scoring']);
    const r = res.rows[0];
    const ready = r ? toNum(r.ready_ms) : null;
    return ready === null ? null : { ready_at: ready, job_run_id: str(r.job_run_id) || null };
  } catch (e) {
    if (isMissingTable(e)) return null;
    resetPool();
    throw e;
  }
}

/** Customer state from Lakebase (customer_state). Null when the job has not written it yet. */
export async function customerState(customerId: string, now = Date.now()): Promise<{ state: CustomerState | null; status: DiyStatusKind; detail: string | null }> {
  const d = deps;
  if (!d) return { state: null, status: 'off', detail: null };
  if (d.mock) return { state: windowState(customerId, now), status: 'ok', detail: null };
  try {
    const q = await getPool(d);
    const res = await q.query(
      `SELECT customer_id, txn_count_5m, amount_sum_10m, amount_n, amount_mean, amount_std, last_event_ms, last_decision, last_fraud_probability, updated_ts
       FROM ${ident(d.schema)}.${ident('customer_state')} WHERE customer_id = $1`, [customerId]);
    return { state: res.rows[0] ? parseCustomerState(res.rows[0]) : null, status: 'ok', detail: null };
  } catch (e) {
    if (isMissingTable(e)) return { state: null, status: 'waiting', detail: `${d.schema}.customer_state not created yet` };
    throw e;
  }
}

function waitingDetail() {
  return `${diyTable()} is not there yet. Warm up the DIY job to start it writing decisions.`;
}

async function step(d: DiyDeps): Promise<number> {
  if (!d.watched || !d.watched()) return POLL_MS;
  try {
    await pollOnce();
    return POLL_MS;
  } catch (e) {
    if (isMissingTable(e)) {
      status = 'waiting';
      detail = waitingDetail();
      lastError = null;
      failures = 0;
      return POLL_MS;
    }
    status = 'error';
    lastError = String(e).slice(0, 300);
    failures += 1;
    resetPool();
    return Math.min(MAX_BACKOFF_MS, POLL_MS * 2 ** failures);
  }
}

/** Start the poller. MOCK mode (d.mock) reads nothing and reports ok; the window is filled by mock.ts. */
export function startDiy(d: DiyDeps): void {
  if (started) return;
  started = true;
  deps = d;
  cursor = null;
  if (d.mock) {
    status = 'ok';
    return;
  }
  status = 'waiting';
  detail = 'Waiting for the first read of the DIY decisions table.';
  const mine = ++generation;
  void (async () => {
    while (mine === generation) {
      const wait = await step(d);
      await new Promise((r) => setTimeout(r, wait));
    }
  })();
}

export function stopDiy(): void {
  generation += 1;
  started = false;
  resetPool();
}

/** Status for /api/live. `off` until startDiy runs with an endpoint. */
export function diyStatus() {
  return {
    status: deps ? status : ('off' as DiyStatusKind),
    detail: deps ? detail : null,
    error: lastError,
    table: diyTable(),
    endpoint: deps?.endpoint ?? null,
    last_ok_at: lastOkAt,
  };
}

/** Test hook: forget everything, including the window and the cursor. */
export function resetDiyForTests(): void {
  stopDiy();
  deps = null;
  rows.clear();
  sorted = null;
  status = 'off';
  detail = null;
  lastError = null;
  lastOkAt = null;
  failures = 0;
  cursor = null;
}
