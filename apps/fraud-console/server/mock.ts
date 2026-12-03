// ---------------------------------------------------------------------------
// MOCK=1: the whole UI runs with no workspace. Kafka, the Real-Time Mode pipelines, Lakebase, the Feature Serving
// endpoint and the real-time scorer are simulated in memory. Streaming features are computed from the payments
// this app "produced" (visible after a simulated 70-180 ms Kafka -> RTM -> Lakebase lag), and the scorer is a
// small logistic rule over the same features, so card testing bursts climb from APPROVE to STEP_UP to DECLINE
// exactly the way the real model is meant to. Every number on screen in MOCK mode is synthetic.
// ---------------------------------------------------------------------------
import type { Customer, Decision, FreshRow, Payment, Score } from './stream.js';
import { ingestDecisions, type NewDecision } from './diy.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const between = (lo: number, hi: number) => lo + Math.random() * (hi - lo);
// Small latency tail: 3% of calls take 2-4x longer, like a real endpoint.
const latency = (lo: number, hi: number) => between(lo, hi) * (Math.random() < 0.03 ? between(2, 4) : 1);
const gauss = () => Math.sqrt(-2 * Math.log(1 - Math.random())) * Math.cos(2 * Math.PI * Math.random());

function hash(s: string, salt = 0): number {
  let h = 2166136261 ^ salt;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return ((h >>> 0) % 100_000) / 100_000;
}

// ── simulated Kafka -> RTM -> Lakebase ──────────────────────────────────────
interface Stored { event_ms: number; visible_at: number; amount: number }
const store = new Map<string, Stored[]>();

export async function mockProduce(events: Payment[]): Promise<void> {
  await sleep(latency(4, 14));
  const now = Date.now();
  for (const e of events) {
    const lag = between(70, 180) + (Math.random() < 0.03 ? between(100, 250) : 0);
    const list = store.get(e.customer_id) ?? [];
    list.push({ event_ms: Date.parse(e.event_time), visible_at: now + lag, amount: e.amount });
    if (list.length > 80) list.splice(0, list.length - 80);
    store.set(e.customer_id, list);
  }
  if (store.size > 20_000) {
    for (const [k, v] of store) if (!v.length || now - v[v.length - 1].event_ms > 15 * 60_000) store.delete(k);
  }
}

/** Freshness rows: commit_time is when the simulated row became visible. */
export async function mockFreshness(keys: string[]): Promise<Map<string, FreshRow>> {
  await sleep(latency(2, 6));
  const now = Date.now();
  const out = new Map<string, FreshRow>();
  for (const k of keys) {
    const last = (store.get(k) ?? []).filter((e) => e.visible_at <= now).pop();
    if (last) out.set(k, { event_ms: last.event_ms, commit_ms: last.visible_at - between(5, 20) });
  }
  return out;
}

/** The FeatureSpec's stored features for one customer: batch (synthetic, stable per id) + streaming (from the store). */
export function mockFeatures(customerId: string): Record<string, number> {
  const now = Date.now();
  const seen = (store.get(customerId) ?? []).filter((e) => e.visible_at <= now);
  const in5 = seen.filter((e) => now - e.event_ms <= 5 * 60_000);
  const in10 = seen.filter((e) => now - e.event_ms <= 10 * 60_000);
  const fresh = /^(probe_|warm_)/.test(customerId);
  const baseN = fresh ? 0 : 15 + Math.floor(hash(customerId, 1) * 70);
  const baseAvg = 35 + hash(customerId, 2) * 120;
  const baseSd = baseAvg * (0.5 + 0.4 * hash(customerId, 3));
  const n = baseN + seen.length;
  const sum = baseAvg * baseN + seen.reduce((a, e) => a + e.amount, 0);
  const sumSq = (baseSd ** 2 + baseAvg ** 2) * baseN + seen.reduce((a, e) => a + e.amount ** 2, 0);
  const avg = n ? sum / n : 0;
  const sd = n ? Math.sqrt(Math.max(0, sumSq / n - avg ** 2)) : 0;
  const round = (v: number) => Math.round(v * 100) / 100;
  return {
    customer_txn_count_5m: in5.length,
    customer_amount_sum_10m: round(in10.reduce((a, e) => a + e.amount, 0)),
    customer_avg_amount_30d: round(avg),
    customer_stddev_amount_30d: round(sd),
    customer_txn_count_30d: n,
    customer_txn_count_90d: fresh ? seen.length : baseN * 3 + seen.length,
    customer_avg_amount_90d: fresh ? round(avg) : round(baseAvg * (0.9 + 0.2 * hash(customerId, 4))),
    customer_distinct_dest_countries_30d: fresh ? 1 : 1 + Math.floor(hash(customerId, 5) * 3),
    customer_fraud_reports_90d: !fresh && hash(customerId, 6) < 0.04 ? 1 : 0,
  };
}

export async function mockLookup(customerIds: string[]) {
  const t0 = Date.now();
  await sleep(latency(4, 12));
  return { outputs: customerIds.map(mockFeatures), latencyMs: Date.now() - t0, readAt: (t0 + Date.now()) / 2 };
}

/** The mock model: amount deviation (the CustomUDF), velocity, cross-border, large transfers. Shared by the scorer
 *  stand-in and the simulated DIY job, so both paths disagree only through their timing and features. */
export function mockAssess(p: Payment, f: Record<string, number> = mockFeatures(p.customer_id)) {
  const hasHistory = f.customer_txn_count_30d >= 5 && f.customer_stddev_amount_30d > 0;
  const deviation = hasHistory ? (p.amount - f.customer_avg_amount_30d) / f.customer_stddev_amount_30d : 0;
  const crossBorder = p.origin_country !== p.dest_country;
  const transfer = p.payment_type === 'wire' || p.payment_type === 'p2p_transfer';
  const devWeight = p.payment_type === 'wire' || p.payment_type === 'ach' ? 0.2 : 0.6;
  const burst = f.customer_txn_count_5m >= 3;
  const z = -4.2
    + 0.55 * Math.max(0, f.customer_txn_count_5m - 2)
    + devWeight * Math.min(Math.max(0, deviation - 2), 8)
    + (crossBorder ? 0.8 : 0)
    + (transfer && p.amount > 2_000 ? 1.4 : 0)
    + (crossBorder && transfer ? 1.6 : 0)
    + (p.payment_type === 'ecommerce' && p.amount < 5 && burst ? 1.2 : 0)
    + 0.6 * f.customer_fraud_reports_90d
    + 0.35 * gauss();
  const prob = 1 / (1 + Math.exp(-z));
  const decision: Decision = prob >= 0.8 ? 'DECLINE' : prob >= 0.5 ? 'STEP_UP' : 'APPROVE';
  const reasons: string[] = [];
  if (f.customer_txn_count_5m >= 3) reasons.push(`${f.customer_txn_count_5m} payments in 5 min`);
  if (hasHistory && deviation >= 3) reasons.push(`amount ${deviation.toFixed(1)} sd above 30-day mean`);
  if (crossBorder) reasons.push(`cross-border ${p.origin_country}->${p.dest_country}`);
  if (transfer && p.amount > 2_000) reasons.push('transfer over 2,000');
  if (crossBorder && transfer) reasons.push('cross-border transfer');
  if (p.payment_type === 'ecommerce' && p.amount < 5 && burst) reasons.push('small online charges in a burst');
  if (f.customer_fraud_reports_90d) reasons.push('fraud report in last 90 days');
  return { prob: Math.round(prob * 10_000) / 10_000, decision, reasons, deviation };
}

/** Stand-in for fraud-scorer-realtime. */
export async function mockScore(p: Payment): Promise<Score & { latencyMs: number }> {
  const t0 = Date.now();
  await sleep(latency(9, 24));
  const a = mockAssess(p);
  return { fraud_probability: a.prob, decision: a.decision, latencyMs: Date.now() - t0 };
}

/** Simulated DIY job: each produced payment is decided a little after it lands in Kafka, with reasons and latency,
 *  and the decision is ingested exactly as the Lakebase poller would ingest a row. */
export function mockDiyFeed(events: Payment[]): void {
  for (const e of events) {
    if (/^(probe_|warm_)/.test(e.customer_id)) continue;
    setTimeout(() => {
      const f = mockFeatures(e.customer_id);
      const a = mockAssess(e, f);
      const row: NewDecision = {
        txn_id: e.txn_id, customer_id: e.customer_id, amount: e.amount, payment_type: e.payment_type,
        merchant_category: e.merchant_category, origin: e.origin_country, dest: e.dest_country, event_time: e.event_time,
        at: Date.now(), p: a.prob, decision: a.decision, scenario: null,
        score_ms: Math.round(between(35, 220) * (Math.random() < 0.03 ? 3 : 1)),
        rule_score: a.reasons.length, reasons: a.reasons, model_version: 'mock-diy-1',
        txn_count_5m: f.customer_txn_count_5m, amount_z: Math.round(a.deviation * 100) / 100, is_new_dest: false,
      };
      ingestDecisions([row]);
    }, between(60, 230) + (Math.random() < 0.03 ? between(100, 250) : 0));
  }
}

// ── simulated Jobs API for the DIY decision job (diyJob.ts) ──────────────────
const mockRuns: { run_id: number; started: number; cancelledAt?: number }[] = [];
let mockRunSeq = 1000;
/** Run life cycle: PENDING for 2 s, RUNNING, then TERMINATING for 2 s after a cancel, then gone. */
export async function mockJobApi<T>(method: string, path: string): Promise<T> {
  await sleep(latency(10, 40));
  const now = Date.now();
  const live = mockRuns.filter((r) => !r.cancelledAt || now - r.cancelledAt < 2_000);
  const life = (r: typeof mockRuns[number]) => (r.cancelledAt ? 'TERMINATING' : now - r.started < 2_000 ? 'PENDING' : 'RUNNING');
  if (method === 'GET' && path.startsWith('/api/2.1/jobs/runs/list')) {
    return { runs: live.map((r) => ({ run_id: r.run_id, state: { life_cycle_state: life(r) } })) } as T;
  }
  if (method === 'POST' && path === '/api/2.1/jobs/run-now') {
    const run = { run_id: ++mockRunSeq, started: now };
    mockRuns.push(run);
    return { run_id: run.run_id } as T;
  }
  if (method === 'POST' && path === '/api/2.1/jobs/runs/cancel-all') {
    for (const r of mockRuns) if (!r.cancelledAt) r.cancelledAt = now;
    return {} as T;
  }
  throw new Error(`MOCK: no jobs handler for ${method} ${path}`);
}

const HOME: [string, number][] = [['US', 0.7], ['CA', 0.08], ['GB', 0.08], ['MX', 0.04], ['DE', 0.04], ['FR', 0.03], ['IN', 0.03]];
export function mockCustomers(n = 3_000): Promise<Customer[]> {
  return Promise.resolve(Array.from({ length: n }, (_, i) => {
    const id = `cust_${String(i * 37 + 1001).padStart(6, '0')}`;
    let r = hash(id, 9);
    let home = HOME[0][0];
    for (const [c, w] of HOME) if ((r -= w) <= 0) { home = c; break; }
    return { customer_id: id, home_country: home, account_id: `acct_${id.slice(5)}_chk` };
  }));
}

// ── simulated workspace API for pipelines.ts ────────────────────────────────
// One Kafka ingestion pipeline and two Real-Time Mode pipelines (Rolling, Sawtooth). They start RUNNING so the demo
// works at once; Turn off and Warm up move them through STOPPING / STARTING like the real ones, just faster.
const pipes: Record<string, { state: string; update: string; until: number; next?: { state: string; update: string } }> = {
  'mock-ingest': { state: 'RUNNING', update: 'RUNNING', until: 0 },
  'mock-rtm-rolling': { state: 'RUNNING', update: 'RUNNING', until: 0 },
  'mock-rtm-sawtooth': { state: 'RUNNING', update: 'RUNNING', until: 0 },
};
function settle() {
  for (const p of Object.values(pipes)) if (p.next && Date.now() >= p.until) Object.assign(p, p.next, { next: undefined });
}

export async function mockApi<T>(method: string, path: string): Promise<T> {
  await sleep(latency(10, 40));
  settle();
  if (path.startsWith('/api/2.0/feature-engineering/streams/')) return { ingestion_config: { ingestion_pipeline_id: 'mock-ingest' } } as T;
  if (path.includes('/feature-engineering/materialized-features')) {
    const id = /_(30d)/.test(decodeURIComponent(path)) ? 'mock-rtm-sawtooth' : 'mock-rtm-rolling';
    return { materialized_features: [{ pipeline_id: id, streaming_mode: { mode: 'REAL_TIME' }, is_online: true, table_name: 'mock.online.table' }] } as T;
  }
  const m = /\/api\/2\.0\/pipelines\/([\w-]+)(\/(updates|stop))?$/.exec(path);
  const p = m ? pipes[m[1]] : undefined;
  if (!m || !p) throw new Error(`MOCK: no handler for ${method} ${path}`);
  if (m[3] === 'updates') Object.assign(p, { state: 'STARTING', update: 'INITIALIZING', until: Date.now() + 3_000, next: { state: 'RUNNING', update: 'RUNNING' } });
  if (m[3] === 'stop') Object.assign(p, { state: 'STOPPING', update: 'STOPPING', until: Date.now() + 2_000, next: { state: 'IDLE', update: 'CANCELED' } });
  return { state: p.state, latest_updates: [{ state: p.update }] } as T;
}
