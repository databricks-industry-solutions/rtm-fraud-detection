// ---------------------------------------------------------------------------
// MOCK=1: the whole UI runs with no workspace. Kafka, the DIY job's decisions in Lakebase, and the DIY job's Jobs API
// are simulated in memory. Streaming features are computed from the payments this app "produced", and the decision is
// a small logistic rule over the same features, so card testing bursts climb from APPROVE to STEP_UP to DECLINE the
// way the real model is meant to. Every number on screen in MOCK mode is synthetic.
// ---------------------------------------------------------------------------
import type { Customer, Decision, Payment } from './stream.js';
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

// ── simulated Kafka -> DIY job -> Lakebase ───────────────────────────────────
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

/** The streaming and batch features of one customer as the simulated job keeps them (synthetic, stable per id). */
export function mockFeatures(customerId: string): Record<string, number> {
  const now = Date.now();
  const seen = (store.get(customerId) ?? []).filter((e) => e.visible_at <= now);
  const in5 = seen.filter((e) => now - e.event_ms <= 5 * 60_000);
  const in10 = seen.filter((e) => now - e.event_ms <= 10 * 60_000);
  const baseN = 15 + Math.floor(hash(customerId, 1) * 70);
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
    customer_txn_count_90d: baseN * 3 + seen.length,
    customer_avg_amount_90d: round(baseAvg * (0.9 + 0.2 * hash(customerId, 4))),
    customer_distinct_dest_countries_30d: 1 + Math.floor(hash(customerId, 5) * 3),
    customer_fraud_reports_90d: hash(customerId, 6) < 0.04 ? 1 : 0,
  };
}

/** The mock model: amount deviation, velocity, cross-border, large transfers. */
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

/** Simulated DIY job: each produced payment goes through the same stages the real job's timestamps show. Kafka ack
 *  ~3-6 ms after event_time, in-stream scoring ~40-70 ms, managed sink commit ~10-20 ms, with an occasional slow tail.
 *  The decision is ingested when it commits, the way the Lakebase poller would ingest the row. */
export function mockDiyFeed(events: Payment[]): void {
  for (const e of events) {
    const tail = () => Math.random() < 0.03;
    const event_at = Date.parse(e.event_time) || Date.now();
    const kafka_at = event_at + Math.round(tail() ? between(15, 30) : between(3, 6));
    const decision_at = kafka_at + Math.round(tail() ? between(120, 220) : between(40, 70));
    const commit_at = decision_at + Math.round(tail() ? between(40, 80) : between(10, 20));
    setTimeout(() => {
      const f = mockFeatures(e.customer_id);
      const a = mockAssess(e, f);
      const row: NewDecision = {
        txn_id: e.txn_id, customer_id: e.customer_id, amount: e.amount, payment_type: e.payment_type,
        merchant_category: e.merchant_category, origin: e.origin_country, dest: e.dest_country, event_time: e.event_time,
        at: commit_at, p: a.prob, decision: a.decision, scenario: null,
        score_ms: decision_at - kafka_at,
        rule_score: a.reasons.length, reasons: a.reasons, model_version: 'mock-diy-1',
        txn_count_5m: f.customer_txn_count_5m, amount_sum_10m: f.customer_amount_sum_10m, amount_z: Math.round(a.deviation * 100) / 100, is_new_dest: false,
        event_at, kafka_at, decision_at, commit_at,
      };
      ingestDecisions([row]);
    }, Math.max(0, commit_at - Date.now()));
  }
}

// ── simulated Jobs API for the DIY decision job (diyJob.ts) ──────────────────
const mockRuns: { run_id: number; started: number; cancelledAt?: number }[] = [];
let mockRunSeq = 1000;
// The real service takes 5-8 min from run start to its ready heartbeat (cluster, model, state seed). Here it is short
// enough to watch on screen; MOCK_DIY_START_S sets it.
const MOCK_DIY_START_MS = Math.max(0, Number(process.env.MOCK_DIY_START_S ?? 25)) * 1000;

/** The service's heartbeat as the mock Lakebase would hold it: the last run that got past its start and was not cancelled before. */
export function mockDiyHeartbeat(): Promise<{ ready_at: number; job_run_id: string | null } | null> {
  const now = Date.now();
  let hb: { ready_at: number; job_run_id: string | null } | null = null;
  for (const r of mockRuns) {
    const readyAt = r.started + MOCK_DIY_START_MS;
    if (readyAt <= now && (!r.cancelledAt || r.cancelledAt >= readyAt)) hb = { ready_at: readyAt, job_run_id: String(r.run_id) };
  }
  return Promise.resolve(hb);
}

/** Whether a mock run is past its start and consuming payments (the simulated Kafka feeds only such a run). */
export function mockDiyReady(): boolean {
  const now = Date.now();
  return mockRuns.some((r) => !r.cancelledAt && r.started + MOCK_DIY_START_MS <= now);
}

/** Run life cycle: PENDING for 2 s, RUNNING, then TERMINATING for 2 s after a cancel, then gone. */
export async function mockJobApi<T>(method: string, path: string): Promise<T> {
  await sleep(latency(10, 40));
  const now = Date.now();
  const live = mockRuns.filter((r) => !r.cancelledAt || now - r.cancelledAt < 2_000);
  const life = (r: typeof mockRuns[number]) => (r.cancelledAt ? 'TERMINATING' : now - r.started < 2_000 ? 'PENDING' : 'RUNNING');
  if (method === 'GET' && path.startsWith('/api/2.1/jobs/runs/list')) {
    return { runs: live.map((r) => ({ run_id: r.run_id, start_time: r.started, state: { life_cycle_state: life(r) } })) } as T;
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
