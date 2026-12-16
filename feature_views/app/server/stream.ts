// ---------------------------------------------------------------------------
// Live payment traffic. The app generates Lakeshore Bank payments (legit traffic plus card testing, account
// takeover and amount spike scenarios), scores each one on the route-optimized real-time scorer FIRST, then
// writes it to Kafka (Amazon MSK, IAM auth through the UC service credential), key = customer_id. That is the
// blog's ordering: a payment is decided on the features as they stood before it, and only then updates them.
//
// Freshness is measured on probe events: a few events per second on fresh keys, each read back through the
// Feature Serving endpoint until customer_txn_count_5m counts it, and read from the streaming online table in
// Lakebase (commit_time - event_time). Send time and read time come from the same clock.
// ---------------------------------------------------------------------------
import { randomUUID } from 'node:crypto';
import { Kafka, type Producer, logLevel, generateAuthTokenFromCredentialsProvider } from './vendor/kafka.js';
import { aggregateView, flaggedDecision, pct, type ViewCore } from './view.js';

export { pct } from './view.js';

export type Decision = 'APPROVE' | 'STEP_UP' | 'DECLINE';
export type PaymentType = 'card_present' | 'ecommerce' | 'p2p_transfer' | 'wire' | 'ach';
// Scenario that generated a payment. Story only: never sent to Kafka, never a feature.
export type Scenario = 'legit' | 'travel' | 'card_testing' | 'account_takeover' | 'amount_spike';

/** The Kafka event (topic value), exactly the spec's schema. */
export interface Payment {
  txn_id: string;
  customer_id: string;
  account_id: string;
  event_time: string; // ISO-8601 UTC, ms
  amount: number;
  payment_type: PaymentType;
  merchant_category: string;
  origin_country: string;
  dest_country: string;
}
export interface Customer { customer_id: string; home_country: string; account_id?: string }
export interface Score { fraud_probability: number | null; decision: Decision | null }
export type ScoreResult = (Score & { latencyMs: number }) | { error: string };
export interface FreshRow { event_ms: number; commit_ms: number }

export interface StreamDeps {
  host: string;
  getToken: () => Promise<string>; // app service principal
  connection: string; // UC Kafka connection holding bootstrap_servers
  credential: string; // UC service credential for MSK IAM
  topic: string;
  // Scores one tick's payments, one payment per scorer request; the result array is aligned with the input.
  score: (payments: Payment[]) => Promise<ScoreResult[]>;
  // Feature Serving read, one row per customer_id. callsMs: one entry per data-plane request.
  lookup: (customerIds: string[]) => Promise<{ outputs: Record<string, unknown>[]; latencyMs: number; callsMs?: number[]; readAt?: number }>;
  customers: () => Promise<Customer[]>;
  // Data freshness (lag = commit_time - event_time) per probe key, from the streaming online table in Lakebase.
  freshness?: (keys: string[]) => Promise<Map<string, FreshRow> | null>;
  produce?: (events: Payment[]) => Promise<void>; // MOCK mode and tests inject a fake Kafka
  warmupMs?: number;
  paused?: () => boolean; // demo paused (power.ts): no keep-warm traffic, so the endpoints can scale to zero
}

export const TIMED_FEATURE = 'customer_txn_count_5m';
const WINDOW_MS = 120_000; // decisions kept for the map and the live counters
const SAMPLE_WINDOW_MS = 60_000; // latency percentiles
const MISSING_AFTER_MS = 30_000;
// After Start, this long of traffic warms the RTM pipeline before probe timing begins. A cold run otherwise shows a
// 1-3 s Kafka -> RTM catch-up in its first seconds.
const WARMUP_MS = 10_000;
const PROBES_PER_TICK = 1; // 4 timed probe events per second
const KAFKA_WARM_TIMEOUT_MS = 15_000;
const KAFKA_DIAG = /retr|leader|throttl|timed? ?out|disconnect|reconnect|connecting|refresh|ECONN|ETIMEDOUT|authenticat/i;
const KEEP_WARM_IDLE_MS = 3 * 60_000; // keep-warm stops this long after the last browser request
const KEEP_WARM_READ_EVERY_MS = 2_000;
// Endpoint warm calls stop this long after the last browser request, so idle endpoints scale to zero.
export const VISIT_WINDOW_MS = 30 * 60_000;

let deps: StreamDeps | null = null;
const warmupMs = () => deps?.warmupMs ?? WARMUP_MS;
export const nowIso = () => new Date().toISOString();
const uid = () => randomUUID().replace(/-/g, '').slice(0, 12);

// ── Kafka (MSK IAM through the UC service credential) ────────────────────────
let kafka: { producer: Producer; connected: Promise<void> } | null = null;
let awsCreds: { accessKeyId: string; secretAccessKey: string; sessionToken: string; exp: number } | null = null;

async function dbx<T>(d: StreamDeps, method: string, path: string, body?: unknown): Promise<T> {
  const r = await fetch(`${d.host}${path}`, {
    method,
    headers: { Authorization: `Bearer ${await d.getToken()}`, 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!r.ok) throw new Error(`${path} ${r.status}: ${(await r.text()).slice(0, 300)}`);
  return (await r.json()) as T;
}

async function credentials(d: StreamDeps) {
  if (awsCreds && awsCreds.exp > Date.now() + 5 * 60_000) return awsCreds;
  const c = await dbx<{
    aws_temp_credentials: { access_key_id: string; secret_access_key: string; session_token: string };
    expiration_time?: number;
  }>(d, 'POST', '/api/2.1/unity-catalog/temporary-service-credentials', { credential_name: d.credential });
  const t = c.aws_temp_credentials;
  awsCreds = {
    accessKeyId: t.access_key_id, secretAccessKey: t.secret_access_key, sessionToken: t.session_token,
    exp: c.expiration_time ?? Date.now() + 50 * 60_000,
  };
  return awsCreds;
}

async function producer(d: StreamDeps): Promise<Producer> {
  if (!kafka) {
    const conn = await dbx<{ options?: { bootstrap_servers?: string } }>(d, 'GET', `/api/2.1/unity-catalog/connections/${d.connection}`);
    const brokers = (conn.options?.bootstrap_servers ?? '').split(',').map((b) => b.trim()).filter(Boolean);
    if (!brokers.length) throw new Error(`UC connection ${d.connection} has no bootstrap_servers`);
    const region = /kafka\.([a-z0-9-]+)\.amazonaws\.com/.exec(brokers[0])?.[1] ?? 'us-west-2';
    const client = new Kafka({
      clientId: 'fraud-console',
      brokers,
      ssl: true,
      // DEBUG so retries and reconnects are visible, but only those lines (and WARN+) are printed.
      logLevel: logLevel.DEBUG,
      logCreator: () => ({ level, label, log }) => {
        if (level > logLevel.WARN && !KAFKA_DIAG.test(log.message ?? '')) return;
        const { timestamp: _t, message, ...extra } = log;
        console.warn(`[kafkajs] ${label} ${message} ${JSON.stringify(extra).slice(0, 300)}`);
      },
      sasl: {
        mechanism: 'oauthbearer',
        oauthBearerProvider: async () => {
          const { token } = await generateAuthTokenFromCredentialsProvider({ region, awsCredentialsProvider: () => credentials(d) });
          return { value: token };
        },
      },
    });
    // The topic is created once by notebook 07 (auto-create is off on the cluster).
    const p = client.producer({ allowAutoTopicCreation: false });
    p.on(p.events.REQUEST, ({ payload: r }) => {
      if (r.duration + r.pendingDuration > 500) {
        console.warn(`[kafka] ${r.apiName} to ${r.broker} took ${r.duration} ms (+${r.pendingDuration} ms queued, ${r.size} bytes)`);
      }
    });
    p.on(p.events.REQUEST_TIMEOUT, ({ payload: r }) => console.warn(`[kafka] ${r.apiName} to ${r.broker} timed out`));
    kafka = { producer: p, connected: p.connect() };
    kafka.connected.catch(() => { kafka = null; });
  }
  await kafka.connected;
  return kafka.producer;
}

// Time of every Kafka send (call -> ack from all in-sync replicas).
const produceSamples: { at: number; ms: number }[] = [];

// >>> how:app_produce
// key = customer_id, so one customer's payments stay ordered on one partition
export const kafkaMessage = (e: Payment) => ({ key: e.customer_id, value: JSON.stringify(e) });
async function produceKafka(d: StreamDeps, events: Payment[]) {
  const p = await producer(d);
  const t0 = Date.now();
  await p.send({
    topic: d.topic,
    acks: -1,
    messages: events.map(kafkaMessage),
  });
  produceSamples.push({ at: Date.now(), ms: Date.now() - t0 });
}
// <<< how:app_produce

async function produce(events: Payment[]) {
  const d = deps;
  if (!d) throw new Error('stream module not started');
  if (!events.length) return;
  await (d.produce ? d.produce(events) : produceKafka(d, events));
}

// ── payment generator ────────────────────────────────────────────────────────
const TYPICAL: Record<PaymentType, { median: number; sigma: number; categories: string[] }> = {
  card_present: { median: 42, sigma: 0.7, categories: ['grocery', 'restaurant', 'fuel', 'retail', 'pharmacy'] },
  ecommerce: { median: 65, sigma: 0.8, categories: ['online_retail', 'digital_goods', 'subscription', 'travel'] },
  p2p_transfer: { median: 120, sigma: 0.9, categories: ['p2p'] },
  wire: { median: 1_800, sigma: 0.8, categories: ['wire_transfer'] },
  ach: { median: 260, sigma: 0.6, categories: ['bill_payment', 'utilities', 'insurance'] },
};
const LEGIT_MIX: [PaymentType, number][] = [['card_present', 0.45], ['ecommerce', 0.3], ['p2p_transfer', 0.1], ['ach', 0.1], ['wire', 0.05]];
const TRAVEL_DEST = ['GB', 'FR', 'MX', 'CA', 'JP', 'IT', 'ES', 'DE', 'US'];
const TAKEOVER_DEST = ['NG', 'RO', 'HK', 'AE', 'PH', 'BR', 'ID', 'TR', 'VN'];
const TESTING_MERCHANT = ['US', 'GB', 'NL', 'SG', 'HK', 'LT'];
// Chance per generated payment that a new scenario starts. Real data is 0.5-1% fraud; the live demo runs hotter so
// a decision is visible every few seconds at 25 payments/s.
const START = { card_testing: 0.004, account_takeover: 0.003, amount_spike: 0.006, travel: 0.08 };

const pick = <T,>(a: readonly T[]): T => a[Math.floor(Math.random() * a.length)];
const gauss = () => Math.sqrt(-2 * Math.log(1 - Math.random())) * Math.cos(2 * Math.PI * Math.random());
const cents = (v: number) => Math.round(v * 100) / 100;
function weighted<T>(mix: [T, number][]): T {
  let r = Math.random();
  for (const [v, w] of mix) if ((r -= w) <= 0) return v;
  return mix[mix.length - 1][0];
}
const typicalAmount = (t: PaymentType) => cents(Math.max(1, TYPICAL[t].median * Math.exp(TYPICAL[t].sigma * gauss())));

interface Burst { scenario: 'card_testing' | 'account_takeover'; customer: Customer; left: number; nextAt: number; dest: string; type: PaymentType }
let customers: Customer[] = [];
let bursts: Burst[] = [];
let customersError = '';

// Customers are walked in a shuffled order, so a legit customer is not reused until the whole pool has been
// (about 67 min for 100k customers at 25 payments/s). Bursts reuse their one customer on purpose.
let order: number[] = [];
let orderAt = 0;
function nextCustomer(): Customer {
  if (orderAt >= order.length || order.length !== customers.length) {
    order = customers.map((_, i) => i);
    for (let i = order.length - 1; i > 0; i -= 1) {
      const j = Math.floor(Math.random() * (i + 1));
      [order[i], order[j]] = [order[j], order[i]];
    }
    orderAt = 0;
  }
  const c = customers[order[orderAt]];
  orderAt += 1;
  return c;
}

function payment(c: Customer, type: PaymentType, amount: number, dest: string, category?: string): Payment {
  return {
    txn_id: `txn_${randomUUID().replace(/-/g, '')}`,
    customer_id: c.customer_id,
    account_id: c.account_id ?? `acct_${c.customer_id}`,
    event_time: nowIso(),
    amount,
    payment_type: type,
    merchant_category: category ?? pick(TYPICAL[type].categories),
    origin_country: c.home_country,
    dest_country: dest,
  };
}

// >>> how:app_generate
/** One generated payment: a due card testing or account takeover step, a new scenario, or legit traffic. */
export function nextPayment(now = Date.now()): { payment: Payment; scenario: Scenario } {
  const due = bursts.find((b) => b.nextAt <= now);
  if (due) {
    due.left -= 1;
    due.nextAt = now + (due.scenario === 'card_testing' ? 400 + Math.random() * 1_600 : 2_000 + Math.random() * 3_000);
    if (due.left <= 0) bursts = bursts.filter((b) => b !== due);
    return due.scenario === 'card_testing'
      // card testing: a burst of 5-20 small ecommerce payments within minutes
      ? { scenario: 'card_testing', payment: payment(due.customer, 'ecommerce', cents(0.5 + Math.random() * 4.5), due.dest, 'digital_goods') }
      // account takeover: large cross-border wire or p2p transfers to a new destination country
      : { scenario: 'account_takeover', payment: payment(due.customer, due.type, cents(2_000 + Math.random() * 13_000), due.dest) };
  }
  const c = nextCustomer();
  const r = Math.random();
  if (r < START.card_testing) {
    bursts.push({ scenario: 'card_testing', customer: c, left: 5 + Math.floor(Math.random() * 16), nextAt: now, dest: pick(TESTING_MERCHANT), type: 'ecommerce' });
    return nextPayment(now);
  }
  if (r < START.card_testing + START.account_takeover) {
    const dest = pick(TAKEOVER_DEST.filter((x) => x !== c.home_country));
    bursts.push({ scenario: 'account_takeover', customer: c, left: 1 + Math.floor(Math.random() * 3), nextAt: now, dest, type: Math.random() < 0.5 ? 'wire' : 'p2p_transfer' });
    return nextPayment(now);
  }
  if (r < START.card_testing + START.account_takeover + START.amount_spike) {
    // amount spike: far above the customer's 30-day baseline, at home
    const type: PaymentType = Math.random() < 0.6 ? 'ecommerce' : 'card_present';
    return { scenario: 'amount_spike', payment: payment(c, type, cents(TYPICAL[type].median * (12 + Math.random() * 25)), c.home_country) };
  }
  const type = weighted(LEGIT_MIX);
  if ((type === 'card_present' || type === 'ecommerce') && Math.random() < START.travel) {
    // legit look-alike: travel spend abroad (cross-border, normal amount)
    const dest = pick(TRAVEL_DEST.filter((x) => x !== c.home_country));
    return { scenario: 'travel', payment: payment(c, type, typicalAmount(type), dest, type === 'card_present' ? pick(['restaurant', 'retail', 'travel']) : 'travel') };
  }
  return { scenario: 'legit', payment: payment(c, type, typicalAmount(type), c.home_country) };
}
// <<< how:app_generate

/** Probe events: fresh keys, one event each, so customer_txn_count_5m goes 0 -> 1 and the row is that event's. */
const probePayment = (prefix: string): Payment => ({
  txn_id: `txn_${randomUUID().replace(/-/g, '')}`, customer_id: `${prefix}${uid()}`, account_id: 'acct_probe',
  event_time: nowIso(), amount: 1, payment_type: 'ach', merchant_category: 'probe', origin_country: 'US', dest_country: 'US',
});

// ── live state ───────────────────────────────────────────────────────────────
export interface Decided {
  txn_id: string; customer_id: string; amount: number; payment_type: PaymentType; merchant_category: string;
  origin: string; dest: string; event_time: string; at: number; scenario: Scenario;
  p: number | null; decision: Decision | null; score_ms: number | null; error?: string;
  // Flagged payments only: the customer's stored features as the scorer saw them (read before the payment is published).
  features?: Record<string, number>;
}
const decided: Decided[] = []; // last WINDOW_MS, oldest first
const scoreSamples: { at: number; ms: number }[] = [];
const servingSamples: { at: number; ms: number }[] = [];
let scoreErrors = 0;
let lastScoreError = '';
let lastScoreErrorAt = 0;
// The Live stream shows a scorer error only while it is recent: a few failed calls (e.g. right after Warm up wakes the
// online store) should not keep a red banner up for the whole session once the scorer answers again.
export const SCORE_ERROR_SHOW_MS = 30_000;
let lastScoreErrorLogAt = 0;
let skippedTicks = 0;
// Per customer, the payments of the last 10 minutes (MOCK mode builds its streaming features from these).
const history = new Map<string, { at: number; amount: number }[]>();

export const recordServing = (ms: number) => {
  servingSamples.push({ at: Date.now(), ms });
  if (servingSamples.length > 4_000) servingSamples.splice(0, servingSamples.length - 4_000);
};
export const recentPaymentsFor = (customerId: string) => history.get(customerId) ?? [];

function remember(d: Decided) {
  decided.push(d);
  const h = history.get(d.customer_id) ?? [];
  h.push({ at: d.at, amount: d.amount });
  if (h.length > 60) h.splice(0, h.length - 60);
  history.set(d.customer_id, h);
}

function prune(now = Date.now()) {
  const cut = now - WINDOW_MS;
  let i = 0;
  while (i < decided.length && decided[i].at < cut) i += 1;
  if (i) decided.splice(0, i);
  for (const a of [scoreSamples, servingSamples, produceSamples]) {
    let j = 0;
    while (j < a.length && a[j].at < now - SAMPLE_WINDOW_MS) j += 1;
    if (j) a.splice(0, j);
  }
  if (history.size > 5_000) {
    for (const [k, h] of history) if (!h.length || h[h.length - 1].at < now - 10 * 60_000) history.delete(k);
  }
}

// ── probe tracker ────────────────────────────────────────────────────────────
export interface Probe {
  key: string; event_ms: number; sent_at: number; status: 'pending' | 'served' | 'missing';
  served_ms?: number; resolution_ms?: number; fresh_ms?: number; last_miss?: number;
  kafka_ms?: number; // event_time -> Kafka ack from all in-sync replicas
}
const pending = new Map<string, Probe>();
const probes: Probe[] = []; // last 70 s
const freshLog: { at: number; id: string; t: number; v: number }[] = [];
let lastAt = 0;
const stamp = () => (lastAt = Math.max(Date.now(), lastAt + 0.001)); // strictly increasing cursor values
export const cursorNow = () => lastAt;
let pollError = '';

function trackProbe(e: Payment) {
  const event_ms = Date.parse(e.event_time);
  // Tracked right after the Kafka send resolves, so sent_at is the ack time.
  const p: Probe = { key: e.customer_id, event_ms, sent_at: Date.now(), status: 'pending', kafka_ms: Math.max(0, Date.now() - event_ms) };
  pending.set(p.key, p);
  probes.push(p);
  const cut = Date.now() - 70_000;
  while (probes.length && probes[0].sent_at < cut) probes.shift();
}

async function poll(): Promise<void> {
  const d = deps;
  if (!d || !pending.size) return;
  const keys = [...pending.keys()].slice(-100);
  const started = Date.now();
  const { outputs, latencyMs, callsMs, readAt: rd } = await d.lookup(keys);
  for (const ms of callsMs ?? [latencyMs]) recordServing(ms);
  const readAt = rd ?? (started + Date.now()) / 2;
  outputs.forEach((o, i) => {
    const p = pending.get(keys[i]);
    if (!p) return;
    if (Number(o?.[TIMED_FEATURE] ?? 0) >= 1) {
      // Servable = the first Feature Serving read that returned the event: a conservative upper bound, at most one
      // read late. resolution_ms = width of the miss/hit bracket.
      p.served_ms = Math.max(0, readAt - p.event_ms);
      p.resolution_ms = readAt - Math.max(p.last_miss ?? p.event_ms, p.event_ms);
      p.status = 'served';
      pending.delete(p.key);
    } else {
      p.last_miss = readAt;
    }
  });
  for (const p of pending.values()) {
    if (Date.now() - p.sent_at > MISSING_AFTER_MS) {
      p.status = 'missing';
      pending.delete(p.key);
    }
  }
}

// >>> how:app_freshness
/** Data freshness per probe: the streaming online table's commit_time minus the event's own event_time. */
let freshBusy = false;
async function readFreshness(d: StreamDeps) {
  if (!d.freshness || freshBusy) return;
  const todo = probes.filter((p) => p.fresh_ms === undefined && Date.now() - p.sent_at < 30_000).slice(-200);
  if (!todo.length) return;
  freshBusy = true;
  try {
    const rows = await d.freshness(todo.map((p) => p.key));
    for (const p of todo) {
      const r = rows?.get(p.key);
      if (!r || Math.abs(r.event_ms - p.event_ms) >= 1) continue; // only this event's row counts
      p.fresh_ms = Math.max(0, Math.round(r.commit_ms - p.event_ms));
      freshLog.push({ at: stamp(), id: p.key, t: p.sent_at, v: p.fresh_ms });
    }
  } catch {
    // best effort; the next pass retries
  } finally {
    freshBusy = false;
  }
}
// <<< how:app_freshness

// ── traffic ──────────────────────────────────────────────────────────────────
interface TrafficSession { eps: number; started: number; measureFrom: number; until: number; timer: NodeJS.Timeout | null; error: string; carry: number; busy: boolean }
let traffic: TrafficSession | null = null;

async function loadCustomers(d: StreamDeps) {
  if (customers.length) return;
  try {
    customers = (await d.customers()).filter((c) => c.customer_id && /^[A-Z]{2}$/.test(c.home_country));
    customersError = customers.length ? '' : 'customers table returned no rows';
  } catch (e) {
    customersError = String(e).slice(0, 200);
  }
  if (!customers.length) throw new Error(`No customers to generate payments for: ${customersError}`);
}

async function scoreAll(d: StreamDeps, items: { payment: Payment; scenario: Scenario }[]): Promise<Decided[]> {
  if (!items.length) return [];
  let results: ScoreResult[];
  try {
    results = await d.score(items.map((x) => x.payment));
  } catch (err) {
    results = items.map(() => ({ error: String(err).slice(0, 300) }));
  }
  return items.map(({ payment: e, scenario }, i) => {
    const base = {
      txn_id: e.txn_id, customer_id: e.customer_id, amount: e.amount, payment_type: e.payment_type, merchant_category: e.merchant_category,
      origin: e.origin_country, dest: e.dest_country, event_time: e.event_time, scenario, at: Date.now(),
    };
    const r = results[i] ?? { error: 'scorer returned fewer rows than requested' };
    if ('error' in r) {
      scoreErrors += 1;
      lastScoreError = r.error;
      lastScoreErrorAt = Date.now();
      if (lastScoreErrorAt - lastScoreErrorLogAt > SCORE_ERROR_SHOW_MS) {
        lastScoreErrorLogAt = lastScoreErrorAt;
        console.warn(`[scorer] call failed (${scoreErrors} so far this session): ${r.error.slice(0, 240)}`);
      }
      return { ...base, p: null, decision: null, score_ms: null, error: r.error };
    }
    scoreSamples.push({ at: Date.now(), ms: r.latencyMs });
    return { ...base, p: r.fraud_probability, decision: r.decision, score_ms: r.latencyMs };
  });
}

const FEATURES_TIMEOUT_MS = 800;

/** For flagged payments, read the customer's features from Feature Serving before the payment is published, so they
 *  are the values the scorer used (the payment has not updated them yet). Best effort: a slow or failed read only
 *  leaves the features out. */
async function attachFeatures(d: StreamDeps, scored: Decided[]) {
  const flagged = scored.filter((s) => s.decision === 'STEP_UP' || s.decision === 'DECLINE');
  if (!flagged.length) return;
  const ids = [...new Set(flagged.map((s) => s.customer_id))];
  try {
    const { outputs } = await withTimeout(d.lookup(ids), FEATURES_TIMEOUT_MS, 'feature lookup');
    const byCustomer = new Map(ids.map((id, i) => [id, outputs[i] ?? {}]));
    for (const s of flagged) {
      const row = byCustomer.get(s.customer_id) ?? {};
      const f: Record<string, number> = {};
      for (const [k, v] of Object.entries(row)) {
        const n = typeof v === 'number' ? v : typeof v === 'string' && v.trim() !== '' ? Number(v) : NaN;
        if (Number.isFinite(n)) f[k] = n;
      }
      if (Object.keys(f).length) s.features = f;
    }
  } catch {
    // features are a display aid; never hold up scoring or publishing
  }
}

// >>> how:app_score
/** One 250 ms tick: generate this tick's payments, score every one on the real-time scorer, THEN write them to Kafka. */
async function tick(d: StreamDeps, session: TrafficSession) {
  session.carry += session.eps / 4;
  const n = Math.floor(session.carry);
  session.carry -= n;
  const items = Array.from({ length: n }, () => nextPayment());
  // The decision on the features as they stood before this payment.
  const scored = await scoreAll(d, items);
  await attachFeatures(d, scored);
  const timed = Date.now() >= session.measureFrom ? Array.from({ length: PROBES_PER_TICK }, () => probePayment('probe_')) : [];
  // Stamp event_time when the payment is sent, after the scorer call (which does not use event_time). Otherwise the
  // scorer round trip would be counted as Kafka time in every downstream measurement.
  const sentAt = new Date().toISOString();
  for (const x of items) x.payment.event_time = sentAt;
  await produce([...items.map((x) => x.payment), ...timed]); // then the payment updates the streaming features
  for (const p of timed) trackProbe(p);
  for (const s of scored) remember(s);
}
// <<< how:app_score

// Open producer connections and write warm events so the RTM pipeline is awake at Start.
async function warmKafka(d: StreamDeps) {
  const p = await producer(d);
  await p.send({ topic: d.topic, acks: -1, messages: Array.from({ length: 12 }, () => kafkaMessage(probePayment('warm_'))) });
}

function withTimeout<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} did not finish in ${ms / 1000} s, try Start again`)), ms);
  });
  return Promise.race([p, timeout]).finally(() => clearTimeout(timer));
}

export async function startTraffic(eps: number, seconds: number): Promise<void> {
  stopTraffic();
  const d = deps;
  if (!d) throw new Error('stream module not started');
  await loadCustomers(d);
  const warmLeft = warmupLeftMs();
  if (!d.produce && warmLeft > 0) await withTimeout(warmKafka(d), KAFKA_WARM_TIMEOUT_MS, 'Connecting to Kafka');
  else if (!d.produce) await withTimeout(producer(d), KAFKA_WARM_TIMEOUT_MS, 'Connecting to Kafka');
  pending.clear();
  probes.length = 0;
  freshLog.length = 0;
  scoreErrors = 0;
  lastScoreError = '';
  lastScoreErrorAt = 0;
  skippedTicks = 0;
  bursts = [];
  const now = Date.now();
  // Probes (measureFrom) start after the warm-up, so the Real-Time Mode pipeline is awake before the first timed probe.
  const session: TrafficSession = { eps, started: now, measureFrom: now + warmLeft, until: now + seconds * 1000, timer: null, error: '', carry: 0, busy: false };
  session.timer = setInterval(() => {
    if (traffic !== session) return;
    if (Date.now() > session.until) {
      stopTraffic();
      return;
    }
    // A slow scorer or Kafka send must not pile up overlapping ticks; the skipped share shows in payments/s.
    if (session.busy) {
      skippedTicks += 1;
      return;
    }
    session.busy = true;
    tick(d, session)
      .then(() => { if (traffic === session) session.error = ''; })
      .catch((error) => { if (traffic === session) session.error = String(error).slice(0, 300); })
      .finally(() => { session.busy = false; });
  }, 250);
  traffic = session;
}

export interface LastRun { started_at: number; ended_at: number; eps: number; stats: ReturnType<typeof stats>; fresh_points: { id: string; t: number; v: number }[]; landing: LandingProbe[] }
let lastRun: LastRun | null = null;
export const lastRunSnapshot = () => lastRun;

export function stopTraffic(): void {
  if (traffic?.timer) clearInterval(traffic.timer);
  if (traffic) {
    const s = stats();
    if (s.payments_60s > 0) {
      lastRun = { started_at: traffic.started, ended_at: Date.now(), eps: traffic.eps, stats: s, fresh_points: freshLog.map(({ id, t, v }) => ({ id, t, v })), landing: landingProbes() };
    }
  }
  traffic = null;
}

export function trafficState() {
  return traffic
    ? {
        running: true,
        eps: traffic.eps,
        ends_in_s: Math.max(0, Math.round((traffic.until - Date.now()) / 1000)),
        warming_up: Date.now() < traffic.measureFrom,
        warm_left_s: Math.max(0, Math.ceil((traffic.measureFrom - Date.now()) / 1000)),
        error: traffic.error || null,
      }
    : { running: false };
}

// ── snapshots for /api/live ──────────────────────────────────────────────────
export function stats() {
  const now = Date.now();
  prune(now);
  const since = now - 60_000;
  const last60 = decided.filter((d) => d.at >= since);
  const measureFrom = traffic?.measureFrom ?? 0;
  const timed = probes.filter((p) => p.sent_at >= measureFrom);
  const fresh = timed.map((p) => p.fresh_ms).filter((v): v is number => v !== undefined);
  const served = timed.map((p) => p.served_ms).filter((v): v is number => v !== undefined);
  const kafkaAck = timed.map((p) => p.kafka_ms).filter((v): v is number => v !== undefined);
  const score = scoreSamples.map((s) => s.ms);
  const serving = servingSamples.map((s) => s.ms);
  const observedS = traffic ? Math.max(0.25, Math.min(60_000, now - traffic.started) / 1000) : 60;
  const count = (k: Decision) => decided.filter((d) => d.decision === k).length;
  return {
    payments_60s: last60.length,
    // Count only this session's payments: a restart keeps the previous session's last 60 s in `decided`.
    payments_per_s: traffic ? last60.filter((d) => d.at >= traffic!.started).length / observedS : 0,
    decisions_120s: { APPROVE: count('APPROVE'), STEP_UP: count('STEP_UP'), DECLINE: count('DECLINE'), total: decided.length },
    flagged_60s: last60.filter(flaggedDecision).length,
    score_errors: scoreErrors,
    score_error: lastScoreError && now - lastScoreErrorAt < SCORE_ERROR_SHOW_MS ? lastScoreError : null, // recent only
    skipped_ticks: skippedTicks,
    customers: customers.length,
    customers_error: customersError || null,
    scorer_p50: pct(score, 50), scorer_p95: pct(score, 95), scorer_n: score.length,
    feature_serving_p50: pct(serving, 50), feature_serving_p95: pct(serving, 95), feature_serving_n: serving.length,
    produce_p95: pct(produceSamples.map((x) => x.ms), 95),
    // Data freshness: commit_time - event_time per probe, from the streaming online table.
    freshness_p50: pct(fresh, 50), freshness_p95: pct(fresh, 95), freshness_n: fresh.length,
    // Event -> Kafka ack (all in-sync replicas).
    kafka_p50: pct(kafkaAck, 50), kafka_p95: pct(kafkaAck, 95),
    // Event -> the first Feature Serving read that returned it.
    served_p50: pct(served, 50), served_p95: pct(served, 95), served_n: served.length,
    probes_pending: pending.size,
    probes_missing: timed.filter((p) => p.status === 'missing').length,
    poll_error: pollError || null,
  };
}

/** Map and chart aggregates over the in-memory Feature Views windows. */
export function liveView(): ViewCore<Decided> & { landing: LandingProbe[] } {
  const now = Date.now();
  prune(now);
  return { ...aggregateView(decided, now), landing: landingProbes() };
}

/** One timed probe payment: event_time -> Kafka ack -> Lakebase commit -> first Feature Serving read (ms after event_time). */
export interface LandingProbe { key: string; at: number; kafka_ms: number | null; lakebase_ms: number | null; served_ms: number | null; missing: boolean }

/** The newest resolved probes (servable or missing), newest first, for the Live stream landing panel. */
export function landingProbes(n = 8): LandingProbe[] {
  const from = traffic?.measureFrom ?? 0;
  return probes
    .filter((p) => p.sent_at >= from && p.status !== 'pending')
    .slice(-n)
    .reverse()
    .map((p) => ({
      key: p.key, at: p.event_ms, kafka_ms: p.kafka_ms ?? null, lakebase_ms: p.fresh_ms ?? null,
      served_ms: p.served_ms !== undefined ? Math.round(p.served_ms) : null, missing: p.status === 'missing',
    }));
}

export function freshPointsSince(cursor: number) {
  let i = freshLog.length;
  while (i > 0 && freshLog[i - 1].at > cursor) i -= 1;
  return freshLog.slice(i).map(({ id, t, v }) => ({ id, t, v }));
}

// ── keep-warm ────────────────────────────────────────────────────────────────
let lastVisit = 0;
let warmSince = 0; // start of the current unbroken keep-warm stream, 0 while it is not flowing
let lastWarmSend = 0;
let lastWarmRead = 0;
let keepWarmBusy = false;
let keepWarmTimer: NodeJS.Timeout | null = null;

/** Called on every browser API request; keeps the pipeline warm while someone has the app open. */
export function touch(): void {
  lastVisit = Date.now();
}
export const lastVisitAt = () => lastVisit;

async function keepWarm(): Promise<void> {
  const d = deps;
  const now = Date.now();
  if (!d) return;
  if (traffic) {
    if (!warmSince) warmSince = now;
    lastWarmSend = now;
    return;
  }
  if (now - lastVisit > KEEP_WARM_IDLE_MS || d.paused?.()) {
    warmSince = 0;
    return;
  }
  if (keepWarmBusy) return;
  keepWarmBusy = true;
  try {
    if (now - lastWarmRead >= KEEP_WARM_READ_EVERY_MS) {
      lastWarmRead = now;
      void d.lookup([`warm_${uid()}`]).catch(() => undefined);
    }
    await produce([probePayment('warm_')]);
    if (!warmSince) warmSince = Date.now();
    lastWarmSend = Date.now();
  } catch {
    warmSince = 0; // a failed send means the stream is not warm; Start falls back to the full warm-up
  } finally {
    keepWarmBusy = false;
  }
}

function warmupLeftMs(): number {
  const now = Date.now();
  const flowing = warmSince > 0 && now - lastWarmSend < 2_000;
  return flowing ? Math.max(0, warmupMs() - (now - warmSince)) : warmupMs();
}

/** Warm up gate (pipelines.ts): one probe on a fresh key, read back until Feature Serving counts it. */
export async function probeFreshness(timeoutMs = 30_000): Promise<number> {
  const d = deps;
  if (!d) throw new Error('live stream not started');
  const e = probePayment('probe_');
  const sentAt = Date.now();
  await produce([e]);
  while (Date.now() - sentAt < timeoutMs) {
    const { outputs } = await d.lookup([e.customer_id]);
    if (Number(outputs[0]?.[TIMED_FEATURE] ?? 0) >= 1) return Date.now() - sentAt;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`test event not servable after ${timeoutMs / 1000} s`);
}

// ── try a payment ────────────────────────────────────────────────────────────
export const TRY_PROFILES = ['everyday', 'traveler', 'amount_spike', 'account_takeover', 'card_testing'] as const;
export type TryProfile = (typeof TRY_PROFILES)[number];
export interface TriedPayment {
  txn_id: string; amount: number; payment_type: PaymentType; origin: string; dest: string;
  p: number | null; decision: Decision | null; score_ms: number | null; error?: string;
  features: Record<string, number> | null; // what the scorer looked up, read just before scoring
}
export interface TryResult { profile: TryProfile; customer_id: string; payments: TriedPayment[]; total_ms: number }

const CARD_TEST_BURST = 6;
const CARD_TEST_GAP_MS = 300; // lets each test charge reach the Real-Time Mode features before the next is scored

function tryPayments(profile: TryProfile, c: Customer): Payment[] {
  switch (profile) {
    case 'everyday': return [payment(c, 'card_present', typicalAmount('card_present'), c.home_country)];
    case 'traveler': return [payment(c, 'card_present', typicalAmount('card_present'), pick(TRAVEL_DEST.filter((x) => x !== c.home_country)), 'restaurant')];
    case 'amount_spike': return [payment(c, 'ecommerce', cents(TYPICAL.ecommerce.median * 30), c.home_country, 'electronics')];
    case 'account_takeover': return [payment(c, 'wire', cents(6_000 + Math.random() * 6_000), pick(TAKEOVER_DEST))];
    case 'card_testing': {
      const dest = pick(TESTING_MERCHANT);
      return Array.from({ length: CARD_TEST_BURST }, () => payment(c, 'ecommerce', cents(0.5 + Math.random() * 4.5), dest, 'digital_goods'));
    }
  }
}

const numbers = (row: Record<string, unknown> | undefined): Record<string, number> | null => {
  const f: Record<string, number> = {};
  for (const [k, v] of Object.entries(row ?? {})) {
    const n = typeof v === 'number' ? v : typeof v === 'string' && v.trim() !== '' ? Number(v) : NaN;
    if (Number.isFinite(n)) f[k] = n;
  }
  return Object.keys(f).length ? f : null;
};

/** Send one profile's payment(s) for a real customer, the same way live traffic does: read the features, score, then
 *  publish. Card testing sends a short burst, so the velocity features build up between charges. */
export async function tryPayment(profile: TryProfile): Promise<TryResult> {
  const d = deps;
  if (!d) throw new Error('stream module not started');
  await loadCustomers(d);
  const c = customers[Math.floor(Math.random() * customers.length)];
  const t0 = Date.now();
  const out: TriedPayment[] = [];
  const items = tryPayments(profile, c);
  for (const [i, e] of items.entries()) {
    if (i > 0) await new Promise((r) => setTimeout(r, CARD_TEST_GAP_MS));
    const read = await withTimeout(d.lookup([c.customer_id]), FEATURES_TIMEOUT_MS, 'feature lookup').catch(() => null);
    const [scored] = await scoreAll(d, [{ payment: e, scenario: profile === 'everyday' ? 'legit' : profile === 'traveler' ? 'travel' : profile }]);
    const features = numbers(read?.outputs[0]);
    if (features) scored.features = features;
    e.event_time = new Date().toISOString();
    await produce([e]);
    remember(scored);
    out.push({
      txn_id: e.txn_id, amount: e.amount, payment_type: e.payment_type, origin: e.origin_country, dest: e.dest_country,
      p: scored.p, decision: scored.decision, score_ms: scored.score_ms, error: scored.error, features,
    });
  }
  return { profile, customer_id: c.customer_id, payments: out, total_ms: Date.now() - t0 };
}

/** Real customer ids for the Live stream feature panel's default selection. */
export const knownCustomers = () => customers;

export function startStream(d: StreamDeps) {
  deps = d;
  customers = [];
  void loadCustomers(d).catch((e) => console.warn('[stream] customers not loaded yet:', String(e).slice(0, 200)));
  // Probe reads, freshness reads and keep-warm writes.
  setInterval(() => { if (traffic || probes.length) void readFreshness(d); }, 300);
  (function loop() {
    poll().then(() => { pollError = ''; }, (error) => { pollError = String(error).slice(0, 300); })
      .finally(() => setTimeout(loop, pending.size ? 10 : 300));
  })();
  if (!keepWarmTimer) keepWarmTimer = setInterval(() => void keepWarm(), 250);
  // Open the Kafka connection early so the first Start does not pay the TLS + IAM handshake.
  if (!d.produce) void producer(d).catch((e) => console.warn('[kafka] connect deferred:', String(e).slice(0, 200)));
}
