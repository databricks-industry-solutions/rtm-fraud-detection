// ---------------------------------------------------------------------------
// Live payment traffic. The app generates Lakeshore Bank payments (everyday spend plus card testing, account takeover,
// amount spike and travel scenarios), stamps event_time when each one is sent, and writes it to Kafka (Amazon MSK, IAM
// auth through the UC service credential), key = customer_id. The DIY job scores every payment in-stream; diy.ts reads
// the decisions back from Lakebase.
// ---------------------------------------------------------------------------
import { randomUUID } from 'node:crypto';
import { Kafka, type Producer, logLevel, generateAuthTokenFromCredentialsProvider } from './vendor/kafka.js';
import { recordProduced, producedSince } from './ledger.js';
import { pct } from './view.js';
import { decisionFor, type DiyDecision } from './diy.js';

export type Decision = 'APPROVE' | 'STEP_UP' | 'DECLINE';
export type PaymentType = 'card_present' | 'ecommerce' | 'p2p_transfer' | 'wire' | 'ach';
// Scenario that generated a payment. Story only: never sent to Kafka, never a feature.
export type Scenario = 'legit' | 'travel' | 'card_testing' | 'account_takeover' | 'amount_spike';

/** The Kafka event (topic value), exactly contracts/payment_event.schema.json. */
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

export interface StreamDeps {
  host: string;
  getToken: () => Promise<string>; // app service principal
  connection: string; // UC Kafka connection holding bootstrap_servers
  credential: string; // UC service credential for MSK IAM
  topic: string;
  customers: () => Promise<Customer[]>;
  produce?: (events: Payment[]) => Promise<void>; // MOCK mode and tests inject a fake Kafka
}

const SAMPLE_WINDOW_MS = 60_000; // produce-time percentiles and the produced counters
const KAFKA_CONNECT_TIMEOUT_MS = 15_000;
const KAFKA_DIAG = /retr|leader|throttl|timed? ?out|disconnect|reconnect|connecting|refresh|ECONN|ETIMEDOUT|authenticat/i;

let deps: StreamDeps | null = null;
const nowIso = () => new Date().toISOString();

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
    // The topic is created once by the bundle's setup (auto-create is off on the cluster).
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
/** One Kafka message per payment: key = customer_id, so one customer's payments stay ordered on one partition. */
export const kafkaMessages = (events: Payment[]) => events.map((e) => ({ key: e.customer_id, value: JSON.stringify(e) }));

async function produceKafka(d: StreamDeps, events: Payment[]) {
  const p = await producer(d);
  const t0 = Date.now();
  await p.send({ topic: d.topic, acks: -1, messages: kafkaMessages(events) });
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

// ── live state ───────────────────────────────────────────────────────────────
function prune(now = Date.now()) {
  let j = 0;
  while (j < produceSamples.length && produceSamples[j].at < now - SAMPLE_WINDOW_MS) j += 1;
  if (j) produceSamples.splice(0, j);
}

// ── traffic ──────────────────────────────────────────────────────────────────
interface TrafficSession { eps: number; started: number; until: number; timer: NodeJS.Timeout | null; error: string; carry: number; busy: boolean }
let traffic: TrafficSession | null = null;
let skippedTicks = 0;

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

// >>> how:app_send
/** One 250 ms tick: generate this tick's payments, stamp event_time as they are sent, write them to Kafka. */
async function tick(session: TrafficSession) {
  session.carry += session.eps / 4;
  const n = Math.floor(session.carry);
  session.carry -= n;
  const payments = Array.from({ length: n }, () => nextPayment().payment);
  // event_time is when the payment is sent, so the decision and freshness timings start at the send.
  const sentAt = nowIso();
  for (const p of payments) p.event_time = sentAt;
  await produce(payments);
  recordProduced(payments.map((p) => p.txn_id));
}
// <<< how:app_send

// ── try a payment ────────────────────────────────────────────────────────────
export const TRY_PROFILES = ['everyday', 'traveler', 'amount_spike', 'account_takeover', 'card_testing'] as const;
export type TryProfile = (typeof TRY_PROFILES)[number];
export interface TryResult {
  profile: TryProfile; customer_id: string; total_ms: number;
  payments: { txn_id: string; amount: number; payment_type: PaymentType; origin: string; dest: string; decision: DiyDecision | null }[];
}

const CARD_TEST_BURST = 6;
const CARD_TEST_GAP_MS = 300; // lets the job fold each test charge into the customer's state before the next
const TRY_WAIT_MS = 15_000; // how long to wait for the job's decision to land in Lakebase
const TRY_POLL_MS = 100;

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

/** Publish one profile's payment(s) for a real customer, then wait for the DIY job's decisions to land in Lakebase. */
export async function tryPayment(profile: TryProfile): Promise<TryResult> {
  const d = deps;
  if (!d) throw new Error('stream module not started');
  await loadCustomers(d);
  const c = customers[Math.floor(Math.random() * customers.length)];
  const t0 = Date.now();
  const sent = tryPayments(profile, c);
  for (const [i, p] of sent.entries()) {
    if (i > 0) await new Promise((r) => setTimeout(r, CARD_TEST_GAP_MS));
    p.event_time = nowIso();
    await produce([p]);
    recordProduced([p.txn_id]);
  }
  const until = Date.now() + TRY_WAIT_MS;
  while (Date.now() < until && !sent.every((p) => decisionFor(p.txn_id))) await new Promise((r) => setTimeout(r, TRY_POLL_MS));
  return {
    profile, customer_id: c.customer_id, total_ms: Date.now() - t0,
    payments: sent.map((p) => ({ txn_id: p.txn_id, amount: p.amount, payment_type: p.payment_type, origin: p.origin_country, dest: p.dest_country, decision: decisionFor(p.txn_id) ?? null })),
  };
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
  if (!d.produce) await withTimeout(producer(d), KAFKA_CONNECT_TIMEOUT_MS, 'Connecting to Kafka');
  bursts = [];
  skippedTicks = 0;
  const now = Date.now();
  const session: TrafficSession = { eps, started: now, until: now + seconds * 1000, timer: null, error: '', carry: 0, busy: false };
  session.timer = setInterval(() => {
    if (traffic !== session) return;
    if (Date.now() > session.until) {
      stopTraffic();
      return;
    }
    // A slow Kafka send must not pile up overlapping ticks; the skipped share shows in the counters.
    if (session.busy) {
      skippedTicks += 1;
      return;
    }
    session.busy = true;
    tick(session)
      .then(() => { if (traffic === session) session.error = ''; })
      .catch((error) => { if (traffic === session) session.error = String(error).slice(0, 300); })
      .finally(() => { session.busy = false; });
  }, 250);
  traffic = session;
}

export function stopTraffic(): void {
  if (traffic?.timer) clearInterval(traffic.timer);
  traffic = null;
}

export function trafficState() {
  return traffic
    ? {
        running: true,
        eps: traffic.eps,
        ends_in_s: Math.max(0, Math.round((traffic.until - Date.now()) / 1000)),
        error: traffic.error || null,
      }
    : { running: false };
}

/** Counters for /api/live: payments written to Kafka by this app, and the time each Kafka send took. */
export function stats() {
  const now = Date.now();
  prune(now);
  return {
    produced_60s: producedSince(now - 60_000),
    produced_per_s: producedSince(now - 10_000) / 10,
    produce_p95: pct(produceSamples.map((s) => s.ms), 95),
    skipped_ticks: skippedTicks,
    customers: customers.length,
    customers_error: customersError || null,
  };
}

/** Real customer ids for the Live stream's customer panel default selection. */
export const knownCustomers = () => customers;

export function startStream(d: StreamDeps) {
  deps = d;
  customers = [];
  void loadCustomers(d).catch((e) => console.warn('[stream] customers not loaded yet:', String(e).slice(0, 200)));
  // Open the Kafka connection early so the first Start does not pay the TLS + IAM handshake.
  if (!d.produce) void producer(d).catch((e) => console.warn('[kafka] connect deferred:', String(e).slice(0, 200)));
}
