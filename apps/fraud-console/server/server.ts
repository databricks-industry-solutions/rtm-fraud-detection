import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { Application } from 'express';
import { createApp, analytics, server } from '@databricks/appkit';
import { freshnessRows, pingLakebase, pipelineTimesError, startPipelineTimes, warmPipelineTimes } from './pipelineTimes.js';
import {
  cursorNow, freshPointsSince, knownCustomers, lastRunSnapshot, lastVisitAt, liveView, probeFreshness, recordServing,
  recentDecisions, startStream, startTraffic, stats, stopTraffic, touch, trafficState, VISIT_WINDOW_MS,
  type Customer, type Payment, type ScoreResult,
} from './stream.js';
import { parseScores } from './scores.js';
import { autoOffStatus, pipelineStatus, startPipelines, turnOff, warmUp } from './pipelines.js';
import { catchUpBatch, holdPaused, isPaused, pause, powerReady, powerStatus, resume, startPower } from './power.js';
import { mockApi, mockCustomers, mockDiyFeed, mockFreshness, mockJobApi, mockLookup, mockProduce, mockScore } from './mock.js';
import { customerState, diyError, diyStats, diyStatus, diyView, startDiy, windowRows } from './diy.js';
import { diyJobActionError, diyJobState, diyPipelineStatus, refreshDiyJob, startDiyJob, turnOffDiyJob, warmDiyJob } from './diyJob.js';
import { compareView } from './compare.js';

// ---------------------------------------------------------------------------
// Lakeshore Bank fraud console server. The app generates payments, scores each one on the route-optimized
// real-time scorer, writes it to Kafka, and reports what happened (map, live stream, freshness) to the browser.
// Two decision paths read the same payments. DIY (default): a Spark Real-Time Mode job scores each payment in-stream
// and writes decisions to Lakebase, which the app reads back (diy.ts); the app can warm up or turn off that job
// (diyJob.ts). Feature Views (FV_ENABLED=true): the app also scores each payment on the route-optimized real-time
// scorer and times the Feature Views pipelines and online store (stream.ts, pipelines.ts, power.ts).
// MOCK=1 replaces every workspace call with the in-memory simulation in mock.ts.
// ---------------------------------------------------------------------------

const MOCK = process.env.MOCK === '1';
// Databricks Apps injects DATABRICKS_HOST as a bare hostname (no scheme); local .env has the full https:// URL.
const HOST = (() => {
  let h = (process.env.DATABRICKS_HOST ?? '').trim().replace(/\/+$/, '');
  if (h && !/^https?:\/\//i.test(h)) h = `https://${h}`;
  return h;
})();
const WAREHOUSE_ID = process.env.DATABRICKS_WAREHOUSE_ID ?? '';
const CATALOG = process.env.CATALOG ?? 'fins_industry_solutions';
const SCHEMA = process.env.SCHEMA ?? 'fraud';
// Part 2 scorer (batch + streaming + CustomUDF features): the request carries customer_id plus the payment's
// request-time fields; the endpoint looks up the customer's features in the Lakebase online store by key.
const SCORER_ENDPOINT = process.env.SCORER_ENDPOINT ?? 'fraud-scorer-realtime';
// Feature Serving endpoint over the fraud_customer_features FeatureSpec: batch + streaming stored features for one
// customer_id. Used for the Live stream feature panel and to time event -> servable.
const FEATURE_ENDPOINT = process.env.FEATURE_ENDPOINT ?? 'fraud-customer-features';
const KAFKA_CONNECTION = process.env.KAFKA_CONNECTION ?? 'msk_kafka';
const KAFKA_CREDENTIAL = process.env.KAFKA_CREDENTIAL ?? 'msk_kafka';
const KAFKA_TOPIC = process.env.KAFKA_TOPIC ?? 'fins-payment-events';
// Workspace folder holding this bundle's files, for the "Open in workspace" links on How it works.
const FILES_PATH = (process.env.FILES_PATH ?? '').replace(/\/+$/, '');
// Feature Views add-on. Off by default: payments are generated and produced, never scored, and the probe and
// keep-warm machinery stays off. On: the scorer, probes, pipelines and the FV online store run as before.
const FV_ENABLED = (process.env.FV_ENABLED ?? 'false').trim().toLowerCase() === 'true';
const MODE = FV_ENABLED ? 'diy+fv' : 'diy';
// Lakebase compute of the Feature Views online store (fraudfv), for the streaming online table's own commit
// timestamps. Only in FV mode: the DIY track never touches this compute.
const LAKEBASE_ENDPOINT = MOCK || !FV_ENABLED ? '' : process.env.LAKEBASE_ENDPOINT ?? '';
// DIY track: the Lakebase project the DIY job writes decisions to (a separate autoscaling project, scale to zero).
const DIY_LAKEBASE_ENDPOINT = (process.env.DIY_LAKEBASE_ENDPOINT ?? '').trim();
const DIY_ON = MOCK || !!DIY_LAKEBASE_ENDPOINT;
const DIY_DATABASE = process.env.DIY_DATABASE ?? 'databricks_postgres';
const DIY_PG_SCHEMA = process.env.DIY_PG_SCHEMA ?? 'rtm_diy';
// The long-running DIY decision job. Warm up starts a run, Turn off cancels the active runs.
const DIY_JOB = MOCK ? ((process.env.DIY_JOB_ID ?? '').trim() || 'mock-diy-job') : (process.env.DIY_JOB_ID ?? '').trim();
// The DIY poller reads Lakebase only while someone has used the app this recently, so the project can scale to zero.
const DIY_WATCH_MS = 2 * 60_000;
// Turn the live demo off after this many minutes with no user action (0 = never). Polling does not count.
const AUTO_OFF_IDLE_MIN = Number(process.env.AUTO_OFF_IDLE_MIN ?? 20);
const PAUSED_ERROR = 'The demo is paused. Press Warm up pipelines on the Live stream tab, then try again.';
const DIY_OFF_ERROR = 'The DIY decision job is off. Press Warm up pipelines on the Live stream tab first.';

// The registered Stream and its Real-Time Mode streaming features (spec: Part 2, entity customer_id).
const STREAM_NAME = 'payment_events_stream';
const STREAMING_FEATURES = [
  'customer_txn_count_5m', 'customer_amount_sum_10m', 'customer_avg_amount_30d', 'customer_stddev_amount_30d', 'customer_txn_count_30d',
];
const BATCH_FEATURES = ['customer_txn_count_90d', 'customer_avg_amount_90d', 'customer_distinct_dest_countries_30d', 'customer_fraud_reports_90d'];
const fullName = (f: string) => `${CATALOG}.${SCHEMA}.${f}`;
const FQ = `\`${CATALOG}\`.\`${SCHEMA}\``;
// Requests in flight per endpoint; each request carries one row, so each latency sample is one payment or one key.
const SCORE_PARALLEL = 8;
const FEATURE_READ_PARALLEL = 4;

let lastActivityAt = Date.now(); // a restart mid-demo gets the full idle window

interface SqlResp {
  statement_id?: string;
  status?: { state?: string; error?: unknown };
  manifest?: { schema?: { columns?: { name: string }[] } };
  result?: { data_array?: (string | null)[][]; next_chunk_internal_link?: string };
}

let cachedToken: { token: string; exp: number } | null = null;

async function getToken(): Promise<string> {
  if (process.env.DATABRICKS_TOKEN) return process.env.DATABRICKS_TOKEN;
  const now = Date.now();
  if (cachedToken && cachedToken.exp > now + 60_000) return cachedToken.token;
  const id = process.env.DATABRICKS_CLIENT_ID;
  const secret = process.env.DATABRICKS_CLIENT_SECRET;
  if (id && secret) {
    // Deployed app / SP: OAuth client-credentials.
    const basic = Buffer.from(`${id}:${secret}`).toString('base64');
    const r = await fetch(`${HOST}/oidc/v1/token`, {
      method: 'POST',
      headers: { Authorization: `Basic ${basic}`, 'Content-Type': 'application/x-www-form-urlencoded' },
      body: 'grant_type=client_credentials&scope=all-apis',
    });
    if (!r.ok) throw new Error(`token mint failed: ${r.status} ${await r.text()}`);
    const j = (await r.json()) as { access_token: string; expires_in: number };
    cachedToken = { token: j.access_token, exp: now + j.expires_in * 1000 };
    return j.access_token;
  }
  // Local-dev fallback: a short-lived OAuth token from the Databricks CLI profile (DATABRICKS_CONFIG_PROFILE).
  try {
    const { execFileSync } = await import('node:child_process');
    const args = ['auth', 'token'];
    const profile = process.env.DATABRICKS_CONFIG_PROFILE;
    if (profile) args.push('-p', profile);
    const out = execFileSync('databricks', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
    const j = JSON.parse(out) as { access_token: string; expiry?: string };
    const exp = j.expiry ? Date.parse(j.expiry) : now + 50 * 60_000;
    cachedToken = { token: j.access_token, exp };
    return j.access_token;
  } catch (e) {
    throw new Error(
      'No DATABRICKS_TOKEN, no client credentials, and CLI token mint failed. ' +
        'For local dev set DATABRICKS_CONFIG_PROFILE to a logged-in profile, or run with MOCK=1. ' + String(e),
    );
  }
}

// Submit one statement to the SQL warehouse, poll to completion, return parsed row objects.
async function queryRows(statement: string, token: string): Promise<Record<string, unknown>[]> {
  const auth = { Authorization: `Bearer ${token}` };
  const res = await fetch(`${HOST}/api/2.0/sql/statements/`, {
    method: 'POST',
    headers: { ...auth, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      warehouse_id: WAREHOUSE_ID, statement, wait_timeout: '30s',
      on_wait_timeout: 'CANCEL', format: 'JSON_ARRAY', disposition: 'INLINE',
    }),
  });
  if (!res.ok) throw new Error(`SQL ${res.status}: ${await res.text()}`);
  let data = (await res.json()) as SqlResp;
  let guard = 0;
  while (data.status?.state && ['PENDING', 'RUNNING'].includes(data.status.state) && guard < 30) {
    guard += 1;
    await new Promise((r) => setTimeout(r, 500));
    const p = await fetch(`${HOST}/api/2.0/sql/statements/${data.statement_id}`, { headers: auth });
    data = (await p.json()) as SqlResp;
  }
  if (data.status?.state !== 'SUCCEEDED') {
    throw new Error(`SQL ${data.status?.state ?? 'FAILED'}: ${JSON.stringify(data.status?.error ?? {})}`);
  }
  const cols = (data.manifest?.schema?.columns ?? []).map((c) => c.name);
  const rows = [...(data.result?.data_array ?? [])];
  // Large INLINE results arrive in chunks; follow next_chunk_internal_link for the rest.
  let link = data.result?.next_chunk_internal_link;
  while (link) {
    const c = await fetch(`${HOST}${link}`, { headers: auth });
    if (!c.ok) throw new Error(`SQL chunk ${c.status}: ${await c.text()}`);
    const chunk = (await c.json()) as NonNullable<SqlResp['result']>;
    rows.push(...(chunk.data_array ?? []));
    link = chunk.next_chunk_internal_link;
  }
  return rows.map((row) => Object.fromEntries(cols.map((c, i) => [c, row[i]])));
}

// Route-optimized endpoints only accept an OAuth token DOWNSCOPED to the endpoint (query_inference_endpoint),
// minted by a query service principal with client_credentials + authorization_details. The app's own SP cannot
// use that flow, so QUERY_SP_CLIENT_ID/SECRET come from the secret scope. Tokens are cached per endpoint id until
// they expire; the endpoint id and data-plane URL are not (they change when an endpoint is recreated).
const queryTokens = new Map<string, { token: string; exp: number }>();
// >>> how:app_query
async function mintQueryToken(endpointId: string): Promise<string> {
  const now = Date.now();
  const hit = queryTokens.get(endpointId);
  if (hit && hit.exp > now + 60_000) return hit.token;
  const id = process.env.QUERY_SP_CLIENT_ID;
  const secret = process.env.QUERY_SP_CLIENT_SECRET;
  if (!id || !secret) throw new Error('Route-optimized query needs a query service principal with CAN_QUERY on the endpoint: set QUERY_SP_CLIENT_ID/QUERY_SP_CLIENT_SECRET.');
  const authz = JSON.stringify([{
    type: 'workspace_permission', object_type: 'serving-endpoints',
    object_path: `/serving-endpoints/${endpointId}`, actions: ['query_inference_endpoint'],
  }]);
  const r = await fetch(`${HOST}/oidc/v1/token`, {
    method: 'POST',
    headers: { Authorization: `Basic ${Buffer.from(`${id}:${secret}`).toString('base64')}`, 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({ grant_type: 'client_credentials', scope: 'all-apis', authorization_details: authz }),
  });
  if (!r.ok) throw new Error(`downscoped token mint failed: ${r.status} ${(await r.text()).slice(0, 300)}`);
  const j = (await r.json()) as { access_token: string; expires_in?: number };
  queryTokens.set(endpointId, { token: j.access_token, exp: now + (j.expires_in ?? 3600) * 1000 });
  return j.access_token;
}

interface EndpointInfo { url: string; id: string }
// One serving_endpoints.get() per use: the data-plane URL comes from data_plane_info.query_info, never from config.
async function getEndpoint(name: string): Promise<EndpointInfo> {
  const r = await fetch(`${HOST}/api/2.0/serving-endpoints/${name}`, { headers: { Authorization: `Bearer ${await getToken()}` } });
  if (!r.ok) throw new Error(`get endpoint ${name} failed: ${r.status} ${(await r.text()).slice(0, 200)}`);
  const d = (await r.json()) as { id?: string; route_optimized?: boolean; data_plane_info?: { query_info?: { endpoint_url?: string } } };
  const url = d.data_plane_info?.query_info?.endpoint_url;
  if (!url || !d.id) throw new Error(`endpoint ${name} is not route-optimized (no data-plane query URL).`);
  return { url, id: d.id };
}
// <<< how:app_query

// POST one request to the data-plane URL. Token mint and endpoint lookup happen BEFORE the timer, so latencyMs is
// only the data-plane round trip. A 401/403 re-mints once; a transient Lakebase connection error retries.
async function queryEndpoint(name: string, records: Record<string, unknown>[], ep: EndpointInfo) {
  const body = JSON.stringify({ dataframe_records: records });
  const post = (t: string) => fetch(ep.url, { method: 'POST', headers: { Authorization: `Bearer ${t}`, 'Content-Type': 'application/json' }, body });
  let token = await mintQueryToken(ep.id);
  let t0 = Date.now();
  let r = await post(token);
  if (r.status === 401 || r.status === 403) {
    queryTokens.delete(ep.id);
    token = await mintQueryToken(ep.id);
    t0 = Date.now();
    r = await post(token);
  }
  // After an idle period the endpoint's feature-lookup client can reuse Lakebase connections the server already
  // closed. Each pooled connection fails once, then reconnects: retry only that error, up to 4 times.
  for (let attempt = 0; r.status === 400 && attempt < 4; attempt += 1) {
    const text = await r.clone().text();
    if (!/SSL error|SSL connection has been closed|connection is lost|server closed the connection/i.test(text)) break;
    console.warn(`[${name}] transient lookup connection error, retrying (${attempt + 1}/4)`);
    await new Promise((done) => setTimeout(done, 100 * (attempt + 1)));
    t0 = Date.now();
    r = await post(token);
  }
  const t1 = Date.now();
  if (!r.ok) throw new Error(`${name} query failed: ${r.status} ${(await r.text()).slice(0, 300)}`);
  return { json: (await r.json()) as Record<string, unknown>, latencyMs: t1 - t0, readAt: (t0 + t1) / 2 };
}

// Every use resolves the endpoint with its own get(), but the next use's get() starts while this one runs, so the
// control-plane call does not sit between data-plane requests. One "use" = one traffic tick or one Feature Serving poll.
const nextEndpoint = new Map<string, Promise<EndpointInfo>>();
async function useEndpoint(name: string): Promise<EndpointInfo> {
  const pre = nextEndpoint.get(name) ?? getEndpoint(name);
  const ahead = getEndpoint(name);
  ahead.catch(() => undefined);
  nextEndpoint.set(name, ahead);
  return pre.catch(() => getEndpoint(name));
}

async function inParallel<T, R>(items: T[], width: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out = new Array<R>(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(width, items.length) }, async () => {
    while (next < items.length) {
      const i = next++;
      out[i] = await fn(items[i]);
    }
  }));
  return out;
}

const str = (v: unknown) => (typeof v === 'string' ? v : typeof v === 'number' ? String(v) : '');
const num = (v: unknown) => (v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? null : Number(v));

// >>> how:app_score_request
/** Score one tick's payments: one scorer request per payment, the request-time fields only. */
async function scorePayments(payments: Payment[]): Promise<ScoreResult[]> {
  if (MOCK) return Promise.all(payments.map((p) => mockScore(p)));
  const ep = await useEndpoint(SCORER_ENDPOINT);
  return inParallel(payments, SCORE_PARALLEL, async (p): Promise<ScoreResult> => {
    try {
      const { json, latencyMs } = await queryEndpoint(SCORER_ENDPOINT, [{
        customer_id: p.customer_id, amount: p.amount, payment_type: p.payment_type,
        origin_country: p.origin_country, dest_country: p.dest_country,
      }], ep);
      return { ...parseScores(json, 1)[0], latencyMs };
    } catch (e) {
      return { error: String(e).slice(0, 300) };
    }
  });
}
// <<< how:app_score_request

/** Feature Serving: one row per customer_id, aligned with the input. */
async function lookupFeatures(customerIds: string[]) {
  if (MOCK) return mockLookup(customerIds);
  const ep = await useEndpoint(FEATURE_ENDPOINT);
  const reads = await inParallel(customerIds, FEATURE_READ_PARALLEL, (customer_id) => queryEndpoint(FEATURE_ENDPOINT, [{ customer_id }], ep));
  const outputs = reads.map(({ json }) => ((Array.isArray(json.outputs) ? json.outputs : Array.isArray(json.predictions) ? json.predictions : [])[0] ?? {}) as Record<string, unknown>);
  return { outputs, latencyMs: Math.max(0, ...reads.map((r) => r.latencyMs)), callsMs: reads.map((r) => r.latencyMs), readAt: Math.max(0, ...reads.map((r) => r.readAt)) };
}

// Real customers for the generator: one small warehouse query at startup, cached for the life of the process.
// The newest account per customer gives the event its account_id; without the accounts table, customers alone.
// Every customer, so live legit traffic stays as sparse per customer as the training history (about 0.4 payments
// per customer per day). A 3,000-customer pool at 25 payments/s gave each customer a payment every 2 minutes,
// which the velocity features read as card testing and declined most legit payments.
const CUSTOMER_POOL = 100_000;
let customersCache: Promise<Customer[]> | null = null;
function loadCustomers(): Promise<Customer[]> {
  if (MOCK) return mockCustomers();
  customersCache ??= (async () => {
    const token = await getToken();
    const toCustomers = (rows: Record<string, unknown>[]) => rows.map((r) => ({
      customer_id: str(r.customer_id), home_country: (str(r.home_country) || 'US').toUpperCase(),
      account_id: str(r.account_id) || undefined,
    }));
    try {
      return toCustomers(await queryRows(
        `SELECT c.customer_id, c.home_country, max_by(a.account_id, a.opened_at) AS account_id
         FROM ${FQ}.customers c LEFT JOIN ${FQ}.accounts a ON a.customer_id = c.customer_id
         GROUP BY c.customer_id, c.home_country ORDER BY xxhash64(c.customer_id) LIMIT ${CUSTOMER_POOL}`, token));
    } catch (e) {
      console.warn('[customers] accounts join failed, reading customers only:', String(e).slice(0, 200));
      return toCustomers(await queryRows(`SELECT customer_id, home_country FROM ${FQ}.customers ORDER BY xxhash64(customer_id) LIMIT ${CUSTOMER_POOL}`, token));
    }
  })();
  customersCache.catch(() => { customersCache = null; }); // retry on the next Start
  return customersCache;
}

// Keep both endpoints warm while people use the app: one call to each at boot, on the first visit after a quiet spell,
// and every 3 minutes while someone has visited in the last 30 minutes. Both keep scale-to-zero on. Feature Views only.
const KEEP_WARM_MS = 3 * 60_000;
const servingWarm: { status: 'WARMING' | 'READY' | 'ERROR'; at: number | null; error: string | null } = { status: 'WARMING', at: null, error: null };
let warming: Promise<void> | null = null;
function warmServing(): Promise<void> {
  if (warming) return warming;
  servingWarm.status = 'WARMING';
  warming = (async () => {
    const [c] = await loadCustomers().catch(() => [] as Customer[]);
    const probe: Payment = {
      txn_id: 'txn_warmup', customer_id: c?.customer_id ?? 'warm_0', account_id: c?.account_id ?? 'acct_warm', event_time: new Date().toISOString(),
      amount: 25, payment_type: 'card_present', merchant_category: 'grocery', origin_country: c?.home_country ?? 'US', dest_country: c?.home_country ?? 'US',
    };
    const [scored] = await scorePayments([probe]);
    if (scored && 'error' in scored) throw new Error(scored.error);
    await lookupFeatures([probe.customer_id]);
  })().then(() => {
    servingWarm.status = 'READY';
    servingWarm.at = Date.now();
    servingWarm.error = null;
  }).catch((error) => {
    servingWarm.status = 'ERROR';
    servingWarm.error = String(error).slice(0, 300);
    throw error;
  }).finally(() => { warming = null; });
  return warming;
}
async function warmServingRetry(tries = 4) {
  for (let i = 1; ; i += 1) {
    try {
      return await warmServing();
    } catch (e) {
      if (i >= tries) throw e;
      await new Promise((r) => setTimeout(r, 5_000));
    }
  }
}

/** Every /api route. Registered on AppKit's Express server, or on a plain one in MOCK mode. */
function routes(app: Application) {
  // Any browser request marks the app as in use, which keeps the live pipeline warm (stream.ts keepWarm).
  app.use('/api', (req, _res, next) => {
    const quiet = Date.now() - lastVisitAt() > VISIT_WINDOW_MS;
    touch();
    // Only actions count toward auto-off (Warm up, traffic, the browser's activity heartbeat). Polling is GET.
    if (req.method !== 'GET') lastActivityAt = Date.now();
    if (FV_ENABLED && quiet && !isPaused()) void warmServing().catch(() => undefined);
    next();
  });
  app.post('/api/activity', (_req, res) => {
    res.json(autoOffStatus());
  });
  app.get('/api/auto-off', (_req, res) => {
    res.json(autoOffStatus());
  });

  app.get('/api/config', (_req, res) => {
    res.json({
      catalog: CATALOG, schema: SCHEMA, scorer_endpoint: SCORER_ENDPOINT, feature_endpoint: FEATURE_ENDPOINT,
      kafka_topic: KAFKA_TOPIC, online_store: LAKEBASE_ENDPOINT.split('/')[1] ?? null, mock: MOCK,
      workspace_host: HOST, files_path: FILES_PATH,
      mode: MODE, fv_enabled: FV_ENABLED,
      diy: { endpoint: DIY_LAKEBASE_ENDPOINT || null, database: DIY_DATABASE, schema: DIY_PG_SCHEMA, job_id: DIY_JOB || null },
    });
  });

  // Map + Live stream: decisions, aggregates, latency and freshness. `cursor` is the value returned by the
  // previous call; fresh_points carries every freshness point resolved since then, so none is lost between polls.
  app.get('/api/live', (req, res) => {
    const cursor = Number(req.query.cursor ?? 0);
    const traffic = trafficState();
    const now = Date.now();
    res.json({
      server_ms: now, cursor: cursorNow(), mock: MOCK, mode: MODE,
      stats: stats(), traffic, ...liveView(),
      fresh_points: freshPointsSince(cursor),
      last_run: traffic.running && !traffic.warming_up ? null : lastRunSnapshot(),
      // DIY-only: the DIY job in the pipelines shape. With Feature Views: the Feature Views pipelines.
      pipelines: FV_ENABLED ? pipelineStatus() : diyPipelineStatus(),
      serving: { status: servingWarm.status, at: servingWarm.at, error: servingWarm.error },
      power: LAKEBASE_ENDPOINT ? powerStatus() : undefined,
      pipeline_times_error: LAKEBASE_ENDPOINT ? pipelineTimesError() : null,
      sample_customers: knownCustomers().slice(0, 12).map((c) => c.customer_id),
      diy: diyLive(now),
    });
  });

  // The selected customer's stored features through the Feature Serving endpoint (batch + streaming).
  app.get('/api/features', async (req, res) => {
    if (!FV_ENABLED) {
      res.status(404).json({ error: 'Feature Views are off (FV_ENABLED=false).' });
      return;
    }
    const customerId = typeof req.query.customer_id === 'string' ? req.query.customer_id : '';
    if (!/^[A-Za-z0-9_.:-]{1,64}$/.test(customerId)) {
      res.status(400).json({ error: 'customer_id required' });
      return;
    }
    if (isPaused()) {
      res.status(409).json({ error: PAUSED_ERROR, paused: true });
      return;
    }
    try {
      const { outputs, latencyMs } = await lookupFeatures([customerId]);
      recordServing(latencyMs);
      const row = outputs[0] ?? {};
      const pickNum = (names: string[]) => Object.fromEntries(names.map((f) => [f, num(row[f])]));
      res.json({ customer_id: customerId, streaming: pickNum(STREAMING_FEATURES), batch: pickNum(BATCH_FEATURES), latency_ms: latencyMs, read_at: Date.now(), endpoint: FEATURE_ENDPOINT });
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });

  // Warm up / turn off. DIY-only: the DIY job alone. With Feature Views: the Feature Views pipelines (pipelines.ts,
  // power.ts), and the DIY job too when DIY_JOB_ID is set. The DIY Lakebase is never paused here.
  app.post('/api/pipelines', async (_req, res) => {
    if (!FV_ENABLED) {
      if (!DIY_JOB) {
        res.status(400).json({ error: 'DIY_JOB_ID is not set: start the DIY decision job outside this app.' });
        return;
      }
      try {
        await warmDiyJob();
        await refreshDiyJob(true);
        res.json(diyPipelineStatus());
      } catch (e) {
        diyJobActionError(e);
        res.status(502).json({ error: String(e).slice(0, 300) });
      }
      return;
    }
    if (!LAKEBASE_ENDPOINT) void warmServing().catch(() => undefined);
    if (DIY_JOB) await warmDiyJob().catch(diyJobActionError);
    try {
      res.json(await warmUp());
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
  app.delete('/api/pipelines', async (_req, res) => {
    stopTraffic(); // traffic has nothing to measure once the pipelines stop
    if (!FV_ENABLED) {
      try {
        if (DIY_JOB) await turnOffDiyJob();
        res.json(diyPipelineStatus());
      } catch (e) {
        diyJobActionError(e);
        res.status(502).json({ error: String(e).slice(0, 300) });
      }
      return;
    }
    holdPaused();
    if (DIY_JOB) await turnOffDiyJob().catch(diyJobActionError);
    try {
      res.json(await turnOff());
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
  app.get('/api/traffic', (_req, res) => {
    res.json(trafficState());
  });
  app.post('/api/traffic', async (req, res) => {
    const b = (req.body ?? {}) as { eps?: number; seconds?: number };
    // Feature Views gate on the FV pipelines. DIY-only gates on the DIY job, and only when DIY_JOB_ID is set.
    if (!FV_ENABLED && DIY_JOB) await refreshDiyJob();
    const phase = FV_ENABLED ? pipelineStatus().phase : DIY_JOB ? diyPipelineStatus().phase : 'ready';
    if (phase === 'off' || phase === 'stopping') {
      res.status(409).json({ error: FV_ENABLED
        ? 'The live pipelines are off. Press Warm up on the Live stream tab first. Warming up takes about 3 minutes.'
        : DIY_OFF_ERROR });
      return;
    }
    try {
      await startTraffic(Math.min(200, Math.max(1, Number(b.eps ?? 25))), Math.min(1800, Math.max(10, Number(b.seconds ?? 600))));
      res.json(trafficState());
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
  app.delete('/api/traffic', (_req, res) => {
    stopTraffic();
    res.json(trafficState());
  });

  // DIY vs Feature Views: the payments both paths decided, side by side (Feature Views only).
  app.get('/api/compare', (_req, res) => {
    if (!FV_ENABLED) {
      res.status(404).json({ error: 'Feature Views are off (FV_ENABLED=false): nothing to compare.' });
      return;
    }
    res.json({ ...compareView({ fv: recentDecisions(), diy: windowRows(), fvStats: stats(), diyStats: diyStats() }), mode: MODE });
  });

  // One customer's DIY state: customer_state in Lakebase, plus this customer's decisions in the window.
  app.get('/api/diy/customer', async (req, res) => {
    const customerId = typeof req.query.customer_id === 'string' ? req.query.customer_id : '';
    if (!/^[A-Za-z0-9_.:-]{1,64}$/.test(customerId)) {
      res.status(400).json({ error: 'customer_id required' });
      return;
    }
    try {
      const out = await customerState(customerId);
      const recent = windowRows().filter((r) => r.customer_id === customerId).slice(-20).reverse();
      res.json({ customer_id: customerId, ...out, recent });
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
}

/** The DIY section of /api/live: status, the job, the window's map and feed, and its counters. */
function diyLive(now: number) {
  const st = diyStatus();
  return {
    enabled: DIY_ON,
    ...st,
    status: DIY_ON ? st.status : 'off',
    detail: DIY_ON ? st.detail : 'DIY_LAKEBASE_ENDPOINT is not set: the DIY decisions are not read.',
    error: diyError(),
    job: DIY_JOB ? diyJobState() : null,
    view: diyView(now),
    stats: diyStats(now),
  };
}

/** Warm calls, pipelines, power, the DIY reader and the payment stream. */
function startBackground() {
  // Feature Views only: warm both endpoints on boot (async, so the app accepts requests at once). Skipped while paused.
  if (FV_ENABLED) {
    void (async () => {
      if (LAKEBASE_ENDPOINT) await powerReady();
      if (isPaused()) {
        console.log('[warmup] demo paused (Lakebase disabled): endpoints stay cold until Warm up');
        return;
      }
      await warmServing().then(() => console.log('[warmup] scorer and feature endpoints warm'))
        .catch((e) => console.warn('[warmup] endpoints not warm yet:', String(e).slice(0, 200)));
    })();
    setInterval(() => {
      if (isPaused() || Date.now() - lastVisitAt() > VISIT_WINDOW_MS) return;
      void warmServing().catch((e) => console.warn('[warmup] keep-warm call failed:', String(e).slice(0, 200)));
    }, KEEP_WARM_MS);
  }

  // Workspace REST calls as the app service principal (simulated in MOCK mode).
  const spApi = MOCK ? mockApi : async <T,>(method: string, path: string, body?: unknown) => {
    const r = await fetch(`${HOST}${path}`, {
      method,
      headers: { Authorization: `Bearer ${await getToken()}`, 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (!r.ok) throw new Error(`${method} ${path.split('?')[0]} ${r.status}: ${(await r.text()).slice(0, 200)}`);
    const text = await r.text();
    return (text ? JSON.parse(text) : {}) as T;
  };
  if (LAKEBASE_ENDPOINT) {
    startPipelineTimes({ api: spApi, endpoint: LAKEBASE_ENDPOINT, catalog: CATALOG, schema: SCHEMA, feature: 'customer_txn_count_5m' });
    void startPower({ api: spApi, endpoint: LAKEBASE_ENDPOINT, wake: pingLakebase, features: STREAMING_FEATURES.map(fullName) })
      .then(() => { if (!isPaused()) void warmPipelineTimes(); });
    // Keep one Lakebase connection open while people use the app; with nobody visiting, or paused, let it close.
    setInterval(() => { if (!isPaused() && Date.now() - lastVisitAt() < VISIT_WINDOW_MS) void warmPipelineTimes(); }, 30_000);
  }
  if (FV_ENABLED) {
    startPipelines({
      api: spApi,
      stream: fullName(STREAM_NAME),
      features: STREAMING_FEATURES.map(fullName),
      probe: () => probeFreshness(),
      ...(LAKEBASE_ENDPOINT ? {
        // Lakebase first; the batch catch-up waits until the Real-Time Mode pipelines have settled (afterReady).
        prepare: async () => {
          await resume();
          void warmServingRetry().catch((e) => console.warn('[warmup] endpoints did not warm:', String(e).slice(0, 200)));
        },
        whenStopped: pause,
        afterReady: catchUpBatch,
      } : {}),
      ...(AUTO_OFF_IDLE_MIN > 0 ? {
        autoOff: {
          idleMs: AUTO_OFF_IDLE_MIN * 60_000,
          lastActivity: () => lastActivityAt,
          busy: () => trafficState().running,
          before: () => { stopTraffic(); if (LAKEBASE_ENDPOINT) holdPaused(); },
        },
      } : {}),
    });
  }

  // DIY: the decision table in Lakebase (read while watched), and the decision job's runs (Warm up / Turn off).
  if (DIY_ON) {
    startDiy({
      api: spApi, endpoint: DIY_LAKEBASE_ENDPOINT || 'mock', database: DIY_DATABASE, schema: DIY_PG_SCHEMA,
      watched: () => Date.now() - lastVisitAt() < DIY_WATCH_MS, mock: MOCK,
    });
  }
  if (DIY_JOB) startDiyJob({ api: MOCK ? mockJobApi : spApi, jobId: DIY_JOB });

  startStream({
    host: HOST, getToken, connection: KAFKA_CONNECTION, credential: KAFKA_CREDENTIAL, topic: KAFKA_TOPIC,
    fv: FV_ENABLED,
    score: scorePayments,
    lookup: lookupFeatures,
    customers: loadCustomers,
    freshness: MOCK ? mockFreshness : LAKEBASE_ENDPOINT ? freshnessRows : undefined,
    // MOCK: the simulated Kafka also feeds the simulated DIY job.
    produce: MOCK ? async (events) => { await mockProduce(events); mockDiyFeed(events); } : undefined,
    paused: isPaused,
  });
  if (MOCK) console.log(`[mock] MOCK=1 (${MODE}): Kafka, Lakebase and the DIY job are simulated in memory${FV_ENABLED ? '; Feature Views, Feature Serving and the scorer too' : ''}`);
}

// MOCK=1: AppKit's service context needs a workspace (host, warehouse), so serve the same routes and the built
// client from a plain Express server instead.
async function startMockServer() {
  const { default: express } = await import('express');
  const app = express();
  app.use(express.json());
  routes(app);
  const dist = fileURLToPath(new URL('../client/dist/', import.meta.url));
  app.use(express.static(dist));
  app.get(/^\/(?!api\/).*/, (_req, res) => res.sendFile(path.join(dist, 'index.html')));
  const port = Number(process.env.DATABRICKS_APP_PORT ?? process.env.PORT ?? 8000);
  app.listen(port, () => console.log(`[mock] fraud console on http://localhost:${port}`));
  startBackground();
}

if (MOCK) {
  startMockServer().catch(console.error);
} else {
  createApp({
    plugins: [analytics(), server()],
    onPluginsReady(appkit) {
      appkit.server.extend(routes);
      startBackground();
    },
  }).catch(console.error);
}
