import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { Application } from 'express';
import { createApp, server } from '@databricks/appkit';
import {
  knownCustomers, startStream, startTraffic, stats, stopTraffic, trafficState, tryPayment, TRY_PROFILES, type Customer, type TryProfile,
} from './stream.js';
import { defaultCustomersFile, parseCustomersFile, readCustomersFile } from './customersFile.js';
import { mockCustomers, mockDiyFeed, mockDiyHeartbeat, mockDiyReady, mockJobApi, mockProduce } from './mock.js';
import { customerState, diyError, diyLanding, diyStats, diyStatus, diyView, serviceHeartbeat, startDiy, windowRows } from './diy.js';
import {
  autoOffDiyJob, diyAutoOffStatus, diyJobActionError, diyJobState, diyPipelineStatus, refreshDiyJob, startDiyJob, turnOffDiyJob,
  warmDiyJob, type Phase,
} from './diyJob.js';

// ---------------------------------------------------------------------------
// Lakeshore Bank fraud console server (DIY · Spark Real-Time Mode). The app generates payments, writes each one to
// Kafka, and reads the decisions of the DIY job back from Lakebase: a Spark Real-Time Mode job scores each payment
// in-stream and upserts the decision (with its reasons) into Lakebase (diy.ts). The app can warm up or turn off that job
// (diyJob.ts). MOCK=1 replaces every workspace call with the in-memory simulation in mock.ts.
// ---------------------------------------------------------------------------

const MOCK = process.env.MOCK === '1';
// Databricks Apps injects DATABRICKS_HOST as a bare hostname (no scheme); local .env has the full https:// URL.
const HOST = (() => {
  let h = (process.env.DATABRICKS_HOST ?? '').trim().replace(/\/+$/, '');
  if (h && !/^https?:\/\//i.test(h)) h = `https://${h}`;
  return h;
})();
// Optional: the customer pool is read from CUSTOMERS_FILE; the SQL warehouse is only a fallback when it is missing.
const WAREHOUSE_ID = process.env.DATABRICKS_WAREHOUSE_ID ?? '';
const CATALOG = process.env.CATALOG ?? 'fins_industry_solutions';
const SCHEMA = process.env.SCHEMA ?? 'fraud';
const KAFKA_CONNECTION = process.env.KAFKA_CONNECTION ?? 'msk_kafka';
const KAFKA_CREDENTIAL = process.env.KAFKA_CREDENTIAL ?? 'msk_kafka';
const KAFKA_TOPIC = process.env.KAFKA_TOPIC ?? 'fins-payment-events';
// Workspace folder holding this bundle's files (the repo root), for the "Open in workspace" links on How it works.
const FILES_PATH = (process.env.FILES_PATH ?? '').replace(/\/+$/, '');
// The DIY Lakebase project the DIY job writes decisions to (a separate autoscaling project, scale to zero).
const DIY_LAKEBASE_ENDPOINT = (process.env.DIY_LAKEBASE_ENDPOINT ?? '').trim();
const DIY_ON = MOCK || !!DIY_LAKEBASE_ENDPOINT;
const DIY_DATABASE = process.env.DIY_DATABASE ?? 'databricks_postgres';
const DIY_PG_SCHEMA = process.env.DIY_PG_SCHEMA ?? 'rtm_diy';
// The long-running DIY decision job. Warm up starts a run, Turn off cancels the active runs. MOCK has a simulated one.
const DIY_JOB = MOCK ? ((process.env.DIY_JOB_ID ?? '').trim() || 'mock-diy-job') : (process.env.DIY_JOB_ID ?? '').trim();
// The DIY poller reads Lakebase only while someone has used the app this recently, so the project can scale to zero.
const DIY_WATCH_MS = 2 * 60_000;
// Turn the live demo off after this many minutes with no user action (0 = never). Polling does not count.
const AUTO_OFF_IDLE_MIN = Number(process.env.AUTO_OFF_IDLE_MIN ?? 20);
const AUTO_OFF_CHECK_MS = 30_000;
const DIY_OFF_ERROR = 'The DIY decision job is off. Press Warm up pipelines on the Live stream tab first.';
const DIY_STARTING_ERROR = 'The DIY scoring service is starting (cluster, model, state seed), usually 5-8 min. Traffic starts once it is ready; the Live stream tab shows the elapsed time.';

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

const str = (v: unknown) => (typeof v === 'string' ? v : typeof v === 'number' ? String(v) : '');
const FQ = `\`${CATALOG}\`.\`${SCHEMA}\``;

// Real customers for the generator: the pool file in the artifacts volume (or a warehouse query), cached for the life of the process.
// The newest account per customer gives the event its account_id; without the accounts table, customers alone.
// Every customer, so live legit traffic stays as sparse per customer as the training history (about 0.4 payments
// per customer per day). A 3,000-customer pool at 25 payments/s gave each customer a payment every 2 minutes,
// which the velocity features read as card testing and declined most legit payments.
const CUSTOMER_POOL = 100_000;
const CUSTOMERS_FILE = process.env.CUSTOMERS_FILE || defaultCustomersFile(CATALOG, SCHEMA);
let customersCache: Promise<Customer[]> | null = null;
function loadCustomers(): Promise<Customer[]> {
  if (MOCK) return mockCustomers();
  customersCache ??= (async () => {
    const token = await getToken();
    const toCustomers = (rows: Record<string, unknown>[]) => rows.map((r) => ({
      customer_id: str(r.customer_id), home_country: (str(r.home_country) || 'US').toUpperCase(),
      account_id: str(r.account_id) || undefined,
    }));
    // 1. The pool file the data notebooks write to the artifacts volume (no SQL warehouse needed).
    try {
      const text = await readCustomersFile(HOST, token, CUSTOMERS_FILE);
      const pool = text ? parseCustomersFile(text, CUSTOMER_POOL) : [];
      if (pool.length) {
        console.log(`[customers] ${pool.length} customers from ${CUSTOMERS_FILE}`);
        return pool;
      }
      console.warn(`[customers] no customer file at ${CUSTOMERS_FILE}${WAREHOUSE_ID ? ': reading the customers table instead' : ''}`);
    } catch (e) {
      console.warn('[customers] could not read the customer file:', String(e).slice(0, 200));
    }
    // 2. Fallback: the customers table through a SQL warehouse, when one is configured.
    if (!WAREHOUSE_ID) {
      throw new Error(`No customer file at ${CUSTOMERS_FILE} and no SQL warehouse configured: run 01_rules_kafka or 02_ml_lakebase first (it writes the file), or set warehouse_id.`);
    }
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

/** The DIY job's phase as the Live stream reports it: why traffic cannot start yet. */
function trafficWaitMessage(phase: Phase): string {
  if (phase === 'starting') return DIY_STARTING_ERROR;
  if (phase === 'checking') return 'Checking the DIY job. Try again in a few seconds.';
  return DIY_OFF_ERROR;
}

/** Workspace REST calls as the app service principal (simulated in MOCK mode). 429 (rate limited) and 503 are retried
 *  with backoff, honoring Retry-After: the Jobs and Lakebase control APIs rate limit bursts of calls. */
const spApi = MOCK ? mockJobApi : async <T,>(method: string, path: string, body?: unknown): Promise<T> => {
  let r: Response;
  for (let attempt = 0; ; attempt += 1) {
    r = await fetch(`${HOST}${path}`, {
      method,
      headers: { Authorization: `Bearer ${await getToken()}`, 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if ((r.status !== 429 && r.status !== 503) || attempt >= 4) break;
    const retryAfterS = Number(r.headers.get('retry-after'));
    const waitMs = Number.isFinite(retryAfterS) && retryAfterS > 0 ? Math.min(30_000, retryAfterS * 1000) : 1_000 * 2 ** attempt;
    await r.text().catch(() => undefined);
    await new Promise((res) => setTimeout(res, waitMs + Math.random() * 250));
  }
  if (!r.ok) throw new Error(`${method} ${path.split('?')[0]} ${r.status}: ${(await r.text()).slice(0, 200)}`);
  const text = await r.text();
  return (text ? JSON.parse(text) : {}) as T;
};

/** Every /api route. Registered on AppKit's Express server, or on a plain one in MOCK mode. */
function routes(app: Application) {
  // Any browser request marks the app as in use (the DIY reader and the customer panel watch it).
  app.use('/api', (req, _res, next) => {
    touch();
    // Only actions count toward auto-off (Warm up, traffic, the browser's activity heartbeat). Polling is GET.
    if (req.method !== 'GET') lastActivityAt = Date.now();
    next();
  });
  app.post('/api/activity', (_req, res) => {
    res.json(diyAutoOffStatus());
  });
  app.get('/api/auto-off', (_req, res) => {
    res.json(diyAutoOffStatus());
  });

  app.get('/api/config', (_req, res) => {
    res.json({
      catalog: CATALOG, schema: SCHEMA, kafka_topic: KAFKA_TOPIC, mock: MOCK,
      workspace_host: HOST, files_path: FILES_PATH,
      diy: { endpoint: DIY_LAKEBASE_ENDPOINT || null, database: DIY_DATABASE, schema: DIY_PG_SCHEMA, job_id: DIY_JOB || null },
    });
  });

  // Live stream and map: the payments this app produced, the DIY job's decisions and the job's status. The DIY window
  // (map, feed, counters, landing) is server-side; the browser polls this.
  app.get('/api/live', (_req, res) => {
    const traffic = trafficState();
    res.json({
      server_ms: Date.now(), mock: MOCK,
      stats: stats(), traffic,
      pipelines: diyPipelineStatus(),
      sample_customers: knownCustomers().slice(0, 12).map((c) => c.customer_id),
      diy: diyLive(Date.now()),
    });
  });

  // Warm up / turn off the DIY job. The DIY Lakebase is never paused here (it scales to zero by itself).
  app.post('/api/pipelines', async (_req, res) => {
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
  });
  app.delete('/api/pipelines', async (_req, res) => {
    stopTraffic(); // traffic has nothing to measure once the job stops
    try {
      if (DIY_JOB) {
        await turnOffDiyJob();
        await refreshDiyJob(true);
      }
      res.json(diyPipelineStatus());
    } catch (e) {
      diyJobActionError(e);
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
  app.get('/api/traffic', (_req, res) => {
    res.json(trafficState());
  });
  app.post('/api/traffic', async (req, res) => {
    const b = (req.body ?? {}) as { eps?: number; seconds?: number };
    // Traffic waits until the DIY scoring service is ready (heartbeat after the run's start). A job that is still
    // starting would not see the payments (its Kafka reader starts at latest).
    if (DIY_JOB) await refreshDiyJob(true);
    const st = diyPipelineStatus();
    if (st.phase !== 'ready' && st.phase !== 'unknown') {
      res.status(409).json({ error: trafficWaitMessage(st.phase) });
      return;
    }
    try {
      await startTraffic(Math.min(200, Math.max(1, Number(b.eps ?? 25))), Math.min(1800, Math.max(10, Number(b.seconds ?? 600))));
      res.json(trafficState());
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
  // Try a payment: publish one profile's payment(s) and wait for the DIY job's decision in Lakebase.
  app.post('/api/try', async (req, res) => {
    const profile = ((req.body ?? {}) as { profile?: TryProfile }).profile as TryProfile;
    if (!TRY_PROFILES.includes(profile)) {
      res.status(400).json({ error: `profile must be one of ${TRY_PROFILES.join(', ')}` });
      return;
    }
    if (DIY_JOB) await refreshDiyJob(true);
    const st = diyPipelineStatus();
    if (st.phase !== 'ready' && st.phase !== 'unknown') {
      res.status(409).json({ error: trafficWaitMessage(st.phase) });
      return;
    }
    try {
      res.json(await tryPayment(profile));
    } catch (e) {
      res.status(502).json({ error: String(e).slice(0, 300) });
    }
  });
  app.delete('/api/traffic', (_req, res) => {
    stopTraffic();
    res.json(trafficState());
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

/** The /api/live DIY section: status, the job, the window's map and feed, its counters and the landing panel. */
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
    landing: diyLanding(now),
  };
}

let touchedAt = 0;
/** Records that someone is using the app (the DIY reader polls only while this is recent). */
function touch() {
  touchedAt = Date.now();
}

/** Start the DIY reader, the DIY job, the payment stream and the auto-off check. */
function startBackground() {
  if (DIY_ON) {
    startDiy({
      api: spApi, endpoint: DIY_LAKEBASE_ENDPOINT || 'mock', database: DIY_DATABASE, schema: DIY_PG_SCHEMA,
      watched: () => Date.now() - touchedAt < DIY_WATCH_MS, mock: MOCK,
    });
  }
  // The DIY job is ready only once the scoring service's heartbeat is newer than the run (diyJob.ts). Without a
  // Lakebase endpoint there is no heartbeat to read, so a running job counts as ready.
  const autoOff = AUTO_OFF_IDLE_MIN > 0
    ? { idleMs: AUTO_OFF_IDLE_MIN * 60_000, lastActivity: () => lastActivityAt, busy: () => trafficState().running, before: () => stopTraffic() }
    : undefined;
  if (DIY_JOB) {
    startDiyJob({
      api: spApi, jobId: DIY_JOB,
      heartbeat: MOCK ? mockDiyHeartbeat : DIY_LAKEBASE_ENDPOINT ? serviceHeartbeat : undefined,
      autoOff,
    });
    if (autoOff) {
      setInterval(() => {
        void autoOffDiyJob().catch(diyJobActionError);
      }, AUTO_OFF_CHECK_MS).unref();
    }
  }

  startStream({
    host: HOST, getToken, connection: KAFKA_CONNECTION, credential: KAFKA_CREDENTIAL, topic: KAFKA_TOPIC,
    customers: loadCustomers,
    // MOCK: the simulated Kafka also feeds the simulated DIY job.
    produce: MOCK ? async (events) => { await mockProduce(events); if (mockDiyReady()) mockDiyFeed(events); } : undefined,
  });
  if (MOCK) {
    console.log(`[mock] MOCK=1: Kafka, the DIY job and its Lakebase simulated in memory${DIY_JOB ? '' : ' (no DIY_JOB_ID: Warm up is off)'}`);
  }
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
    plugins: [server()], // no analytics plugin: it requires a SQL warehouse, and the console reads its customers from a volume file
    onPluginsReady(appkit) {
      appkit.server.extend(routes);
      startBackground();
    },
  }).catch(console.error);
}
