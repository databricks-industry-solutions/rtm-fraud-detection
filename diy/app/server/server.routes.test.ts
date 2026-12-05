// The DIY console's routes, against the real server in MOCK=1 (no workspace). The server runs as its own process on a
// free port, so the environment is read at boot exactly as a deployment reads it.
import { spawn, type ChildProcess } from 'node:child_process';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const TSX = path.join(ROOT, 'node_modules', '.bin', 'tsx');
const BOOT_MS = 60_000;

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.on('error', reject);
    srv.listen(0, () => {
      const { port } = srv.address() as net.AddressInfo;
      srv.close(() => resolve(port));
    });
  });
}

interface Console {
  base: string;
  child: ChildProcess;
  exit: Promise<number | null>;
}

/** Start the server in MOCK mode with the given variables, and wait until /api/config answers. */
async function startConsole(env: Record<string, string>): Promise<Console> {
  const port = await freePort();
  const inherited = { ...process.env };
  // Only the variables the test sets decide the job, whatever the developer's shell has exported.
  for (const k of ['DIY_JOB_ID', 'DIY_LAKEBASE_ENDPOINT', 'MOCK_DIY_START_S', 'AUTO_OFF_IDLE_MIN']) delete inherited[k];
  const child = spawn(TSX, ['server/server.ts'], {
    cwd: ROOT,
    env: { ...inherited, MOCK: '1', DATABRICKS_APP_PORT: String(port), ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let err = '';
  child.stderr?.on('data', (d: Buffer) => { err += d.toString(); });
  const exit = new Promise<number | null>((resolve) => child.on('exit', (code) => resolve(code)));
  const base = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + BOOT_MS - 5_000;
  for (;;) {
    if (child.exitCode !== null) throw new Error(`server exited during boot: ${err}`);
    try {
      const r = await fetch(`${base}/api/config`);
      if (r.ok) break;
    } catch {
      /* not listening yet */
    }
    if (Date.now() > deadline) throw new Error(`server did not boot: ${err}`);
    await new Promise((r) => setTimeout(r, 250));
  }
  return { base, child, exit };
}

async function stop(c: Console | undefined) {
  if (!c || c.child.exitCode !== null) return;
  c.child.kill('SIGTERM');
  await c.exit;
}

const json = async (r: Response) => (await r.json()) as Record<string, unknown>;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('DIY console routes (MOCK=1)', () => {
  let c: Console;
  beforeAll(async () => { c = await startConsole({ DIY_JOB_ID: 'mock-diy-job', MOCK_DIY_START_S: '0' }); }, BOOT_MS);
  afterAll(() => stop(c));

  it('the config names the DIY job and has no Feature Views fields', async () => {
    const cfg = await json(await fetch(`${c.base}/api/config`));
    expect(cfg.diy).toMatchObject({ job_id: 'mock-diy-job', schema: 'rtm_diy' });
    for (const k of ['mode', 'scorer_endpoint', 'feature_endpoint', 'online_store', 'fv_enabled']) expect(cfg).not.toHaveProperty(k);
  });

  it('live reports the DIY job and the DIY section, with no Feature Views sections', async () => {
    const live = await json(await fetch(`${c.base}/api/live`));
    expect(live.diy).toBeTruthy();
    expect(live.pipelines).toBeTruthy();
    for (const k of ['serving', 'power', 'landing', 'recent', 'feed', 'fresh_points', 'last_run', 'pipeline_times_error']) expect(live).not.toHaveProperty(k);
    expect(JSON.stringify(live)).not.toMatch(/feature view|scorer|freshness/i);
  });

  it('serves the DIY routes, and the Feature Views ones are gone', async () => {
    expect((await fetch(`${c.base}/api/diy/customer?customer_id=cust_1`)).status).toBe(200);
    expect((await fetch(`${c.base}/api/features?customer_id=cust_1`)).status).toBe(404);
    expect((await fetch(`${c.base}/api/compare`)).status).toBe(404);
  });

  it('warm up and turn off act on the DIY job', async () => {
    const warm = await fetch(`${c.base}/api/pipelines`, { method: 'POST' });
    expect(warm.status).toBe(200);
    expect(await json(warm)).toHaveProperty('phase');
    expect((await fetch(`${c.base}/api/pipelines`, { method: 'DELETE' })).status).toBe(200);
  });

  it('traffic starts once the job is ready, and the decisions come back into the window', async () => {
    let started = 0;
    // Warm up again on each try: the previous test's cancelled run may still be listed for a moment, and then Warm up is a no-op.
    for (let i = 0; i < 20 && started !== 200; i += 1) {
      await fetch(`${c.base}/api/pipelines`, { method: 'POST' });
      started = (await fetch(`${c.base}/api/traffic`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ eps: 25, seconds: 30 }) })).status;
      if (started !== 200) await sleep(500);
    }
    expect(started).toBe(200);
    let decided = 0;
    for (let i = 0; i < 30 && decided === 0; i += 1) {
      await sleep(500);
      const live = await json(await fetch(`${c.base}/api/live`));
      decided = ((live.diy as { stats: { decisions_120s: { total: number } } }).stats.decisions_120s.total);
      expect((live.stats as { produced_60s: number }).produced_60s).toBeGreaterThan(0);
    }
    expect(decided).toBeGreaterThan(0);
    expect((await fetch(`${c.base}/api/traffic`, { method: 'DELETE' })).status).toBe(200);
  }, 30_000);
});
