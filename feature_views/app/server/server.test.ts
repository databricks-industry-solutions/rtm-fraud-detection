// The console's routes against the real server in MOCK=1 (no workspace), started as its own process on a free port.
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
  const child = spawn(TSX, ['server/server.ts'], {
    cwd: ROOT,
    env: { ...process.env, MOCK: '1', DATABRICKS_APP_PORT: String(port), ...env },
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

describe('Feature Views console routes (MOCK=1)', () => {
  let c: Console;
  beforeAll(async () => {
    c = await startConsole({ CATALOG: 'cat_x', SCHEMA: 'sch_y', SCORER_ENDPOINT: 'scorer_z', FEATURE_ENDPOINT: 'feat_w', KAFKA_TOPIC: 'topic_q' });
  }, BOOT_MS);
  afterAll(() => stop(c));

  it('serves the deployment names from /api/config, with no mode or DIY section', async () => {
    const cfg = await json(await fetch(`${c.base}/api/config`));
    expect(cfg).toMatchObject({ catalog: 'cat_x', schema: 'sch_y', scorer_endpoint: 'scorer_z', feature_endpoint: 'feat_w', kafka_topic: 'topic_q', mock: true });
    expect(cfg).not.toHaveProperty('mode');
    expect(cfg).not.toHaveProperty('diy');
  });

  it('reports the Feature Views pipelines and the live stream in /api/live', async () => {
    const live = await json(await fetch(`${c.base}/api/live?cursor=0`));
    expect(live).toHaveProperty('pipelines');
    expect(live).toHaveProperty('stats');
    expect(live).not.toHaveProperty('diy');
    expect(live).not.toHaveProperty('mode');
  });

  it('has no DIY or compare routes', async () => {
    expect((await fetch(`${c.base}/api/diy/customer?customer_id=cust_1`)).status).toBe(404);
    expect((await fetch(`${c.base}/api/compare`)).status).toBe(404);
  });

  it('serves the feature lookup for a customer', async () => {
    expect((await fetch(`${c.base}/api/features?customer_id=cust_1`)).status).toBe(200);
  });

  it('warm up and turn off act on the Feature Views pipelines', async () => {
    const warm = await fetch(`${c.base}/api/pipelines`, { method: 'POST' });
    expect(warm.status).toBe(200);
    expect(await json(warm)).toHaveProperty('phase');
    expect((await fetch(`${c.base}/api/pipelines`, { method: 'DELETE' })).status).toBe(200);
  });
});
