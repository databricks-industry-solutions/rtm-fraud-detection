import { describe, expect, it, vi } from 'vitest';
import { autoOffStatus, phaseOf, pipelinesRunning, pipelineStatus, startPipelines, turnOff, warmUp, watch, type Pipe } from './pipelines';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const pipe = (id: string, role: Pipe['role'], state: string, update: string | null = null): Pipe => ({ id, label: id, role, state, update });

// A fake workspace: one Stream, two streaming features, and pipelines that start and stop on request.
function workspace() {
  const state: Record<string, { state: string; update: string }> = {
    ing: { state: 'IDLE', update: 'CANCELED' }, rtm1: { state: 'IDLE', update: 'CANCELED' }, rtm2: { state: 'RUNNING', update: 'RUNNING' },
  };
  const calls: string[] = [];
  const api = async <T,>(method: string, path: string, _body?: unknown): Promise<T> => {
    if (method !== 'GET') calls.push(`${method} ${path}`);
    if (path.startsWith('/api/2.0/feature-engineering/streams/')) return { ingestion_config: { ingestion_pipeline_id: 'ing' } } as T;
    if (path.includes('materialized-features')) {
      const id = path.includes('f1') ? 'rtm1' : 'rtm2';
      return { materialized_features: [{ pipeline_id: id, streaming_mode: { mode: 'RTM' } }, { pipeline_id: 'batch' }] } as T;
    }
    const m = path.match(/pipelines\/(\w+)(\/(updates|stop))?$/);
    const p = state[m![1]];
    if (m![3] === 'updates') Object.assign(p, { state: 'RUNNING', update: 'RUNNING' });
    if (m![3] === 'stop') Object.assign(p, { state: 'IDLE', update: 'CANCELED' });
    return { state: p.state, latest_updates: [{ state: p.update }] } as T;
  };
  return { state, calls, api };
}

describe('live pipelines', () => {
  it('derives the phase from the Real-Time Mode pipelines', () => {
    expect(phaseOf([], false)).toBe('unknown');
    expect(phaseOf([pipe('i', 'ingestion', 'IDLE'), pipe('r', 'rtm', 'RUNNING', 'RUNNING')], false)).toBe('ready');
    expect(phaseOf([pipe('r', 'rtm', 'RUNNING', 'INITIALIZING')], false)).toBe('starting');
    expect(phaseOf([pipe('r', 'rtm', 'IDLE', 'CANCELED')], true)).toBe('starting');
    expect(phaseOf([pipe('r', 'rtm', 'STOPPING', 'RUNNING')], false)).toBe('stopping');
    expect(phaseOf([pipe('r', 'rtm', 'RUNNING', 'STOPPING')], true)).toBe('stopping');
    expect(phaseOf([pipe('r', 'rtm', 'IDLE', 'CANCELED'), pipe('s', 'rtm', 'RUNNING', 'RUNNING')], false)).toBe('off');
  });

  it('warms up only stopped pipelines and keeps them on until Turn off', async () => {
    const ws = workspace();
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'] });

    const up = await warmUp();
    expect(ws.calls.sort()).toEqual(['POST /api/2.0/pipelines/ing/updates', 'POST /api/2.0/pipelines/rtm1/updates']);
    expect(up.phase).toBe('ready');
    expect(up.pipes.map((p) => p.id).sort()).toEqual(['ing', 'rtm1', 'rtm2']); // the batch pipeline is not live

    await sleep(300);
    expect(ws.state.rtm1.state).toBe('RUNNING'); // nothing turns them off on its own

    const off = await turnOff();
    expect(['off', 'stopping']).toContain(off.phase);
    expect(Object.values(ws.state).every((p) => p.state === 'IDLE')).toBe(true);
  });

  it('says ready only after three fast test events in a row', async () => {
    await turnOff();
    const ws = workspace();
    const times = [21_000, 400, 1_500, 300, 250, 200];
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'], probe: async () => times.shift() ?? 100 });
    await warmUp();
    const phases: string[] = [];
    for (let i = 0; i < 10; i += 1) {
      phases.push(pipelineStatus().phase);
      await sleep(10);
    }
    expect(phases.slice(0, 5).every((p) => p === 'starting')).toBe(true);
    expect(phases[phases.length - 1]).toBe('ready');
    expect(times).toEqual([]); // 21 s, 0.4, 1.5 (resets), then 0.3, 0.25, 0.2
    await turnOff();
  });

  it('queues Warm up while pipelines are still stopping', async () => {
    await turnOff();
    const ws = workspace();
    Object.assign(ws.state.rtm1, { state: 'RUNNING', update: 'STOPPING' });
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'] });
    const st = await warmUp();
    expect(st).toMatchObject({ phase: 'starting', queued: true });
    expect(ws.calls).toEqual([]);
    Object.assign(ws.state.rtm1, { state: 'IDLE', update: 'CANCELED' });
    await sleep(4_200); // next status read sees it stopped
    pipelineStatus();
    await sleep(50);
    pipelineStatus();
    await sleep(50);
    expect(ws.calls).toContain('POST /api/2.0/pipelines/rtm1/updates');
    expect(pipelineStatus().queued).toBe(false);
    await turnOff();
  }, 10_000);

  it('wakes the online store before starting, and pauses it once every pipeline is down', async () => {
    await turnOff();
    const ws = workspace();
    const order: string[] = [];
    startPipelines({
      api: async <T,>(m: string, p: string, b?: unknown) => { if (m !== 'GET') order.push(p.split('/').pop()!); return ws.api<T>(m, p, b); },
      stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      prepare: async () => { order.push('prepare'); await sleep(50); },
      whenStopped: async () => { order.push('whenStopped'); },
    }, 0);
    const st = await warmUp();
    expect(st.phase).toBe('starting'); // still waking the store
    expect(ws.calls).toEqual([]);
    await sleep(120);
    expect(order[0]).toBe('prepare');
    expect(order.slice(1).sort()).toEqual(['updates', 'updates']); // ing + rtm1, only after prepare
    await turnOff();
    expect(order[order.length - 1]).toBe('whenStopped');
  });

  it('Turn off during a slow prepare keeps the pipelines from starting afterwards', async () => {
    await turnOff();
    const ws = workspace();
    Object.assign(ws.state.rtm2, { state: 'IDLE', update: 'CANCELED' });
    let stopped = false;
    startPipelines({
      api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      prepare: async () => { await sleep(100); }, // e.g. the batch job catching up
      whenStopped: async () => { stopped = true; },
    }, 0);
    await warmUp();
    await turnOff();
    await sleep(150);
    expect(ws.calls.filter((c) => c.endsWith('/updates'))).toEqual([]);
    await watch(); // the next pass finishes the pending Turn off
    expect(stopped).toBe(true);
  });

  it('watchdog stops ingestion that runs with no Real-Time Mode pipeline', async () => {
    await turnOff();
    const ws = workspace();
    Object.assign(ws.state.rtm2, { state: 'IDLE', update: 'CANCELED' });
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'] }, 0);
    Object.assign(ws.state.ing, { state: 'RUNNING', update: 'RUNNING' }); // Feature Engineering restarted it
    await watch();
    expect(ws.calls).toEqual(['POST /api/2.0/pipelines/ing/stop']);
    expect(ws.state.ing.state).toBe('IDLE');

    // With a Real-Time Mode pipeline up, ingestion is needed and stays on.
    Object.assign(ws.state.ing, { state: 'RUNNING', update: 'RUNNING' });
    Object.assign(ws.state.rtm1, { state: 'RUNNING', update: 'RUNNING' });
    await watch();
    expect(ws.calls).toHaveLength(1);
    await turnOff();
  });

  it('auto-off turns everything off after the idle window, unless traffic runs or someone acted', async () => {
    await turnOff();
    const ws = workspace();
    let last = Date.now();
    let traffic = false;
    let stopped = 0;
    let before = 0;
    startPipelines({
      api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      whenStopped: async () => { stopped += 1; },
      autoOff: { idleMs: 50, lastActivity: () => last, busy: () => traffic, before: () => { before += 1; } },
    }, 0);
    await warmUp();
    await watch();
    expect(ws.state.rtm1.state).toBe('RUNNING'); // just warmed up

    await sleep(80);
    traffic = true;
    await watch();
    expect(ws.state.rtm1.state).toBe('RUNNING'); // live traffic keeps it on

    traffic = false;
    last = Date.now(); // a user action
    await watch();
    expect(ws.state.rtm1.state).toBe('RUNNING');

    await sleep(80);
    await watch();
    expect(Object.values(ws.state).every((p) => p.state === 'IDLE')).toBe(true);
    expect(before).toBe(1);
    expect(stopped).toBe(1); // Lakebase pause and batch schedule pause run, as on Turn off
    expect(pipelineStatus().auto_off).toMatchObject({ idle_min: 0 });
    expect(pipelineStatus().auto_off?.turned_off_at).toBeGreaterThan(0);

    await warmUp(); // a new Warm up clears the note
    expect(pipelineStatus().auto_off?.turned_off_at).toBeNull();
    await turnOff();
  });

  it('auto-off countdown resets on activity and pauses while traffic runs', async () => {
    await turnOff();
    const ws = workspace();
    let last = Date.now();
    let traffic = false;
    startPipelines({
      api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      autoOff: { idleMs: 10 * 60_000, lastActivity: () => last, busy: () => traffic },
    }, 0);
    expect(autoOffStatus()?.off_in_s).toBeNull(); // pipelines not read yet / off
    await warmUp();
    const s1 = autoOffStatus()?.off_in_s ?? 0;
    expect(s1).toBeGreaterThan(590);
    expect(s1).toBeLessThanOrEqual(600);
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(Date.now() + 8 * 60_000); // 8 min with no activity
    expect(autoOffStatus()?.off_in_s).toBeLessThanOrEqual(120);
    traffic = true;
    expect(autoOffStatus()?.off_in_s).toBeNull(); // never counts down during live traffic
    traffic = false;
    last = Date.now(); // heartbeat or Keep on
    expect(autoOffStatus()?.off_in_s).toBeGreaterThan(590);
    vi.useRealTimers();
    await turnOff();
    expect(autoOffStatus()?.off_in_s).toBeNull();
  });

  it('watchdog stops pipelines that run while the demo is paused', async () => {
    await turnOff();
    const ws = workspace();
    let paused = true;
    Object.assign(ws.state.ing, { state: 'RUNNING', update: 'RUNNING' }); // started from outside the console
    Object.assign(ws.state.rtm1, { state: 'STARTING', update: 'CREATED' }); // a retry-on-failure update
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'], paused: () => paused }, 0);
    await watch();
    expect(Object.values(ws.state).every((x) => x.state === 'IDLE')).toBe(true);
    expect(ws.calls.sort()).toEqual(['POST /api/2.0/pipelines/ing/stop', 'POST /api/2.0/pipelines/rtm1/stop', 'POST /api/2.0/pipelines/rtm2/stop']);

    // Not paused (a demo is on): the watchdog leaves running pipelines alone.
    paused = false;
    Object.assign(ws.state.rtm1, { state: 'RUNNING', update: 'RUNNING' });
    ws.calls.length = 0;
    await watch();
    expect(ws.calls.filter((c) => c.includes('rtm1/stop'))).toEqual([]);
  });

  it('watchdog leaves a fresh Warm up alone', async () => {
    await turnOff();
    const ws = workspace();
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'] }, 0);
    await warmUp();
    Object.assign(ws.state.rtm1, { state: 'IDLE', update: 'CANCELED' });
    Object.assign(ws.state.rtm2, { state: 'IDLE', update: 'CANCELED' });
    ws.calls.length = 0;
    await watch();
    expect(ws.calls).toEqual([]); // within the grace period after Warm up
    await turnOff();
  });

  it('reports running pipelines to the Bank tab without waiting for the probe', async () => {
    await turnOff();
    const ws = workspace();
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'], probe: async () => 21_000 });
    await warmUp();
    expect(pipelineStatus().phase).toBe('starting'); // the probe has not passed
    expect(pipelinesRunning()).toBe(true);
    await turnOff();
    expect(pipelinesRunning()).toBe(false);
  });

  it('starts ingestion before the Real-Time Mode pipelines', async () => {
    await turnOff();
    const ws = workspace();
    Object.assign(ws.state.rtm2, { state: 'IDLE', update: 'CANCELED' });
    startPipelines({ api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'] }, 0);
    await warmUp();
    const starts = ws.calls.filter((c) => c.endsWith('/updates'));
    expect(starts[0]).toBe('POST /api/2.0/pipelines/ing/updates');
    expect(starts.slice(1).sort()).toEqual(['POST /api/2.0/pipelines/rtm1/updates', 'POST /api/2.0/pipelines/rtm2/updates']);
    await turnOff();
  });

  it('runs the batch catch-up only once the pipelines are writing (Ready + settle), once per Warm up', async () => {
    await turnOff();
    const ws = workspace();
    const order: string[] = [];
    let probeOk = false;
    startPipelines({
      api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      probe: async () => (probeOk ? 100 : 21_000),
      prepare: async () => { order.push('prepare'); },
      afterReady: async () => { order.push('afterReady'); },
      settleMs: 150,
    }, 0);
    await warmUp();
    await sleep(250);
    pipelineStatus();
    await watch(); // RUNNING for longer than settleMs, but the test events have not passed: not writing yet
    expect(pipelineStatus().phase).toBe('starting');
    expect(order).toEqual(['prepare']);

    probeOk = true;
    for (let i = 0; i < 4 && pipelineStatus().phase !== 'ready'; i++) await sleep(20);
    expect(pipelineStatus().phase).toBe('ready');
    expect(order).toEqual(['prepare']); // Ready, but not settled
    await sleep(200);
    pipelineStatus();
    pipelineStatus(); // runs once, not on every pass
    expect(order).toEqual(['prepare', 'afterReady']);

    // Turn off disarms it; pipelines coming back without Warm up do not run it.
    await turnOff();
    for (const k of ['ing', 'rtm1', 'rtm2']) Object.assign(ws.state[k], { state: 'RUNNING', update: 'RUNNING' });
    await watch();
    await sleep(200);
    pipelineStatus();
    expect(order).toEqual(['prepare', 'afterReady']);
    await turnOff();
  });

  it('falls back to a long RUNNING window when nobody watches the page', async () => {
    await turnOff();
    const ws = workspace();
    const order: string[] = [];
    startPipelines({
      api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      probe: async () => 21_000, // the test events never pass (as if nobody polls the status)
      afterReady: async () => { order.push('afterReady'); },
      settleMs: 50, unwatchedMs: 150,
    }, 0);
    await warmUp();
    await sleep(100);
    await watch(); // watchdog only, no status polls
    expect(order).toEqual([]);
    await sleep(150);
    await watch();
    expect(order).toEqual(['afterReady']);
    await turnOff();
  });

  it('waits before retrying a failed after-ready step', async () => {
    await turnOff();
    const ws = workspace();
    let calls = 0;
    startPipelines({
      api: ws.api, stream: 'c.s.stream', features: ['c.s.f1', 'c.s.f2'],
      afterReady: async () => { calls += 1; throw new Error('429'); },
      settleMs: 0, retryMs: 200,
    }, 0);
    await warmUp();
    for (let i = 0; i < 5; i++) { pipelineStatus(); await sleep(10); }
    expect(calls).toBe(1); // no retry inside the backoff window
    await sleep(250);
    pipelineStatus();
    await sleep(10);
    expect(calls).toBe(2);
    await turnOff();
  });
});
