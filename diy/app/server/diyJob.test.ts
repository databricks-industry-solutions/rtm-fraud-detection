import { beforeEach, describe, expect, it, vi } from 'vitest';
import {
  autoOffDiyJob, diyAutoOffStatus, diyJobState, diyPhase, diyPipelineStatus, refreshDiyJob, resetDiyJobForTests, startDiyJob, turnOffDiyJob, warmDiyJob,
  type DiyHeartbeat, type DiyJobDeps, type Run,
} from './diyJob';


/** A fake Jobs API: `runs` are the active runs; run-now adds one, cancel-all terminates them. */
function fakeJobs(runs: Run[], readError?: Error) {
  const calls: string[] = [];
  const bodies: unknown[] = [];
  const api: DiyJobDeps['api'] = async <T,>(method: string, path: string, body?: unknown): Promise<T> => {
    calls.push(`${method} ${path.split('?')[0]}`);
    bodies.push(body);
    if (method === 'GET' && path.includes('/jobs/runs/list')) {
      if (readError) throw readError;
      return { runs } as T;
    }
    if (method === 'POST' && path === '/api/2.1/jobs/run-now') {
      runs.push({ run_id: 77, state: { life_cycle_state: 'PENDING' } });
      return { run_id: 77 } as T;
    }
    if (method === 'POST' && path === '/api/2.1/jobs/runs/cancel-all') {
      runs.splice(0, runs.length, { run_id: runs[0]?.run_id ?? 0, state: { life_cycle_state: 'TERMINATING' } });
      return {} as T;
    }
    throw new Error(`unexpected ${method} ${path}`);
  };
  return { api, calls, bodies };
}

beforeEach(() => resetDiyJobForTests());

describe('DIY job control', () => {
  it('warm up starts a run when none is active', async () => {
    const runs: Run[] = [];
    const { api, calls, bodies } = fakeJobs(runs);
    startDiyJob({ api, jobId: '123' });
    await expect(warmDiyJob()).resolves.toEqual({ started: true, run_id: 77 });
    expect(calls).toEqual(['GET /api/2.1/jobs/runs/list', 'POST /api/2.1/jobs/run-now']);
    expect(bodies[1]).toEqual({ job_id: '123' });
  });

  it('warm up starts nothing when a run is already active', async () => {
    const { api, calls } = fakeJobs([{ run_id: 5, state: { life_cycle_state: 'RUNNING' } }]);
    startDiyJob({ api, jobId: '123' });
    await expect(warmDiyJob()).resolves.toEqual({ started: false, run_id: 5 });
    expect(calls).toEqual(['GET /api/2.1/jobs/runs/list']);
  });

  it('turn off cancels the active runs, and only when there are some', async () => {
    const runs: Run[] = [{ run_id: 5, state: { life_cycle_state: 'RUNNING' } }];
    const { api, calls } = fakeJobs(runs);
    startDiyJob({ api, jobId: '123' });
    await expect(turnOffDiyJob()).resolves.toEqual({ cancelled: 1 });
    expect(calls).toEqual(['GET /api/2.1/jobs/runs/list', 'POST /api/2.1/jobs/runs/cancel-all']);

    const idle = fakeJobs([]);
    startDiyJob({ api: idle.api, jobId: '123' });
    await expect(turnOffDiyJob()).resolves.toEqual({ cancelled: 0 });
    expect(idle.calls).toEqual(['GET /api/2.1/jobs/runs/list']);
  });

  it('maps the active run life cycle to the pipelines phase', async () => {
    const cases: [string[], string][] = [
      [['RUNNING'], 'ready'],
      [['PENDING'], 'starting'],
      [['TERMINATING'], 'stopping'],
      [[], 'off'],
    ];
    for (const [lcs, phase] of cases) {
      const { api } = fakeJobs(lcs.map((s, i) => ({ run_id: i + 1, state: { life_cycle_state: s } })));
      startDiyJob({ api, jobId: '123' });
      await refreshDiyJob(true);
      expect(diyPipelineStatus().phase).toBe(phase);
      resetDiyJobForTests();
    }
  });

  it('reports an unset job as unknown, with the reason', () => {
    startDiyJob(null);
    const st = diyPipelineStatus();
    expect(st.phase).toBe('unknown');
    expect(st.pipes).toEqual([]);
    expect(st.error).toContain('DIY_JOB_ID is not set');
  });

  it('reports a failed read of the job without failing the page', async () => {
    const { api } = fakeJobs([], new Error('GET /api/2.1/jobs/runs/list 403'));
    startDiyJob({ api, jobId: '123' });
    await refreshDiyJob(true);
    const st = diyPipelineStatus();
    expect(st.phase).toBe('unknown');
    expect(st.error).toContain('403');
  });
});

const RUN_START = Date.parse('2026-12-04T10:00:00.000Z');
const run = (run_id: number, life_cycle_state: string, start_time = RUN_START): Run => ({ run_id, start_time, state: { life_cycle_state } });
const hb = (ready_at: number): DiyHeartbeat => ({ ready_at, job_run_id: '9' });

describe('DIY readiness: the scoring service heartbeat decides ready', () => {
  it('no active run is off, whatever the heartbeat says', () => {
    expect(diyPhase([], null)).toBe('off');
    expect(diyPhase([], hb(RUN_START + 60_000))).toBe('off');
  });

  it('an active run without a heartbeat is starting', () => {
    expect(diyPhase([run(5, 'RUNNING')], null)).toBe('starting');
    expect(diyPhase([run(5, 'PENDING')], null)).toBe('starting');
  });

  it('a heartbeat older than the run start belongs to an earlier run: still starting', () => {
    expect(diyPhase([run(6, 'RUNNING')], hb(RUN_START - 1))).toBe('starting');
    expect(diyPhase([run(6, 'RUNNING')], hb(RUN_START - 3 * 60_000))).toBe('starting');
  });

  it('a heartbeat at or after the run start is ready', () => {
    expect(diyPhase([run(6, 'RUNNING')], hb(RUN_START))).toBe('ready');
    expect(diyPhase([run(6, 'RUNNING')], hb(RUN_START + 6 * 60_000))).toBe('ready');
  });

  it('only terminating runs are stopping', () => {
    expect(diyPhase([run(6, 'TERMINATING')], hb(RUN_START + 60_000))).toBe('stopping');
  });

  it('without a heartbeat source, a RUNNING run is ready (the older rule)', () => {
    expect(diyPhase([run(6, 'RUNNING')], undefined)).toBe('ready');
    expect(diyPhase([run(6, 'PENDING')], undefined)).toBe('starting');
  });

  it('judges the newest run, so an old run with a fresh heartbeat does not make a newer one ready', () => {
    const old = run(5, 'RUNNING', RUN_START - 60 * 60_000);
    const fresh = run(6, 'PENDING', RUN_START);
    expect(diyPhase([old, fresh], hb(RUN_START - 1_000))).toBe('starting');
  });

  it('refresh reads the heartbeat: starting, then ready once it is newer than the run, and stays ready', async () => {
    let heartbeat: DiyHeartbeat | null = null;
    let runs: Run[] = [run(6, 'RUNNING')];
    const api: DiyJobDeps['api'] = async <T,>(method: string, path: string): Promise<T> => {
      if (method === 'GET' && path.includes('/jobs/runs/list')) return { runs } as T;
      throw new Error(`unexpected ${method} ${path}`);
    };
    startDiyJob({ api, jobId: '123', heartbeat: async () => heartbeat });

    await refreshDiyJob(true);
    expect(diyPipelineStatus().phase).toBe('starting');
    expect(diyJobState()).toMatchObject({ phase: 'starting', started_at: RUN_START, ready_at: null, run_id: 6 });

    heartbeat = hb(RUN_START - 1); // from the previous run
    await refreshDiyJob(true);
    expect(diyPipelineStatus().phase).toBe('starting');

    heartbeat = hb(RUN_START + 300_000);
    await refreshDiyJob(true);
    expect(diyPipelineStatus().phase).toBe('ready');
    expect(diyJobState().ready_at).toBe(RUN_START + 300_000);

    // Sticky: the same run stays ready without another heartbeat read, even if the read would now fail.
    heartbeat = null;
    const reads = vi.fn(async () => { throw new Error('lakebase paused'); });
    startDiyJob({ api, jobId: '123', heartbeat: reads });
    await refreshDiyJob(true);
    expect(diyPipelineStatus().phase).toBe('ready');
    expect(reads).not.toHaveBeenCalled();

    runs = [];
    await refreshDiyJob(true);
    expect(diyPipelineStatus().phase).toBe('off');
  });

  it('a heartbeat that cannot be read keeps the job starting, with the reason', async () => {
    const api: DiyJobDeps['api'] = async <T,>(): Promise<T> => ({ runs: [run(6, 'RUNNING')] } as T);
    startDiyJob({ api, jobId: '123', heartbeat: async () => { throw new Error('connect refused'); } });
    await refreshDiyJob(true);
    const st = diyPipelineStatus();
    expect(st.phase).toBe('starting');
    expect(st.error).toContain('heartbeat');
  });

  it('auto-off turns the job off after the idle time, and never while traffic runs', async () => {
    const runs: Run[] = [{ run_id: 5, start_time: 1_000, state: { life_cycle_state: 'RUNNING' } }];
    const { api, calls } = fakeJobs(runs);
    let busy = true;
    let stopped = 0;
    startDiyJob({
      api, jobId: '123', heartbeat: async () => ({ ready_at: 2_000, job_run_id: '5' }),
      autoOff: { idleMs: 60_000, lastActivity: () => 0, busy: () => busy, before: () => { stopped += 1; } },
    });
    await refreshDiyJob(true);
    expect(diyPipelineStatus().phase).toBe('ready');
    expect(diyPipelineStatus().auto_off).toMatchObject({ idle_min: 1, turned_off_at: null, off_in_s: null });
    await expect(autoOffDiyJob(120_000)).resolves.toBe(false); // traffic running: stays on
    busy = false;
    await expect(autoOffDiyJob(30_000)).resolves.toBe(false); // not idle long enough
    expect(diyAutoOffStatus(30_000)?.off_in_s).toBe(30);
    await expect(autoOffDiyJob(120_000)).resolves.toBe(true);
    expect(stopped).toBe(1);
    expect(calls).toContain('POST /api/2.1/jobs/runs/cancel-all');
    expect(diyPipelineStatus().auto_off?.turned_off_at).not.toBeNull();
  });

  it('auto-off does nothing when the job is off', async () => {
    const { api, calls } = fakeJobs([]);
    startDiyJob({ api, jobId: '123', autoOff: { idleMs: 1, lastActivity: () => 0, busy: () => false } });
    await refreshDiyJob(true);
    await expect(autoOffDiyJob(10_000_000)).resolves.toBe(false);
    expect(calls).not.toContain('POST /api/2.1/jobs/runs/cancel-all');
  });
});

describe('DIY job control with a heartbeat source', () => {
  it('warm up starts nothing new while a run is active', async () => {
    const runs: Run[] = [{ run_id: 5, state: { life_cycle_state: 'PENDING' } }];
    const { api, calls } = fakeJobs(runs);
    startDiyJob({ api, jobId: '123', heartbeat: async () => null });
    await expect(warmDiyJob()).resolves.toEqual({ started: false, run_id: 5 });
    expect(calls).toEqual(['GET /api/2.1/jobs/runs/list']);
  });
});
