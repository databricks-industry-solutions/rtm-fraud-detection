import { beforeEach, describe, expect, it } from 'vitest';
import { diyPipelineStatus, refreshDiyJob, resetDiyJobForTests, startDiyJob, turnOffDiyJob, warmDiyJob, type DiyJobDeps } from './diyJob';

type Run = { run_id: number; state: { life_cycle_state: string } };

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
    const cases: [Run['state']['life_cycle_state'][], string][] = [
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
