import { describe, expect, it } from 'vitest';
import { guardStatus, triggerPartitionGuard, type Api } from './guard';

function fakeApi(opts: { active?: number; fail?: boolean } = {}) {
  const calls: string[] = [];
  const api: Api = async <T,>(method: string, path: string): Promise<T> => {
    calls.push(`${method} ${path.split('?')[0]}`);
    if (opts.fail) throw new Error('POST /api/2.1/jobs/run-now 403: PERMISSION_DENIED');
    if (path.startsWith('/api/2.1/jobs/runs/list')) return { runs: opts.active ? [{ run_id: opts.active }] : [] } as T;
    if (path === '/api/2.1/jobs/run-now') return { run_id: 42 } as T;
    throw new Error(`unexpected ${method} ${path}`);
  };
  return { api, calls };
}

describe('Sawtooth partition guard on Warm up', () => {
  it('starts one run of the guard job', async () => {
    const f = fakeApi();
    const s = await triggerPartitionGuard(f.api, 7);
    expect(f.calls).toEqual(['GET /api/2.1/jobs/runs/list', 'POST /api/2.1/jobs/run-now']);
    expect(s).toMatchObject({ job_id: 7, run_id: 42, error: null });
  });

  it('does not start a second run while one is active', async () => {
    const f = fakeApi({ active: 9 });
    const s = await triggerPartitionGuard(f.api, 7);
    expect(f.calls).toEqual(['GET /api/2.1/jobs/runs/list']);
    expect(s.run_id).toBe(9);
  });

  it('never throws, so Warm up goes on, and keeps the error for the status', async () => {
    const f = fakeApi({ fail: true });
    await expect(triggerPartitionGuard(f.api, 7)).resolves.toMatchObject({ run_id: null });
    expect(guardStatus().error).toContain('PERMISSION_DENIED');
  });
});
