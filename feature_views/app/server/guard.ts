// ---------------------------------------------------------------------------
// Sawtooth partition guard on Warm up. A Sawtooth online table is partitioned by day, and Feature Store's nightly job
// adds the next days only when the online store is enabled; Turn off disables it between demos. So Warm up starts the
// guard job (fv_sawtooth_partitions) right after Lakebase is awake. It does not wait: the job takes a minute or two,
// and the Real-Time Mode pipelines write their first rows about five minutes after they start.
// ---------------------------------------------------------------------------

export type Api = <T>(method: string, path: string, body?: unknown) => Promise<T>;

export interface GuardStatus { job_id: number | null; run_id: number | null; started_at: number | null; error: string | null }

let last: GuardStatus = { job_id: null, run_id: null, started_at: null, error: null };

export const guardStatus = (): GuardStatus => ({ ...last });

/** Start one run of the guard job (skipped if a run is already active). Never throws: Warm up goes on regardless. */
export async function triggerPartitionGuard(api: Api, jobId: number): Promise<GuardStatus> {
  last = { job_id: jobId, run_id: null, started_at: Date.now(), error: null };
  try {
    const active = await api<{ runs?: { run_id: number }[] }>('GET', `/api/2.1/jobs/runs/list?job_id=${jobId}&active_only=true&limit=1`);
    const running = active.runs?.[0]?.run_id;
    const runId = running ?? (await api<{ run_id: number }>('POST', '/api/2.1/jobs/run-now', { job_id: jobId })).run_id;
    last = { ...last, run_id: runId };
    console.log(`[guard] Sawtooth partition guard ${running ? 'already running' : 'started'}: job ${jobId} run ${runId}`);
  } catch (e) {
    last = { ...last, error: String(e).slice(0, 300) };
    console.warn(`[guard] could not start the Sawtooth partition guard (job ${jobId}):`, last.error);
  }
  return guardStatus();
}
