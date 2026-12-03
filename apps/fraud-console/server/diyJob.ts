// ---------------------------------------------------------------------------
// The DIY decision job (DIY_JOB_ID): a long-running Spark Real-Time Mode job on classic compute. Warm up starts a run
// unless one is active; Turn off cancels every active run. The job is the only DIY resource this app controls. The
// DIY Lakebase project scales to zero on its own, so nothing here touches its compute.
// The job state is reported in the pipelines shape, so the Live stream controls work the same in both modes.
// ---------------------------------------------------------------------------
import type { Phase, PipelineStatus } from './pipelines.js';

export interface DiyJobDeps {
  api: <T>(method: string, path: string, body?: unknown) => Promise<T>; // app service principal
  jobId: string;
}
type Run = { run_id: number; state?: { life_cycle_state?: string; result_state?: string } };

export interface DiyJobState {
  job_id: string | null;
  phase: Phase;
  active: boolean | null; // null until the first read
  life_cycle: string | null; // of the newest active run
  run_id: number | null;
  error: string | null;
  checked_at: number | null;
}

// Re-read every 10 s once the job is running or off, and every 2 s while it is starting or stopping (the UI waits on it).
const REFRESH_IDLE_MS = 10_000;
const REFRESH_BUSY_MS = 2_000;
const LABEL = 'DIY decision job';

let deps: DiyJobDeps | null = null;
let job: DiyJobState = { job_id: null, phase: 'unknown', active: null, life_cycle: null, run_id: null, error: null, checked_at: null };
let refreshing: Promise<void> | null = null;
let actionError: string | null = null;

export function startDiyJob(d: DiyJobDeps | null): void {
  deps = d;
  job = { ...job, job_id: d?.jobId ?? null };
}

const need = (): DiyJobDeps => {
  if (!deps) throw new Error('DIY_JOB_ID is not set');
  return deps;
};

/** Runs of the job that have not finished (queued, pending, running or terminating). */
export async function activeRuns(d: DiyJobDeps = need()): Promise<Run[]> {
  const r = await d.api<{ runs?: Run[] }>('GET', `/api/2.1/jobs/runs/list?job_id=${encodeURIComponent(d.jobId)}&active_only=true&limit=25`);
  return r.runs ?? [];
}

/** Warm up: start a run, unless one is already active (then nothing new starts). */
export async function warmDiyJob(): Promise<{ started: boolean; run_id: number }> {
  const d = need();
  actionError = null;
  const active = await activeRuns(d);
  if (active.length) return { started: false, run_id: active[0].run_id };
  const r = await d.api<{ run_id: number }>('POST', '/api/2.1/jobs/run-now', { job_id: d.jobId });
  return { started: true, run_id: r.run_id };
}

/** Turn off: cancel every active run of the job. */
export async function turnOffDiyJob(): Promise<{ cancelled: number }> {
  const d = need();
  actionError = null;
  const active = await activeRuns(d);
  if (active.length) await d.api('POST', '/api/2.1/jobs/runs/cancel-all', { job_id: d.jobId });
  return { cancelled: active.length };
}

function phaseOf(runs: Run[]): Phase {
  if (!runs.length) return 'off';
  const lc = runs.map((r) => r.state?.life_cycle_state);
  if (lc.includes('RUNNING')) return 'ready';
  if (lc.every((s) => s === 'TERMINATING')) return 'stopping';
  return 'starting';
}

/** Re-read the job's active runs (at most every REFRESH_MS unless forced). */
export async function refreshDiyJob(force = false): Promise<void> {
  if (!deps) return;
  const settled = job.phase === 'ready' || job.phase === 'off';
  if (!force && job.checked_at !== null && Date.now() - job.checked_at < (settled ? REFRESH_IDLE_MS : REFRESH_BUSY_MS)) return;
  refreshing ??= (async () => {
    try {
      const d = need();
      const runs = await activeRuns(d);
      const newest = runs[0];
      job = {
        job_id: d.jobId, phase: phaseOf(runs), active: runs.length > 0,
        life_cycle: newest?.state?.life_cycle_state ?? null, run_id: newest?.run_id ?? null, error: null, checked_at: Date.now(),
      };
    } catch (e) {
      job = { ...job, phase: 'unknown', error: String(e).slice(0, 300), checked_at: Date.now() };
    }
  })().finally(() => { refreshing = null; });
  await refreshing;
}

export function diyJobState(): DiyJobState {
  if (deps) void refreshDiyJob();
  return job;
}

/** Records a failed Warm up / Turn off so the pipelines status shows it. */
export const diyJobActionError = (e: unknown) => { actionError = String(e).slice(0, 300); };

/** The DIY job in the pipelines shape (what /api/live reports as `pipelines` in DIY-only mode). */
export function diyPipelineStatus(): PipelineStatus {
  const state = diyJobState();
  // Until the first read of the job, say so rather than guess.
  const phase: Phase = !deps ? 'unknown' : state.checked_at === null ? 'checking' : state.phase;
  return {
    phase,
    pipes: deps && state.checked_at !== null
      ? [{ id: state.job_id ?? '', label: LABEL, role: 'rtm', state: state.life_cycle ?? (state.active ? 'RUNNING' : 'IDLE'), update: null }]
      : [],
    failed: state.life_cycle === 'INTERNAL_ERROR' ? [LABEL] : [],
    probe_ms: null,
    queued: false,
    error: actionError ?? state.error ?? (deps ? null : 'DIY_JOB_ID is not set: the DIY decision job runs outside this app.'),
    auto_off: null,
    after_ready: { due: false, running: false, at: null },
  };
}

/** Test hook. */
export function resetDiyJobForTests(): void {
  deps = null;
  job = { job_id: null, phase: 'unknown', active: null, life_cycle: null, run_id: null, error: null, checked_at: null };
  actionError = null;
}
