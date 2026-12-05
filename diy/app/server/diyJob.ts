// ---------------------------------------------------------------------------
// The DIY decision job (DIY_JOB_ID): a long-running Spark Real-Time Mode job on classic compute. Warm up starts a run
// unless one is active; Turn off cancels every active run. The job is the only DIY resource this app controls. The
// DIY Lakebase project scales to zero on its own, so nothing here touches its compute.
// The job state is reported as the Live stream's `pipelines` status, which the Warm up and Turn off controls read.
//
// Ready is not "RUNNING". A run takes minutes to start (cluster, model load, state seed) and its Kafka reader starts at
// "latest", so the DIY track is ready only when the scoring service has written its heartbeat (RTM_03 `service_status`)
// at or after this run's start. An older heartbeat belongs to an earlier run.
// ---------------------------------------------------------------------------

/** The scoring service's ready heartbeat (diy.ts serviceHeartbeat). `ready_at` is epoch ms. */
export interface DiyHeartbeat { ready_at: number; job_run_id: string | null }

export type Phase = 'checking' | 'off' | 'starting' | 'ready' | 'stopping' | 'unknown';

/** Turn the job off on its own after idleMs with no user activity, unless busy() (live traffic is running). */
export interface DiyAutoOff {
  idleMs: number;
  lastActivity: () => number; // epoch ms of the last user action (server.ts)
  busy: () => boolean;
  before?: () => void; // e.g. stop live traffic first
}

export interface DiyJobDeps {
  api: <T>(method: string, path: string, body?: unknown) => Promise<T>; // app service principal
  jobId: string;
  /** Reads the heartbeat. Left out: the heartbeat cannot be read, so a RUNNING run counts as ready (the older rule). */
  heartbeat?: () => Promise<DiyHeartbeat | null>;
  autoOff?: DiyAutoOff;
}

/** The DIY track's status as /api/live reports it (`pipelines`): one job, one phase. */
export interface AutoOffStatus { idle_min: number; turned_off_at: number | null; off_in_s: number | null }
export interface DiyPipelineStatus {
  phase: Phase;
  pipes: { id: string; label: string; state: string }[];
  failed: string[];
  error: string | null;
  auto_off: AutoOffStatus | null; // null when auto-off is disabled
}
/** One run from the Jobs API. life_cycle_state: QUEUED, PENDING, RUNNING, TERMINATING, TERMINATED or INTERNAL_ERROR. */
export type Run = { run_id: number; start_time?: number; state?: { life_cycle_state?: string; result_state?: string } };

export interface DiyJobState {
  job_id: string | null;
  phase: Phase;
  active: boolean | null; // null until the first read
  life_cycle: string | null; // of the newest active run
  run_id: number | null;
  started_at: number | null; // the newest active run's start, epoch ms (the clock for "starting ... elapsed")
  ready_at: number | null; // the scoring service's heartbeat for that run, once it has written one
  error: string | null;
  checked_at: number | null;
}

// Re-read every 10 s once the job is running or off, and every 2 s while it is starting or stopping (the UI waits on it).
const REFRESH_IDLE_MS = 10_000;
const REFRESH_BUSY_MS = 2_000;
const LABEL = 'DIY decision job';

let deps: DiyJobDeps | null = null;
let job: DiyJobState = { job_id: null, phase: 'unknown', active: null, life_cycle: null, run_id: null, started_at: null, ready_at: null, error: null, checked_at: null };
let refreshing: Promise<void> | null = null;
let actionError: string | null = null;
let readyRunId: number | null = null; // the run whose heartbeat already passed: it stays ready without more reads
let lastHeartbeat: DiyHeartbeat | null = null;
let turnedOffAt: number | null = null; // when auto-off last turned the job off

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
  if (active.length) return { started: false, run_id: newestRun(active)?.run_id ?? active[0].run_id };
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

/** The newest active run (the one the phase is about). */
export function newestRun(runs: Run[]): Run | undefined {
  return [...runs].sort((a, b) => (b.start_time ?? 0) - (a.start_time ?? 0) || b.run_id - a.run_id)[0];
}

const allTerminating = (runs: Run[]) => runs.every((r) => r.state?.life_cycle_state === 'TERMINATING');

/** A run is ready when the service wrote its heartbeat at or after the run started. Missing start time: not ready. */
export function isRunReady(run: Run, hb: DiyHeartbeat | null): boolean {
  return !!hb && typeof run.start_time === 'number' && hb.ready_at >= run.start_time;
}

// >>> how:app_diy_ready
/**
 * The DIY phase from the active runs and the scoring service's heartbeat (pure).
 *   no active run                         -> off
 *   every active run is terminating       -> stopping
 *   heartbeat undefined (not readable)    -> ready when a run is RUNNING (the older rule)
 *   heartbeat at/after the newest run's start -> ready
 *   otherwise (run active, no fresh heartbeat) -> starting
 */
export function diyPhase(runs: Run[], heartbeat?: DiyHeartbeat | null): Phase {
  if (!runs.length) return 'off';
  if (allTerminating(runs)) return 'stopping';
  if (heartbeat === undefined) return runs.some((r) => r.state?.life_cycle_state === 'RUNNING') ? 'ready' : 'starting';
  const run = newestRun(runs);
  return run && isRunReady(run, heartbeat) ? 'ready' : 'starting';
}
// <<< how:app_diy_ready

async function readHeartbeat(d: DiyJobDeps): Promise<{ hb: DiyHeartbeat | null | undefined; error: string | null }> {
  if (!d.heartbeat) return { hb: undefined, error: null };
  try {
    return { hb: await d.heartbeat(), error: null };
  } catch (e) {
    return { hb: null, error: `could not read the DIY scoring service heartbeat: ${String(e).slice(0, 200)}` };
  }
}

/** Re-read the job's active runs and the scoring service's heartbeat (at most every REFRESH_MS unless forced). */
export async function refreshDiyJob(force = false): Promise<void> {
  if (!deps) return;
  const settled = job.phase === 'ready' || job.phase === 'off';
  if (!force && job.checked_at !== null && Date.now() - job.checked_at < (settled ? REFRESH_IDLE_MS : REFRESH_BUSY_MS)) return;
  refreshing ??= (async () => {
    try {
      const d = need();
      const runs = await activeRuns(d);
      const run = newestRun(runs);
      let phase: Phase;
      let error: string | null = null;
      if (!runs.length) {
        readyRunId = null;
        lastHeartbeat = null;
        phase = 'off';
      } else if (run && run.run_id === readyRunId && !allTerminating(runs)) {
        phase = 'ready'; // this run's heartbeat already passed
      } else {
        const read = await readHeartbeat(d);
        error = read.error;
        if (read.hb !== undefined) lastHeartbeat = read.hb;
        phase = diyPhase(runs, read.hb ?? (d.heartbeat ? null : undefined));
        if (phase === 'ready' && run) readyRunId = run.run_id;
      }
      const hb = lastHeartbeat && run && lastHeartbeat.ready_at >= (run.start_time ?? Infinity) ? lastHeartbeat : null;
      job = {
        job_id: d.jobId, phase, active: runs.length > 0,
        life_cycle: run?.state?.life_cycle_state ?? null, run_id: run?.run_id ?? null,
        started_at: run?.start_time ?? null, ready_at: hb?.ready_at ?? null,
        error, checked_at: Date.now(),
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

/** The DIY job's status in the shape /api/live reports as `pipelines`. */
export function diyPipelineStatus(): DiyPipelineStatus {
  const state = diyJobState();
  // Until the first read of the job, say so rather than guess.
  const phase: Phase = !deps ? 'unknown' : state.checked_at === null ? 'checking' : state.phase;
  return {
    phase,
    pipes: deps && state.checked_at !== null
      ? [{ id: state.job_id ?? '', label: LABEL, state: state.life_cycle ?? (state.active ? 'RUNNING' : 'IDLE') }]
      : [],
    failed: state.life_cycle === 'INTERNAL_ERROR' ? [LABEL] : [],
    error: actionError ?? state.error ?? (deps ? null : 'DIY_JOB_ID is not set: the DIY decision job runs outside this app.'),
    auto_off: diyAutoOffStatus(),
  };
}

/** Auto-off countdown for the banner. null when auto-off is disabled. off_in_s is null while the job is not running. */
export function diyAutoOffStatus(now = Date.now()): AutoOffStatus | null {
  const a = deps?.autoOff;
  if (!a) return null;
  const running = job.phase === 'ready' || job.phase === 'starting';
  const waiting = !running || a.busy();
  const left = a.idleMs - (now - a.lastActivity());
  return {
    idle_min: Math.round(a.idleMs / 60_000),
    turned_off_at: turnedOffAt,
    off_in_s: waiting ? null : Math.max(0, Math.ceil(left / 1000)),
  };
}

/** One auto-off pass: turn the job off when it has run idleMs with no user activity (Warm up and Turn off count as activity). */
export async function autoOffDiyJob(now = Date.now()): Promise<boolean> {
  const a = deps?.autoOff;
  if (!a || !deps || a.busy()) return false;
  if (job.phase !== 'ready' && job.phase !== 'starting') return false;
  const idle = now - a.lastActivity();
  if (idle < a.idleMs) return false;
  console.log(`[auto-off] no user activity for ${Math.round(idle / 60_000)} min: turning off the DIY job`);
  a.before?.();
  await turnOffDiyJob();
  turnedOffAt = Date.now();
  await refreshDiyJob(true);
  return true;
}

/** Test hook. */
export function resetDiyJobForTests(): void {
  deps = null;
  job = { job_id: null, phase: 'unknown', active: null, life_cycle: null, run_id: null, started_at: null, ready_at: null, error: null, checked_at: null };
  actionError = null;
  readyRunId = null;
  lastHeartbeat = null;
  turnedOffAt = null;
}
