// What the DIY track is doing while its scoring service starts. The service takes minutes after the job run starts
// (cluster, model load, state seed) and only then consumes Kafka, so the UI says so rather than "start traffic".
import type { DiyJobState } from '@/lib/api';

export const DIY_STARTING = 'DIY scoring service starting (cluster, model, state seed)… usually 5-8 min';

/** m:ss for a short span, or s for under a minute. */
export function elapsedText(ms: number): string {
  const s = Math.max(0, Math.round(ms / 1000));
  const m = Math.floor(s / 60);
  return m ? `${m}:${String(s % 60).padStart(2, '0')}` : `${s}s`;
}

/** The starting line with the elapsed time since the job run started, or null when the DIY job is not starting. */
export function diyStartingLine(job: DiyJobState | null | undefined, now = Date.now()): string | null {
  if (job?.phase !== 'starting') return null;
  return job.started_at ? `${DIY_STARTING} · ${elapsedText(now - job.started_at)} elapsed` : DIY_STARTING;
}
