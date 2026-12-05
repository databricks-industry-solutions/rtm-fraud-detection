import { isNum, type LandingProbe, type Live, type LiveStats } from '@/lib/api';
import { StagedLatencyPanel, type StageDef, type StageMs } from '@/views/StagedLatencyPanel';

// How fast one payment becomes a servable feature: event_time -> Kafka ack -> Real-Time Mode writes the streaming
// online table in Lakebase (commit_time) -> the first Feature Serving read that returns it. Four probe payments per
// second on fresh keys are timed end to end; the panel shows the newest one, stage percentiles and the last few.

const STAGES: readonly StageDef[] = [
  { key: 'kafka', label: 'Kafka ack', color: '#94a3b8' },
  { key: 'lakebase', label: 'Real-Time Mode -> Lakebase', color: 'var(--bank-green)' },
  { key: 'serving', label: 'Until Feature Serving returns it', color: 'var(--navy)' },
];

/** Stage widths in ms. A missing Lakebase timestamp folds that stage into the serving stage. */
function segments(p: LandingProbe): StageMs {
  const k = p.kafka_ms ?? 0;
  const s = p.served_ms;
  const f = isNum(p.lakebase_ms) && (s === null || p.lakebase_ms <= s) ? p.lakebase_ms : null;
  return {
    kafka: k,
    lakebase: f !== null ? Math.max(0, f - k) : 0,
    serving: s !== null ? Math.max(0, s - Math.max(f ?? k, k)) : 0,
  };
}

export function LandingPanel({ live, warming, className }: { live: Live | null; warming: boolean; className?: string }) {
  const running = !!live?.traffic.running;
  const fromLast = !running && !live?.landing.length && !!live?.last_run?.landing?.length;
  const rows = (fromLast ? live?.last_run?.landing : live?.landing) ?? [];
  const stats: LiveStats | undefined = fromLast ? live?.last_run?.stats : live?.stats;
  const latest = rows.find((p) => p.served_ms !== null);
  const scale = Math.max(200, ...rows.map((p) => p.served_ms ?? 0));

  return (
    <StagedLatencyPanel
      className={className}
      xr="Kafka -> Real-Time Mode -> Lakebase -> Feature Serving"
      title="From payment to servable feature"
      description={<>
        Each probe payment updates <code>customer_txn_count_5m</code> for a new key, timed from its own event_time.
        {fromLast && <span className="ml-1 text-neutral-400">Last run.</span>}
      </>}
      stages={STAGES}
      newest={{ headline: latest?.served_ms ?? null, unit: 'to servable', segs: latest ? segments(latest) : null }}
      milestoneHeading={`Event -> milestone, ${fromLast ? 'last run' : 'last 60 s'}`}
      milestones={[
        { label: 'In Kafka', note: 'producer ack, all in-sync replicas', color: STAGES[0].color, p50: stats?.kafka_p50 ?? null, p95: stats?.kafka_p95 ?? null },
        { label: 'In Lakebase', note: 'Real-Time Mode commit_time', color: STAGES[1].color, p50: stats?.freshness_p50 ?? null, p95: stats?.freshness_p95 ?? null },
        { label: 'Servable', note: 'first Feature Serving read that returns it', color: STAGES[2].color, p50: stats?.served_p50 ?? null, p95: stats?.served_p95 ?? null },
      ]}
      recentHeading="Recent probe payments"
      rows={rows.map((p, i) => ({
        key: p.key, at: p.at, segs: segments(p), total: p.served_ms,
        missing: p.missing ? 'not served within 30 s' : undefined,
        flash: i === 0 && !fromLast,
      }))}
      rowScale={scale}
      emptyText={warming ? 'Warming the pipeline. Probe payments start in a few seconds.' : 'Start live traffic to time probe payments end to end.'}
      footnote="Servable is an upper bound: Feature Serving is read again as soon as the previous read returns."
    />
  );
}
