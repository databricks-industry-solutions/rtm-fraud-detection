import type { DiyLive, DiyLandingRow } from '@/lib/api';
import { StagedLatencyPanel, type StageDef, type StageMs } from '@/views/StagedLatencyPanel';
import { diyStartingLine } from '@/lib/diyReadiness';

// DIY twin of LandingPanel: every payment the app produces is timed through the DIY job's own timestamps.
// event_ts -> kafka_ts (broker), kafka_ts -> decision_ts (Spark, in-stream scoring), decision_ts -> commit_ts (the
// managed sink's Lakebase commit). The server computes the stage math (server/diy.ts, diyLanding); this only draws it.

const STAGES: readonly StageDef[] = [
  { key: 'kafka', label: 'Kafka ack', color: '#94a3b8' },
  { key: 'scoring', label: 'Scored (Real-Time Mode)', color: '#f59e0b' },
  { key: 'lakebase', label: 'In Lakebase', color: 'var(--bank-green)' },
];

const segs = (r: DiyLandingRow): StageMs => ({ kafka: r.kafka_ms, scoring: r.scoring_ms, lakebase: r.lakebase_ms });

export function DiyLandingPanel({ diy, className }: { diy: DiyLive | undefined; className?: string }) {
  const landing = diy?.landing;
  const newest = landing?.newest ?? null;
  const m = landing?.milestones;
  const rows = landing?.recent ?? [];
  const emptyText = !diy?.enabled
    ? 'DIY decisions are not read: DIY_LAKEBASE_ENDPOINT is not set.'
    : diyStartingLine(diy.job) ?? (diy.status === 'waiting'
      ? 'Waiting for the DIY job to write its first decisions.'
      : 'Start live traffic to stream payments through the DIY job.');

  return (
    <StagedLatencyPanel
      className={className}
      xr="Kafka -> Spark Real-Time Mode -> Lakebase"
      title="FROM PAYMENT TO DECISION IN LAKEBASE"
      description="Each payment is scored in-stream by the DIY Real-Time Mode job and upserted to Lakebase by the managed sink, timed from its own event_time."
      stages={STAGES}
      newest={{ headline: newest?.total_ms ?? null, unit: 'to Lakebase', segs: newest ? segs(newest) : null }}
      milestoneHeading={`Event -> milestone, last 60 s${landing ? ` · ${landing.n} payments` : ''}`}
      milestones={[
        { label: 'In Kafka', note: 'producer ack', color: STAGES[0].color, p50: m?.in_kafka_p50 ?? null, p95: m?.in_kafka_p95 ?? null },
        { label: 'Scored', note: 'state + rules + model, in-stream', color: STAGES[1].color, p50: m?.scored_p50 ?? null, p95: m?.scored_p95 ?? null },
        { label: 'In Lakebase', note: 'managed sink commit', color: STAGES[2].color, p50: m?.in_lakebase_p50 ?? null, p95: m?.in_lakebase_p95 ?? null },
      ]}
      recentHeading="Recent DIY decisions"
      rows={rows.map((r, i) => ({ key: r.key, at: r.at, segs: segs(r), total: r.total_ms, flash: i === 0 }))}
      rowScale={Math.max(100, ...rows.map((r) => r.total_ms ?? 0))}
      emptyText={emptyText}
      footnote="Measured from the job's own timestamps: kafka_ts (broker), decision_ts (per-row clock at scoring), commit_ts (Lakebase clock_timestamp())."
    />
  );
}
