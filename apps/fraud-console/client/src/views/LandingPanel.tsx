import { isNum, ms, type LandingProbe, type Live, type LiveStats } from '@/lib/api';

// How fast one payment becomes a servable feature: event_time -> Kafka ack -> Real-Time Mode writes the streaming
// online table in Lakebase (commit_time) -> the first Feature Serving read that returns it. Four probe payments per
// second on fresh keys are timed end to end; the panel shows the newest one, stage percentiles and the last few.

const STAGES = [
  { key: 'kafka', label: 'Kafka ack', color: '#94a3b8', note: 'all in-sync replicas' },
  { key: 'lakebase', label: 'Real-Time Mode -> Lakebase', color: 'var(--bank-green)', note: 'commit_time in the online table' },
  { key: 'serving', label: 'Until Feature Serving returns it', color: 'var(--navy)', note: 'commit_time -> first read that returns it' },
] as const;

/** Stage widths in ms. A missing Lakebase timestamp folds that stage into the serving stage. */
function segments(p: LandingProbe) {
  const k = p.kafka_ms ?? 0;
  const s = p.served_ms;
  const f = isNum(p.lakebase_ms) && (s === null || p.lakebase_ms <= s) ? p.lakebase_ms : null;
  return {
    kafka: k,
    lakebase: f !== null ? Math.max(0, f - k) : 0,
    serving: s !== null ? Math.max(0, s - Math.max(f ?? k, k)) : 0,
    total: s,
  };
}

function Bar({ p, scale, tall }: { p: LandingProbe; scale: number; tall?: boolean }) {
  const seg = segments(p);
  const w = (v: number) => `${Math.max(0, Math.min(100, (v / scale) * 100))}%`;
  return (
    <div className={`flex w-full overflow-hidden rounded-md bg-neutral-100 ${tall ? 'h-7' : 'h-2.5'}`}>
      {STAGES.map((st) => (
        <div key={st.key} style={{ width: w(seg[st.key]), background: st.color }}
          className="h-full transition-[width] duration-300" title={`${st.label}: ${Math.round(seg[st.key])} ms`} />
      ))}
    </div>
  );
}

function Row({ label, note, p50, p95, color }: { label: string; note: string; p50: number | null; p95: number | null; color: string }) {
  return (
    <tr className="border-t border-[var(--bank-line)]">
      <td className="py-1.5 pr-2">
        <span className="mr-1.5 inline-block h-2 w-2 rounded-sm align-middle" style={{ background: color }} />
        <b className="font-semibold">{label}</b>
        <span className="block pl-3.5 text-[10.5px] text-neutral-400">{note}</span>
      </td>
      <td className="py-1.5 text-right">{ms(p50)}</td>
      <td className="py-1.5 text-right text-[14px] font-semibold text-[var(--navy)]">{ms(p95)}</td>
    </tr>
  );
}

export function LandingPanel({ live, warming }: { live: Live | null; warming: boolean }) {
  const running = !!live?.traffic.running;
  const fromLast = !running && !live?.landing.length && !!live?.last_run?.landing?.length;
  const rows = (fromLast ? live?.last_run?.landing : live?.landing) ?? [];
  const stats: LiveStats | undefined = fromLast ? live?.last_run?.stats : live?.stats;
  const latest = rows.find((p) => p.served_ms !== null);
  const scale = Math.max(200, ...rows.map((p) => p.served_ms ?? 0));
  const latestSeg = latest ? segments(latest) : null;

  return (
    <div className="xr flex flex-col rounded-2xl border border-[var(--bank-line)] bg-white p-4 shadow-sm">
      <span className="xr-label">Kafka -&gt; Real-Time Mode -&gt; Lakebase -&gt; Feature Serving</span>
      <div className="text-[12px] font-semibold uppercase tracking-wide text-neutral-400">From payment to servable feature</div>
      <div className="text-[11.5px] text-neutral-500">
        Each probe payment updates <code>customer_txn_count_5m</code> for a new key, timed from its own event_time.
        {fromLast && <span className="ml-1 text-neutral-400">Last run.</span>}
      </div>

      {/* The newest probe, stage by stage */}
      <div className="mt-3 rounded-xl bg-[#f6f4f0] px-3 py-3">
        <div className="flex items-baseline justify-between">
          <span className="text-[11px] font-semibold uppercase tracking-wide text-neutral-500">Newest payment</span>
          <span className="tabular text-[24px] font-semibold leading-none text-[var(--navy)]">
            {latest ? ms(latest.served_ms) : '-'}<span className="ml-1 text-[11px] font-normal text-neutral-500">to servable</span>
          </span>
        </div>
        <div className="mt-2.5">
          {latest ? <Bar p={latest} scale={Math.max(latest.served_ms ?? 0, 1)} tall /> : <div className="h-7 rounded-md bg-neutral-100" />}
        </div>
        <div className="tabular mt-1.5 grid grid-cols-3 gap-2 text-[10.5px] text-neutral-500">
          {STAGES.map((st) => (
            <div key={st.key}>
              <span className="mr-1 inline-block h-2 w-2 rounded-sm align-middle" style={{ background: st.color }} />
              {st.label} <b className="text-neutral-700">{latestSeg ? `${Math.round(latestSeg[st.key])} ms` : '-'}</b>
            </div>
          ))}
        </div>
      </div>

      {/* Percentiles per milestone, measured from event_time */}
      <table className="tabular mt-3 w-full text-[12px]">
        <thead className="text-[10.5px] uppercase tracking-wide text-neutral-400">
          <tr><th className="pb-1 text-left font-semibold">Event -&gt; milestone, {fromLast ? 'last run' : 'last 60 s'}</th><th className="pb-1 text-right font-semibold">p50</th><th className="pb-1 text-right font-semibold">p95</th></tr>
        </thead>
        <tbody>
          <Row label="In Kafka" note="producer ack, all in-sync replicas" p50={stats?.kafka_p50 ?? null} p95={stats?.kafka_p95 ?? null} color={STAGES[0].color} />
          <Row label="In Lakebase" note="Real-Time Mode commit_time" p50={stats?.freshness_p50 ?? null} p95={stats?.freshness_p95 ?? null} color={STAGES[1].color} />
          <Row label="Servable" note="first Feature Serving read that returns it" p50={stats?.served_p50 ?? null} p95={stats?.served_p95 ?? null} color={STAGES[2].color} />
        </tbody>
      </table>

      {/* The last few probes */}
      <div className="mt-3 text-[11px] font-semibold uppercase tracking-wide text-neutral-400">Recent probe payments</div>
      <div className="mt-1 flex flex-1 flex-col gap-1.5">
        {rows.map((p, i) => (
          <div key={p.key} className={`tabular grid grid-cols-[64px_1fr_56px] items-center gap-2 text-[11px] ${i === 0 && !fromLast ? 'fc-flash' : ''}`}>
            <span className="text-neutral-400">{new Date(p.at).toLocaleTimeString([], { hour12: false })}</span>
            {p.missing ? <span className="text-amber-700">not served within 30 s</span> : <Bar p={p} scale={scale} />}
            <span className="text-right font-semibold text-neutral-700">{p.missing ? '-' : ms(p.served_ms)}</span>
          </div>
        ))}
        {!rows.length && (
          <div className="py-6 text-center text-[12px] text-neutral-400">
            {warming ? 'Warming the pipeline. Probe payments start in a few seconds.' : 'Start live traffic to time probe payments end to end.'}
          </div>
        )}
      </div>
      <div className="mt-2 text-[10.5px] text-neutral-400">
        Servable is an upper bound: Feature Serving is read again as soon as the previous read returns.
      </div>
    </div>
  );
}
