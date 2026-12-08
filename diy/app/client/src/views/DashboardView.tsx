import { useMemo, useState } from 'react';
import { Play, Square, Radio, Zap, Gauge, Flame, LoaderCircle, CircleCheck, Power, ShieldAlert, Timer, Database } from 'lucide-react';
import { api, DECISION_STYLE, money, ms, PAYMENT_LABEL, type DiyDecision, type DiyStats, type Decision, type MapView } from '@/lib/api';
import { diySignals, SIGNAL_COLUMNS } from '@/lib/featureSignals';
import { FeatureSignalsCard } from '@/views/FeatureSignalsCard';
import { TryPanel } from '@/views/TryPanel';
import { useLive } from '@/lib/useLive';
import { DiyLandingPanel } from '@/views/DiyLandingPanel';
import { DiyCustomerPanel, DiyNotice, Reasons } from '@/views/diyParts';
import { diyStartingLine } from '@/lib/diyReadiness';

// Live stream. The app generates payments and writes each one to Kafka; the DIY job (Spark Real-Time Mode) scores them
// in-stream and writes decisions to Lakebase, which this page reads back. The right column times each payment from its
// own event_time to the Lakebase commit (DiyLandingPanel).

const ORDER: Decision[] = ['APPROVE', 'STEP_UP', 'DECLINE'];

function Kpi({ icon, label, value, sub, accent, xr }: { icon: React.ReactNode; label: string; value: string; sub?: string; accent?: string; xr?: string }) {
  return (
    <div className="xr rounded-2xl border border-[var(--bank-line)] bg-white p-4 shadow-sm">
      {xr && <span className="xr-label">{xr}</span>}
      <div className="flex items-center gap-2 text-[11px] font-semibold uppercase tracking-wide text-neutral-400">{icon}{label}</div>
      <div className="tabular mt-1 text-[26px] font-semibold tracking-tight" style={{ color: accent ?? 'var(--bank-ink)' }}>{value}</div>
      {sub && <div className="text-[11.5px] text-neutral-500">{sub}</div>}
    </div>
  );
}

function Card({ title, sub, children, xr }: { title: string; sub?: string; children: React.ReactNode; xr?: string }) {
  return (
    <div className="xr rounded-2xl border border-[var(--bank-line)] bg-white p-4 shadow-sm">
      {xr && <span className="xr-label">{xr}</span>}
      <div className="mb-1 flex items-baseline justify-between gap-3">
        <span className="text-[12px] font-semibold uppercase tracking-wide text-neutral-400">{title}</span>
        {sub && <span className="text-[11px] text-neutral-400">{sub}</span>}
      </div>
      {children}
    </div>
  );
}

/** Payments per second for the last 60 s, stacked by decision. */
function VolumeChart({ volume }: { volume: MapView<DiyDecision>['volume'] }) {
  const W = 560, H = 150, PAD = 26;
  const totals = volume.map((v) => v.APPROVE + v.STEP_UP + v.DECLINE + v.unscored);
  const max = Math.max(5, ...totals);
  const bw = (W - PAD - 6) / 60;
  const y = (v: number) => H - 16 - (v / max) * (H - 30);
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="h-[150px] w-full">
      {[0, 0.5, 1].map((g) => (
        <g key={g}>
          <line x1={PAD} x2={W - 6} y1={y(max * g)} y2={y(max * g)} stroke="rgba(11,46,79,0.08)" />
          <text x={PAD - 5} y={y(max * g) + 3} textAnchor="end" fontSize="9.5" fill="#999">{Math.round(max * g)}</text>
        </g>
      ))}
      {volume.map((v, i) => {
        let base = 0;
        return (
          <g key={v.t}>
            {[...ORDER, 'unscored' as const].map((k) => {
              const n = v[k];
              if (!n) return null;
              const y0 = y(base), y1 = y(base + n);
              base += n;
              return <rect key={k} x={PAD + i * bw + 0.5} y={y1} width={Math.max(1, bw - 1)} height={y0 - y1} fill={k === 'unscored' ? '#cbd5e1' : DECISION_STYLE[k].color} />;
            })}
          </g>
        );
      })}
      <text x={W - 6} y={H - 3} textAnchor="end" fontSize="9.5" fill="#999">now</text>
      <text x={PAD} y={H - 3} fontSize="9.5" fill="#999">-60 s</text>
    </svg>
  );
}

/** fraud_probability histogram for the last 60 s (10 bins), stacked by decision. */
function RiskHistogram({ bins }: { bins: MapView<DiyDecision>['risk_histogram'] }) {
  const W = 400, H = 150, PAD = 26;
  const max = Math.max(1, ...bins.map((b) => b.APPROVE + b.STEP_UP + b.DECLINE));
  const bw = (W - PAD - 6) / bins.length;
  // sqrt scale: approvals dwarf the flagged tail on a linear axis
  const y = (v: number) => H - 16 - Math.sqrt(v / max) * (H - 30);
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="h-[150px] w-full">
      <line x1={PAD} x2={W - 6} y1={y(0)} y2={y(0)} stroke="rgba(11,46,79,0.15)" />
      {bins.map((b, i) => ({ ...b, lo: i / 10, x: PAD + i * bw })).map((b) => {
        let base = 0;
        return (
          <g key={b.lo}>
            {ORDER.map((k) => {
              const n = b[k];
              if (!n) return null;
              const y0 = y(base), y1 = y(base + n);
              base += n;
              return <rect key={k} x={b.x + 2} y={y1} width={bw - 4} height={y0 - y1} fill={DECISION_STYLE[k].color} />;
            })}
            <text x={b.x + bw / 2} y={H - 3} textAnchor="middle" fontSize="9.5" fill="#999">{b.lo.toFixed(1)}</text>
          </g>
        );
      })}
      <text x={PAD - 5} y={y(max) + 3} textAnchor="end" fontSize="9.5" fill="#999">{max}</text>
    </svg>
  );
}

type FlagRow = DiyDecision;

/** Flagged payments: the reasons column, and a click on a row selects its customer. */
function FlaggedCard({ rows, ready, selected, onPick, emptyText }: { rows: FlagRow[]; ready: boolean; selected: string | null; onPick: (id: string) => void; emptyText?: string }) {
  return (
    <div className="xr flex flex-col overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm lg:flex-1">
      <span className="xr-label">STEP_UP + DECLINE, last 2 min</span>
      <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
        Flagged payments <span className="font-normal normal-case tracking-normal">· step-up and decline, last 2 min</span>
      </div>
      {/* On desktop the scroll area is absolutely positioned, so the table never sets the row height. */}
      <div className="relative lg:min-h-[220px] lg:flex-1">
        <div className="max-h-[420px] overflow-auto lg:absolute lg:inset-0 lg:max-h-none">
          <table className="w-full whitespace-nowrap text-[12px]">
            <thead className="sticky top-0 bg-neutral-50 text-left text-[11px] uppercase tracking-wide text-neutral-400">
              <tr>
                <th className="px-2.5 py-2 font-semibold">Time</th>
                <th className="px-2.5 py-2 font-semibold">Customer</th>
                <th className="px-2.5 py-2 font-semibold">Payment</th>
                <th className="px-2.5 py-2 font-semibold">Corridor</th>
                <th className="px-2.5 py-2 text-right font-semibold">Amount</th>
                <th className="px-2.5 py-2 text-right font-semibold">P(fraud)</th>
                <th className="px-2.5 py-2 font-semibold">Reasons</th>
                <th className="px-2.5 py-2 text-right font-semibold">Decision</th>
              </tr>
            </thead>
            <tbody className="tabular">
              {rows.map((d) => (
                <tr key={d.txn_id} onClick={() => onPick(d.customer_id)}
                  className={`cursor-pointer border-t border-[var(--bank-line)] hover:bg-neutral-50${selected === d.customer_id ? ' bg-[var(--bank-soft,#f4f8fb)]' : ''}`}>
                  <td className="px-2.5 py-1.5 text-neutral-500">{new Date(d.at).toLocaleTimeString([], { hour12: false })}</td>
                  <td className="px-2.5 py-1.5 font-mono text-[11.5px]">{d.customer_id}</td>
                  <td className="px-2.5 py-1.5">{PAYMENT_LABEL[d.payment_type] ?? d.payment_type}</td>
                  <td className="px-2.5 py-1.5">{d.origin} -&gt; {d.dest}</td>
                  <td className="px-2.5 py-1.5 text-right">{money(d.amount)}</td>
                  <td className="px-2.5 py-1.5 text-right">{d.p !== null ? `${(d.p * 100).toFixed(1)}%` : '-'}</td>
                  <td className="max-w-[260px] truncate px-2.5 py-1.5 text-[11px] text-neutral-500"><Reasons reasons={d.reasons} max={3} /></td>
                  <td className="px-2.5 py-1.5 text-right">
                    {d.decision && <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[d.decision].bg, color: DECISION_STYLE[d.decision].fg }}>{DECISION_STYLE[d.decision].label}</span>}
                  </td>
                </tr>
              ))}
              {!rows.length && (
                <tr><td colSpan={8} className="px-2.5 py-8 text-center text-neutral-400">{emptyText ?? (ready ? 'Start live traffic to stream payments.' : 'Warm up the DIY job, then start live traffic to stream payments.')}</td></tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

export function DashboardView() {
  const { live, setLive, error, toggleTraffic } = useLive(300);
  const [actionError, setActionError] = useState('');
  const [eps, setEps] = useState(25);
  const [busy, setBusy] = useState(false);
  const [pipeBusy, setPipeBusy] = useState(false);
  const [picked, setPicked] = useState<string | null>(null);

  const toggle = async () => {
    setBusy(true);
    setActionError(await toggleTraffic(eps));
    setBusy(false);
  };

  // Step 1, Warm up: start the DIY job. It stays off between demos to save cost.
  const pipeAction = async (on: boolean) => {
    setPipeBusy(true);
    setActionError('');
    try {
      const pipelines = on ? await api.warmUp() : await api.turnOff();
      setLive((l) => (l ? { ...l, pipelines } : l));
    } catch (e) {
      setActionError(String(e));
    }
    setPipeBusy(false);
  };

  const trafficOn = !!live?.traffic.running;
  const s = live?.stats;
  const diy = live?.diy;
  const ds: DiyStats | undefined = diy?.stats;
  const dview = diy?.view;
  const flagged: FlagRow[] = useMemo(() => (dview?.flagged ?? []).slice(0, 25), [dview]);
  const selected = picked ?? flagged[0]?.customer_id ?? null;
  const diyJobId = diy?.job?.job_id ?? null;
  // The DIY scoring service is starting: say so, with the elapsed time, instead of "start live traffic".
  const diyStart = diyStartingLine(diy?.job);

  const pipes = live?.pipelines;
  const phase = pipes?.phase ?? 'checking';
  // 'unknown' means the app could not read the job; Start stays usable then, the server reports any real error.
  const ready = phase === 'ready' || phase === 'unknown';
  const autoOff = pipes?.auto_off;
  const autoOffNote = autoOff ? ` It turns off on its own after ${autoOff.idle_min} min with no activity.` : '';
  const autoOffDone = autoOff?.turned_off_at
    ? `Turned off automatically at ${new Date(autoOff.turned_off_at).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })} after ${autoOff.idle_min} min with no activity. `
    : '';
  const pipeNote = !diyJobId && phase === 'unknown'
    ? 'The DIY job runs outside this app (DIY_JOB_ID is not set). Start traffic once its decisions are arriving.'
    : {
      checking: 'Checking the DIY job...',
      off: `${autoOffDone}Step 1: warm up the DIY job. It runs a Spark Real-Time Mode job on classic compute, and it stays off between demos to save cost.`,
      starting: `${diyStart ?? 'Starting the DIY job'}. Start live traffic when it is ready; payments sent before then are not scored.`,
      stopping: 'Cancelling the DIY job runs.',
      ready: trafficOn ? 'DIY job running' : `Step 2: start live traffic. The DIY job runs until you press Turn off DIY job.${autoOffNote}`,
      unknown: 'Could not read the DIY job.',
    }[phase];
  // The DIY job's own read error shows in the DIY notice; a missing DIY_JOB_ID is explained in the note above.
  const pipeError = pipes?.failed.length ? `Failed to start: ${pipes.failed.join(', ')}. Press Warm up to retry.` : pipes?.error;
  const errorText = actionError || error || live?.traffic.error || s?.customers_error || (diyJobId ? pipeError : '') || '';
  const diyStatusText = diy ? ({ ok: 'Writing', waiting: 'Waiting', error: 'Error', off: 'Off' } as const)[diy.status] : '-';
  const diyAgo = diy?.last_ok_at ? Math.max(0, Math.round((Date.now() - diy.last_ok_at) / 1000)) : null;

  return (
    <div className="fc-live mx-auto w-full max-w-7xl px-6 py-7">
      <div className="mb-5 flex flex-col items-start gap-4">
        <div>
          <div className="text-[11px] font-semibold uppercase tracking-[0.2em] text-[var(--bank-green)]">DIY real-time path</div>
          <h1 className="text-[24px] font-semibold tracking-tight">Every payment decided in-stream, with the reasons</h1>
          <p className="mt-1 max-w-3xl text-[13px] leading-[1.55] text-neutral-500">
            This app generates Lakeshore Bank payments and writes each one to Kafka on Amazon MSK. A Spark Real-Time Mode job
            reads the topic, scores every payment in-stream and upserts the decision into Lakebase with the reasons it was
            flagged. Decision latency is Spark&apos;s processing time; produce -&gt; visible is the time from the Kafka write to
            this app reading the decision back from Lakebase.
          </p>
          <p className="mt-1 max-w-3xl text-[12px] text-neutral-400">
            Traffic is simulated: real customer ids from the customers table, synthetic amounts and corridors, with card
            testing, account takeover and amount spike scenarios mixed in. The decisions are the DIY job&apos;s, read back from Lakebase.
          </p>
        </div>
        <div className="flex flex-col items-start gap-1.5">
          <div className="flex flex-wrap items-center gap-2 whitespace-nowrap">
            {phase === 'ready' ? (
              <span className="flex items-center gap-1.5 rounded-xl border border-[var(--bank-line)] bg-white px-3 py-2 text-[13px] font-semibold text-[var(--bank-green)]">
                <CircleCheck size={14} /> DIY job running
              </span>
            ) : (
              <button
                onClick={() => void pipeAction(true)}
                disabled={pipeBusy || !live || phase === 'starting' || phase === 'checking'}
                title="The DIY scoring service takes 5-8 min to start"
                className="flex items-center gap-2 rounded-xl px-4 py-2 text-[13px] font-semibold text-white shadow-sm disabled:opacity-60"
                style={{ background: 'var(--red)' }}
              >
                {phase === 'starting' || pipeBusy
                  ? <><LoaderCircle size={14} className="animate-spin" /> Warming up...</>
                  : <><Flame size={14} /> Warm up DIY job</>}
              </button>
            )}
            <select
              value={eps}
              onChange={(e) => setEps(Number(e.target.value))}
              disabled={trafficOn}
              aria-label="Payments per second"
              className="rounded-xl border border-[var(--bank-line)] bg-white px-3 py-2 text-[13px]"
            >
              {[5, 10, 25, 50, 100].map((v) => <option key={v} value={v}>{v} payments/s</option>)}
            </select>
            <button
              onClick={() => void toggle()}
              disabled={busy || !live || (!trafficOn && !ready)}
              title={!trafficOn && !ready ? 'Warm up the DIY job first' : undefined}
              className="flex items-center gap-2 rounded-xl px-4 py-2 text-[13px] font-semibold shadow-sm disabled:opacity-50"
              style={trafficOn ? { background: 'var(--navy)', color: 'white' } : ready
                ? { background: 'var(--red)', color: 'white' }
                : { background: 'white', color: 'var(--navy)', border: '1px solid var(--bank-line)' }}
            >
              {busy
                ? trafficOn ? <><Square size={14} /> Stopping...</> : <><Play size={14} /> Connecting to Kafka...</>
                : trafficOn ? <><Square size={14} /> Stop traffic</> : <><Play size={14} /> Start live traffic</>}
            </button>
            {/* The only way the app stops the job; it also stops any live traffic. */}
            <button
              onClick={() => void pipeAction(false)}
              disabled={pipeBusy || !live || !(phase === 'ready' || phase === 'starting')}
              title="Cancels the DIY job runs"
              className="flex items-center gap-2 rounded-xl border border-[var(--bank-line)] bg-white px-4 py-2 text-[13px] font-semibold text-[var(--navy)] shadow-sm disabled:opacity-50"
            >
              {phase === 'stopping'
                ? <><LoaderCircle size={14} className="animate-spin" /> Turning off...</>
                : <><Power size={14} /> Turn off DIY job</>}
            </button>
          </div>
          <div className="text-left text-[11.5px] leading-[1.45] text-neutral-500">{pipeNote}</div>
        </div>
      </div>

      <DiyNotice diy={diy} />
      {errorText && (
        <div className="mb-4 rounded-xl border border-red-200 bg-red-50 px-4 py-2.5 text-[12.5px] text-red-700">{errorText}</div>
      )}

      <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
        <Kpi icon={<Radio size={13} />} label="Payments" value={s ? s.produced_per_s.toFixed(1) : '-'} xr="App -> Kafka"
          sub={trafficOn ? `per second · ${live?.traffic.ends_in_s ?? 0}s left` : 'per second · traffic stopped'} />
        <Kpi icon={<ShieldAlert size={13} />} label="Flagged, 2 min" value={String(ds?.flagged_120s ?? 0)} accent="var(--red)" xr="DIY decision"
          sub={`${ds?.decisions_120s.STEP_UP ?? 0} step-up · ${ds?.decisions_120s.DECLINE ?? 0} decline`} />
        <Kpi icon={<Zap size={13} />} label="Decision latency p95" value={ms(ds?.latency_p95)} xr="Spark Real-Time Mode, in-stream"
          sub={`p50 ${ms(ds?.latency_p50)} · ${ds?.latency_n ?? 0} decisions, 60 s`} />
        <Kpi icon={<Database size={13} />} label="Decisions, 60 s" value={String(ds?.decisions_60s ?? 0)} xr="Lakebase decisions table"
          sub={`${ds?.matched_60s ?? 0} for payments this app produced`} />
        <Kpi icon={<Timer size={13} />} label="Produce -> visible p95" value={ms(ds?.visible_p95)} accent="var(--bank-green)" xr="Kafka -> Spark -> Lakebase"
          sub={ds?.visible_n ? `p50 ${ms(ds?.visible_p50)} · ${ds.visible_n} matched` : 'start traffic to measure'} />
        <Kpi icon={<Gauge size={13} />} label="DIY decisions" value={diyStatusText} xr="DIY Lakebase"
          sub={diy?.status === 'ok' && diyAgo !== null ? `last read ${diyAgo}s ago` : diy?.detail ?? ''} />
      </div>

      <div className="mt-3 grid grid-cols-1 gap-3 lg:grid-cols-[1.4fr_1fr]">
        <Card title="Payment volume, last 60 s" sub="per second, by decision" xr="DIY decisions">
          <VolumeChart volume={dview?.volume ?? []} />
          <div className="legend mt-1">
            {ORDER.map((k) => <span key={k}><i style={{ background: DECISION_STYLE[k].color }} />{DECISION_STYLE[k].label}</span>)}
          </div>
        </Card>
        <Card title="Risk score distribution, last 60 s" sub="fraud_probability" xr="model output">
          <RiskHistogram bins={dview?.risk_histogram ?? Array.from({ length: 10 }, () => ({ APPROVE: 0, STEP_UP: 0, DECLINE: 0 }))} />
        </Card>
      </div>

      {/* The flagged table and the customer panel on the left, the latency panel on the right. Both columns stretch to the taller one. */}
      <div className="mt-3 grid grid-cols-1 items-stretch gap-3 lg:grid-cols-[1.4fr_1fr]">
        <div className="flex min-w-0 flex-col gap-3">
          <FlaggedCard rows={flagged} ready={ready} selected={selected} onPick={setPicked} emptyText={diyStart ?? undefined} />
          <DiyCustomerPanel customerId={selected} />
        </div>
        <DiyLandingPanel diy={diy} />
      </div>

      <FeatureSignalsCard
        title="Features behind each flag"
        sub="the per-customer state the job scored, before this payment updated it"
        columns={SIGNAL_COLUMNS}
        rows={flagged.map((d) => ({ txn_id: d.txn_id, at: d.at, customer_id: d.customer_id, amount: d.amount, decision: d.decision, signals: diySignals(d) }))}
        emptyText={ready ? 'Flagged payments and their features show here.' : 'Warm up the DIY job, then start live traffic.'}
      />

      <TryPanel ready={ready} />
    </div>
  );
}
