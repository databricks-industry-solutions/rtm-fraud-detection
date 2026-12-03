import { useMemo, useState } from 'react';
import { Play, Square, Radio, Zap, Gauge, Flame, LoaderCircle, CircleCheck, Power, ShieldAlert, Timer, Database } from 'lucide-react';
import { api, DECISION_STYLE, money, ms, PAUSED_RE, PAYMENT_LABEL, SCENARIO_LABEL, type Decided, type Decision, type DiyDecision, type DiyStats, type Live, type MapView } from '@/lib/api';
import { useLive } from '@/lib/useLive';
import { LandingPanel } from '@/views/LandingPanel';
import { DiyCustomerPanel, DiyNotice, Reasons } from '@/views/diyParts';

// Live stream. DIY-only: the app generates payments and writes each one to Kafka; the DIY job (Spark Real-Time Mode)
// scores them in-stream and writes decisions to Lakebase, which this page reads back. With Feature Views on, the page
// also times the Feature Views path: the scorer, the Real-Time Mode feature pipelines and the online store.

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
function VolumeChart({ volume }: { volume: Live['volume'] }) {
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
function RiskHistogram({ bins }: { bins: Live['risk_histogram'] }) {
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

/** Strip chart of data freshness per probe event (commit_time - event_time from the streaming online table). */
function FreshnessChart({ points, end }: { points: { id: string; t: number; v: number }[]; end?: number }) {
  const W = 560, H = 150, PAD = 28;
  const now = end ?? Date.now();
  const span = 60_000;
  const max = Math.max(400, ...points.map((p) => p.v));
  const x = (t: number) => PAD + ((t - (now - span)) / span) * (W - PAD - 8);
  const y = (v: number) => H - 18 - (v / max) * (H - 34);
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="h-[150px] w-full">
      {[0, 200, 400, 600, 800, 1000].filter((g) => g <= max).map((g) => (
        <g key={g}>
          <line x1={PAD} x2={W - 8} y1={y(g)} y2={y(g)} stroke="rgba(11,46,79,0.08)" />
          <text x={PAD - 6} y={y(g) + 3} textAnchor="end" fontSize="9.5" fill="#999">{g}</text>
        </g>
      ))}
      {points.filter((p) => p.t > now - span).map((p) => (
        <circle key={p.id} cx={x(p.t)} cy={y(p.v)} r={2.6} fill="var(--bank-green)" opacity={0.75} />
      ))}
      <text x={W - 8} y={H - 3} textAnchor="end" fontSize="9.5" fill="#999">{end ? 'run end' : 'now'}</text>
      <text x={PAD} y={H - 3} fontSize="9.5" fill="#999">-60 s</text>
      <text x={PAD} y={10} fontSize="9.5" fill="#999">ms</text>
    </svg>
  );
}

type FlagRow = Decided & { reasons?: string[] };

const DIY_STATUS_LABEL = { ok: 'Writing', waiting: 'Waiting', error: 'Error', off: 'Off' } as const;

/** Flagged payments table. DIY: adds the reasons column, and clicking a row selects the customer. */
function FlaggedCard({ rows, diy, ready, selected, onPick }: { rows: FlagRow[]; diy: boolean; ready: boolean; selected?: string | null; onPick?: (id: string) => void }) {
  const cols = diy ? 8 : 7;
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
                {diy && <th className="px-2.5 py-2 font-semibold">Reasons</th>}
                <th className="px-2.5 py-2 text-right font-semibold">Decision</th>
              </tr>
            </thead>
            <tbody className="tabular">
              {rows.map((d) => (
                <tr key={d.txn_id} onClick={diy && onPick ? () => onPick(d.customer_id) : undefined}
                  className={`border-t border-[var(--bank-line)] hover:bg-neutral-50${diy ? ' cursor-pointer' : ''}${diy && selected === d.customer_id ? ' bg-[var(--bank-soft,#f4f8fb)]' : ''}`}>
                  <td className="px-2.5 py-1.5 text-neutral-500">{new Date(d.at).toLocaleTimeString([], { hour12: false })}</td>
                  <td className="px-2.5 py-1.5 font-mono text-[11.5px]">{d.customer_id}</td>
                  <td className="px-2.5 py-1.5" title={d.scenario ? `Simulated scenario: ${SCENARIO_LABEL[d.scenario]}` : undefined}>
                    {PAYMENT_LABEL[d.payment_type] ?? d.payment_type}
                    {d.scenario && d.scenario !== 'legit' && <span className="ml-1.5 text-[10.5px] text-neutral-400">{SCENARIO_LABEL[d.scenario]}</span>}
                  </td>
                  <td className="px-2.5 py-1.5">{d.origin} -&gt; {d.dest}</td>
                  <td className="px-2.5 py-1.5 text-right">{money(d.amount)}</td>
                  <td className="px-2.5 py-1.5 text-right">{d.p !== null ? `${(d.p * 100).toFixed(1)}%` : '-'}</td>
                  {diy && <td className="max-w-[260px] truncate px-2.5 py-1.5 text-[11px] text-neutral-500"><Reasons reasons={d.reasons} max={3} /></td>}
                  <td className="px-2.5 py-1.5 text-right">
                    {d.decision && <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[d.decision].bg, color: DECISION_STYLE[d.decision].fg }}>{DECISION_STYLE[d.decision].label}</span>}
                  </td>
                </tr>
              ))}
              {!rows.length && (
                <tr><td colSpan={cols} className="px-2.5 py-8 text-center text-neutral-400">{ready ? 'Start live traffic to stream payments.' : 'Warm up the pipelines, then start live traffic to stream payments.'}</td></tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

export function DashboardView() {
  const { live, setLive, error, points, toggleTraffic } = useLive(300);
  const [actionError, setActionError] = useState('');
  const [eps, setEps] = useState(25);
  const [busy, setBusy] = useState(false);
  const [pipeBusy, setPipeBusy] = useState(false);
  const [warmClickedAt, setWarmClickedAt] = useState(0);
  const [picked, setPicked] = useState<string | null>(null);

  const toggle = async () => {
    setBusy(true);
    setActionError(await toggleTraffic(eps));
    setBusy(false);
  };

  // Step 1, Warm up: start the DIY job (DIY-only) or the ingestion + Real-Time Mode pipelines (Feature Views).
  // They stay off between demos to save cost.
  const pipeAction = async (on: boolean) => {
    setPipeBusy(true);
    setActionError('');
    try {
      if (on) setWarmClickedAt(Date.now());
      const pipelines = on ? await api.warmUp() : await api.turnOff();
      setLive((l) => (l ? { ...l, pipelines } : l));
    } catch (e) {
      setActionError(String(e));
    }
    setPipeBusy(false);
  };

  const diyMode = live?.mode !== 'diy+fv';
  const trafficOn = !!live?.traffic.running;
  const warming = trafficOn && !!live?.traffic.warming_up;
  const last = !trafficOn ? live?.last_run ?? null : null;
  const s = live?.stats;
  // Probe timing: the last run's frozen numbers while traffic is off; nothing old during warm-up.
  const ps = warming ? undefined : last?.stats ?? s;
  const ago = last ? Math.max(0, Math.round((Date.now() - last.ended_at) / 60_000)) : 0;
  const lastLabel = !last ? '' : `last run at ${last.eps}/s · ended ${ago ? `${ago} min ago` : 'just now'}`;
  const warmNote = `warming the pipeline · probes start in ${live?.traffic.warm_left_s ?? 0}s`;
  const flaggedFv: FlagRow[] = useMemo(() => (live?.flagged ?? []).slice(0, 25), [live]);
  const diy = live?.diy;
  const ds: DiyStats | undefined = diy?.stats;
  const dview: MapView<DiyDecision> | undefined = diy?.view;
  const flaggedDiy: FlagRow[] = useMemo(() => (dview?.flagged ?? []).slice(0, 25), [dview]);
  const selected = picked ?? flaggedDiy[0]?.customer_id ?? null;
  const diyJobId = diy?.job?.job_id ?? null;

  const pipes = live?.pipelines;
  // The Feature Views endpoints are only warmed with the add-on on; DIY-only never waits on them.
  const servingWarming = !diyMode && live?.serving.status === 'WARMING';
  const power = live?.power;
  const pausingLakebase = power?.step === 'Pausing Lakebase';
  const powerStep = pausingLakebase ? null : power?.step ?? null;
  const pipePhase = pipes?.phase ?? 'checking';
  const phase = pausingLakebase ? 'stopping' : pipePhase === 'ready' && servingWarming ? 'starting' : pipePhase;
  const rtm = pipes?.pipes.filter((p) => p.role === 'rtm') ?? [];
  const rtmUp = rtm.filter((p) => p.state === 'RUNNING' && p.update === 'RUNNING').length;
  // 'unknown' means the app could not read the pipelines; Start stays usable then, the server reports any real error.
  const ready = phase === 'ready' || phase === 'unknown';
  const warmSecs = warmClickedAt && Date.now() - warmClickedAt < 600_000 ? Math.round((Date.now() - warmClickedAt) / 1000) : null;
  const autoOff = pipes?.auto_off;
  const autoOffNote = autoOff ? ` They turn off on their own after ${autoOff.idle_min} min with no activity.` : '';
  const autoOffDone = autoOff?.turned_off_at
    ? `Turned off automatically at ${new Date(autoOff.turned_off_at).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })} after ${autoOff.idle_min} min with no activity. `
    : '';
  const fvNote = {
    checking: 'Checking the live pipelines...',
    off: autoOffDone + (power?.paused
      ? 'Paused: the live pipelines, Lakebase and the serving endpoints are off to save cost. Step 1: warm up. Warming up takes about 3 minutes. If the daily batch job is due, it catches up in the background afterwards.'
      : 'Step 1: warm up the live pipelines. Warming up takes about 3 minutes. They stay off between demos to save cost.'),
    starting: pipes?.queued
      ? 'Waiting for the pipelines to finish shutting down, then warming up. This adds a few minutes.'
      : powerStep
      ? `${powerStep}, then starting the pipelines and warming the serving endpoints${warmSecs !== null ? ` · ${warmSecs}s` : ''}`
      : rtm.length && rtmUp === rtm.length && !servingWarming
      ? `Pipelines running, waiting until test events come through in under 1 s${pipes?.probe_ms != null ? ` · last one ${(pipes.probe_ms / 1000).toFixed(1)} s` : ''}${warmSecs !== null ? ` · ${warmSecs}s` : ''}`
      : `Warming up takes about 3 minutes · starting Kafka ingestion, the Real-Time Mode pipelines and the serving endpoints · ${rtmUp}/${rtm.length || '?'} pipelines running · endpoints ${servingWarming ? 'warming' : 'warm'}${warmSecs !== null ? ` · ${warmSecs}s` : ''}`,
    stopping: pausingLakebase
      ? 'Pipelines stopped. Pausing Lakebase; the serving endpoints scale to zero on their own.'
      : 'Shutting down takes about 5 minutes: the pipelines stop, then Lakebase pauses and the serving endpoints scale to zero. Press Warm up to start again as soon as they stop.',
    // After Ready, the daily batch catch-up may still run (it waits for the Real-Time Mode pipelines to settle).
    ready: (trafficOn
      ? 'Live pipelines running'
      : `Step 2: start live traffic. The pipelines stay on until you press Turn off pipelines.${autoOffNote}`)
      + (powerStep ? ` ${powerStep} in the background; 30-day features refresh when it finishes.` : ''),
    unknown: 'Could not read the live pipelines',
  }[phase];
  const diyNote = !diyJobId && phase === 'unknown'
    ? 'The DIY job runs outside this app (DIY_JOB_ID is not set). Start traffic once its decisions are arriving.'
    : {
      checking: 'Checking the DIY job...',
      off: 'Step 1: warm up the DIY job. It runs a Spark Real-Time Mode job on classic compute, and it stays off between demos to save cost.',
      starting: `Starting the DIY job${warmSecs !== null ? ` · ${warmSecs}s` : ''}. Decisions arrive a few minutes after the first run starts.`,
      stopping: 'Cancelling the DIY job runs.',
      ready: trafficOn ? 'DIY job running' : 'Step 2: start live traffic. The DIY job runs until you press Turn off DIY job.',
      unknown: 'Could not read the DIY job.',
    }[phase];
  const pipeNote = diyMode ? diyNote : fvNote;
  // The DIY job's own read error shows in the DIY notice; a missing DIY_JOB_ID is explained in the note above.
  const pipeError = pipes?.failed.length ? `Failed to start: ${pipes.failed.join(', ')}. Press Warm up to retry.` : pipes?.error ?? power?.error;
  const errorText = actionError || error || live?.traffic.error || (s?.score_error ? `Scorer: ${s.score_error}` : '') || s?.customers_error || s?.poll_error
    || (diyMode && !diyJobId ? '' : pipeError);
  const d120 = s?.decisions_120s;
  const diyStatusText = diy ? DIY_STATUS_LABEL[diy.status] : '-';
  const diyAgo = diy?.last_ok_at ? Math.max(0, Math.round((Date.now() - diy.last_ok_at) / 1000)) : null;

  const volume = diyMode ? dview?.volume ?? [] : live?.volume ?? [];
  const bins = diyMode ? dview?.risk_histogram : live?.risk_histogram;
  const flagged = diyMode ? flaggedDiy : flaggedFv;

  return (
    <div className="fc-live mx-auto w-full max-w-7xl px-6 py-7">
      <div className="mb-5 flex flex-col items-start gap-4">
        <div>
          <div className="text-[11px] font-semibold uppercase tracking-[0.2em] text-[var(--bank-green)]">{diyMode ? 'DIY real-time path' : 'Real-time path'}</div>
          <h1 className="text-[24px] font-semibold tracking-tight">
            {diyMode ? 'Every payment decided in-stream, with the reasons' : 'Every payment scored, before it moves the features'}
          </h1>
          {diyMode ? (
            <>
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
            </>
          ) : (
            <>
              <p className="mt-1 max-w-3xl text-[13px] leading-[1.55] text-neutral-500">
                This app generates Lakeshore Bank payments, scores each one on the route-optimized real-time scorer, then writes it
                to Kafka on Amazon MSK. Real-Time Mode Feature Views update the Lakebase online store, so the customer&apos;s next
                payment is scored on features that already include this one. Data freshness is measured per probe event as{' '}
                <code>commit_time - event_time</code> in the streaming online table.
              </p>
              <p className="mt-1 max-w-3xl text-[12px] text-neutral-400">
                Traffic is simulated: real customer ids from the customers table, synthetic amounts and corridors, with card
                testing, account takeover and amount spike scenarios mixed in. Four probe events per second on fresh keys time the
                stream end to end.
              </p>
            </>
          )}
        </div>
        <div className="flex flex-col items-start gap-1.5">
          <div className="flex flex-wrap items-center gap-2 whitespace-nowrap">
            {phase === 'ready' ? (
              <span className="flex items-center gap-1.5 rounded-xl border border-[var(--bank-line)] bg-white px-3 py-2 text-[13px] font-semibold text-[var(--bank-green)]">
                <CircleCheck size={14} /> {diyMode ? 'DIY job running' : 'Pipelines ready'}
              </span>
            ) : (
              <button
                onClick={() => void pipeAction(true)}
                disabled={pipeBusy || !live || phase === 'starting' || phase === 'checking'}
                title={diyMode ? 'The DIY job takes a few minutes to start' : 'Warming up takes about 3 minutes'}
                className="flex items-center gap-2 rounded-xl px-4 py-2 text-[13px] font-semibold text-white shadow-sm disabled:opacity-60"
                style={{ background: 'var(--red)' }}
              >
                {phase === 'starting' || pipeBusy
                  ? <><LoaderCircle size={14} className="animate-spin" /> Warming up...</>
                  : <><Flame size={14} /> {diyMode ? 'Warm up DIY job' : 'Warm up pipelines'}</>}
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
              title={!trafficOn && !ready ? (diyMode ? 'Warm up the DIY job first' : 'Warm up the pipelines first') : undefined}
              className="flex items-center gap-2 rounded-xl px-4 py-2 text-[13px] font-semibold shadow-sm disabled:opacity-50"
              style={trafficOn ? { background: 'var(--navy)', color: 'white' } : ready
                ? { background: 'var(--red)', color: 'white' }
                : { background: 'white', color: 'var(--navy)', border: '1px solid var(--bank-line)' }}
            >
              {busy
                ? trafficOn ? <><Square size={14} /> Stopping...</> : <><Play size={14} /> Connecting to Kafka...</>
                : trafficOn ? <><Square size={14} /> Stop traffic</> : <><Play size={14} /> Start live traffic</>}
            </button>
            {/* The only way the app stops the job or the pipelines; it also stops any live traffic. */}
            <button
              onClick={() => void pipeAction(false)}
              disabled={pipeBusy || !live || !(phase === 'ready' || phase === 'starting')}
              title={diyMode ? 'Cancels the DIY job runs' : 'Shutting down takes about 5 minutes'}
              className="flex items-center gap-2 rounded-xl border border-[var(--bank-line)] bg-white px-4 py-2 text-[13px] font-semibold text-[var(--navy)] shadow-sm disabled:opacity-50"
            >
              {phase === 'stopping'
                ? <><LoaderCircle size={14} className="animate-spin" /> Turning off...</>
                : <><Power size={14} /> {diyMode ? 'Turn off DIY job' : 'Turn off pipelines'}</>}
            </button>
          </div>
          <div className="text-left text-[11.5px] leading-[1.45] text-neutral-500">{pipeNote}</div>
        </div>
      </div>

      {diyMode && <DiyNotice diy={diy} />}
      {errorText && (
        <div className="mb-4 rounded-xl border border-red-200 bg-red-50 px-4 py-2.5 text-[12.5px] text-red-700">{errorText}</div>
      )}

      <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
        {diyMode ? (
          <>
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
          </>
        ) : (
          <>
            <Kpi icon={<Radio size={13} />} label="Payments" value={s ? s.payments_per_s.toFixed(1) : '-'} xr="App -> Kafka"
              sub={trafficOn ? `per second · ${live?.traffic.ends_in_s ?? 0}s left` : 'per second · traffic stopped'} />
            <Kpi icon={<ShieldAlert size={13} />} label="Flagged, 2 min" value={String((d120?.STEP_UP ?? 0) + (d120?.DECLINE ?? 0))} accent="var(--red)" xr="decision"
              sub={`${d120?.STEP_UP ?? 0} step-up · ${d120?.DECLINE ?? 0} decline`} />
            <Kpi icon={<Zap size={13} />} label="Scorer p95" value={ms(s?.scorer_p95)} xr="Model Serving, route-optimized"
              sub={`p50 ${ms(s?.scorer_p50)} · ${s?.scorer_n ?? 0} calls, 60 s`} />
            <Kpi icon={<Gauge size={13} />} label="Feature Serving p95" value={ms(s?.feature_serving_p95)} xr="FeatureSpec, data plane"
              sub={`p50 ${ms(s?.feature_serving_p50)} · ${s?.feature_serving_n ?? 0} reads, 60 s`} />
            <Kpi icon={<Timer size={13} />} label="Data freshness p95" value={ms(ps?.freshness_p95)} accent="var(--bank-green)" xr="Lakebase commit_time"
              sub={warming && !last ? warmNote : `commit_time - event_time · p50 ${ms(ps?.freshness_p50)}${last ? ` · ${lastLabel}` : ''}`} />
            <Kpi icon={<Timer size={13} />} label="Event -> servable p95" value={ms(ps?.served_p95)} accent="var(--bank-green)" xr="first Feature Serving read"
              sub={warming && !last ? warmNote : `${ps?.served_n ?? 0} probes · ${ps?.probes_missing ?? 0} missing${last ? ` · ${lastLabel}` : ''}`} />
          </>
        )}
      </div>

      <div className="mt-3 grid grid-cols-1 gap-3 lg:grid-cols-[1.4fr_1fr]">
        <Card title="Payment volume, last 60 s" sub="per second, by decision" xr={diyMode ? 'DIY decisions' : 'scored payments'}>
          <VolumeChart volume={volume} />
          <div className="legend mt-1">
            {ORDER.map((k) => <span key={k}><i style={{ background: DECISION_STYLE[k].color }} />{DECISION_STYLE[k].label}</span>)}
          </div>
        </Card>
        <Card title="Risk score distribution, last 60 s" sub="fraud_probability" xr="model output">
          <RiskHistogram bins={bins ?? Array.from({ length: 10 }, () => ({ APPROVE: 0, STEP_UP: 0, DECLINE: 0 }))} />
        </Card>
      </div>

      {/* Both columns stretch to the taller one; the flagged table fills the left column's remaining height. */}
      {diyMode ? (
        <div className="mt-3 grid grid-cols-1 items-stretch gap-3 lg:grid-cols-[1.4fr_1fr]">
          <FlaggedCard rows={flagged} diy ready={ready} selected={selected} onPick={setPicked} />
          <DiyCustomerPanel customerId={selected} />
        </div>
      ) : (
        <div className="mt-3 grid grid-cols-1 gap-3 lg:grid-cols-[1.4fr_1fr]">
          <div className="flex flex-col gap-3">
            <Card title="Data freshness per probe event, last 60 s" sub="Kafka + Real-Time Mode + online store write" xr="streaming online table">
              {last ? <FreshnessChart points={last.fresh_points ?? []} end={last.ended_at} /> : <FreshnessChart points={[...points.current.entries()].map(([id, p]) => ({ id, ...p }))} />}
              {live?.pipeline_times_error && (PAUSED_RE.test(live.pipeline_times_error)
                ? <div className="text-[11px] text-neutral-400">Lakebase is paused. Commit timestamps resume after Warm up.</div>
                : <div className="text-[11px] text-amber-700">Lakebase timestamps unavailable: {live.pipeline_times_error}</div>)}
            </Card>
            <FlaggedCard rows={flagged} diy={false} ready={ready} />
          </div>
          <LandingPanel live={live} warming={warming} />
        </div>
      )}
    </div>
  );
}
