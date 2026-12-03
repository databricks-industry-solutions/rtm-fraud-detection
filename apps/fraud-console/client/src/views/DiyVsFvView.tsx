import { useEffect, useState } from 'react';
import { Navigate, useOutletContext } from 'react-router';
import type { ShellContext } from '@/App';
import { api, type CompareView, DECISION_STYLE, ms, money, type Decision } from '@/lib/api';
import { Reasons } from '@/views/diyParts';

// DIY vs Feature Views: the payments both paths decided (matched by txn_id in the last two minutes), with each
// decision and probability side by side, how often they agree, and each path's latency.

const pctOf = (v: number | null) => (v === null ? '-' : `${(v * 100).toFixed(1)}%`);

function Badge({ d }: { d: Decision | null }) {
  return d
    ? <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[d].bg, color: DECISION_STYLE[d].fg }}>{DECISION_STYLE[d].label}</span>
    : <span className="rounded-md bg-neutral-100 px-1.5 py-0.5 text-[10.5px] font-bold text-neutral-500">No decision</span>;
}

function Tile({ label, value, sub, xr }: { label: string; value: string; sub?: string; xr?: string }) {
  return (
    <div className="xr rounded-2xl border border-[var(--bank-line)] bg-white p-4 shadow-sm">
      {xr && <span className="xr-label">{xr}</span>}
      <div className="text-[11px] font-semibold uppercase tracking-wide text-neutral-400">{label}</div>
      <div className="tabular mt-1 text-[26px] font-semibold tracking-tight">{value}</div>
      {sub && <div className="text-[11.5px] text-neutral-500">{sub}</div>}
    </div>
  );
}

export function DiyVsFvView() {
  const { config } = useOutletContext<ShellContext>();
  const [cmp, setCmp] = useState<CompareView | null>(null);
  const [err, setErr] = useState('');

  // Fetch only once the config says the add-on is on (DIY-only has no comparison endpoint, and this page redirects away).
  const on = !!config?.fv_enabled;
  const off = !!config && !config.fv_enabled;
  useEffect(() => {
    if (!on) return undefined;
    let stop = false;
    const load = () => {
      api.compare().then((c) => {
        if (stop) return;
        setCmp(c);
        setErr('');
      }, (e) => {
        if (!stop) setErr(String(e));
      });
    };
    load();
    const t = setInterval(load, 1_500);
    return () => {
      stop = true;
      clearInterval(t);
    };
  }, [on]);

  if (off) return <Navigate to="/" replace />;

  const L = cmp?.latency;
  const rows: [string, string, number | null, string][] = [
    ['DIY: produce -> visible in Lakebase', "Kafka write to this app's read of the decision (poll every 1 s)", L?.diy_visible_p95 ?? null, 'p95'],
    ['DIY: Spark processing', 'processing_latency_ms, in-stream', L?.diy_processing_p95 ?? null, 'p95'],
    ['Feature Views: scorer round trip', 'route-optimized endpoint, data plane', L?.fv_scorer_p95 ?? null, 'p95'],
    ['Feature Views: event -> first Feature Serving read', 'servable features', L?.fv_served_p95 ?? null, 'p95'],
    ['Feature Views: freshness', 'commit_time - event_time in the online table', L?.fv_freshness_p95 ?? null, 'p95'],
  ];

  return (
    <div className="fc-live mx-auto w-full max-w-7xl px-6 py-7">
      <div className="mb-5">
        <div className="text-[11px] font-semibold uppercase tracking-[0.2em] text-[var(--bank-green)]">DIY vs Feature Views</div>
        <h1 className="text-[24px] font-semibold tracking-tight">Two decision paths on the same payments</h1>
        <p className="mt-1 max-w-3xl text-[13px] leading-[1.55] text-neutral-500">
          Every payment is decided twice: by the DIY job in-stream (Spark, reasons from Lakebase) and by the route-optimized
          scorer on Feature Views features. This page matches the two by transaction id and shows where they agree, and what
          each path costs in latency. The two measure different things: produce -&gt; visible is the DIY path to Lakebase, while
          freshness and the scorer round trip are the Feature Views path.
        </p>
        {err && <div className="mt-2 text-[12px] text-red-600">{err}</div>}
      </div>

      <div className="mb-3 grid grid-cols-2 gap-3 md:grid-cols-4">
        <Tile label="Decided by both" value={(cmp?.matched ?? 0).toLocaleString()} xr="matched by txn_id"
          sub={cmp ? `${cmp.compared} with both decisions · ${cmp.fv_only} FV only · ${cmp.diy_only} DIY only` : 'loading...'} />
        <Tile label="Decision agreement" value={pctOf(cmp?.agreement_rate ?? null)} xr="same APPROVE / STEP_UP / DECLINE"
          sub={`flagged or not: ${pctOf(cmp?.flag_agreement_rate ?? null)}`} />
        <Tile label="DIY produce -> visible p95" value={ms(L?.diy_visible_p95)} xr="Kafka -> Spark -> Lakebase"
          sub={`p50 ${ms(L?.diy_visible_p50)}`} />
        <Tile label="Feature Views scorer p95" value={ms(L?.fv_scorer_p95)} xr="route-optimized endpoint"
          sub={`p50 ${ms(L?.fv_scorer_p50)}`} />
      </div>

      <div className="mb-3 grid grid-cols-1 gap-3 lg:grid-cols-[1fr_1.6fr]">
        <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
          <span className="xr-label">latency, last 60 s</span>
          <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">Latency comparison</div>
          <table className="w-full text-[12px]">
            <thead className="text-left text-[11px] uppercase tracking-wide text-neutral-400">
              <tr><th className="px-4 py-1.5 font-semibold">Stage</th><th className="px-2 py-1.5 text-right font-semibold">p95</th></tr>
            </thead>
            <tbody className="tabular">
              {rows.map(([label, note, v]) => (
                <tr key={label} className="border-t border-[var(--bank-line)]">
                  <td className="px-4 py-1.5">
                    <b className="font-semibold">{label}</b>
                    <span className="block text-[10.5px] text-neutral-400">{note}</span>
                  </td>
                  <td className="px-2 py-1.5 text-right text-[14px] font-semibold text-[var(--navy)]">{ms(v)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
          <span className="xr-label">matched payments</span>
          <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
            Side by side <span className="font-normal normal-case tracking-normal">· newest first</span>
          </div>
          <div className="max-h-[360px] overflow-auto">
            <table className="w-full whitespace-nowrap text-[12px]">
              <thead className="sticky top-0 bg-neutral-50 text-left text-[11px] uppercase tracking-wide text-neutral-400">
                <tr>
                  <th className="px-2.5 py-2 font-semibold">Payment</th>
                  <th className="px-2.5 py-2 font-semibold">Feature Views</th>
                  <th className="px-2.5 py-2 font-semibold">DIY</th>
                  <th className="px-2.5 py-2 font-semibold">Agree</th>
                  <th className="px-2.5 py-2 font-semibold">DIY reasons</th>
                </tr>
              </thead>
              <tbody>
                {(cmp?.pairs ?? []).map((p) => (
                  <tr key={p.txn_id} className="border-t border-[var(--bank-line)] hover:bg-neutral-50">
                    <td className="px-2.5 py-1.5">
                      <span className="tabular font-semibold">{money(p.amount)}</span>{' '}
                      <span className="text-neutral-500">{p.origin} -&gt; {p.dest}</span>
                      <span className="block text-[10.5px] text-neutral-400">{new Date(p.at).toLocaleTimeString([], { hour12: false })}</span>
                    </td>
                    <td className="px-2.5 py-1.5">
                      <Badge d={p.fv?.decision ?? null} />
                      <span className="ml-1.5 tabular text-neutral-500">{p.fv?.p !== null && p.fv?.p !== undefined ? pctOf(p.fv.p) : '-'}</span>
                    </td>
                    <td className="px-2.5 py-1.5">
                      <Badge d={p.diy?.decision ?? null} />
                      <span className="ml-1.5 tabular text-neutral-500">{p.diy?.p !== null && p.diy?.p !== undefined ? pctOf(p.diy.p) : '-'}</span>
                    </td>
                    <td className="px-2.5 py-1.5 font-semibold">
                      {p.agree === null ? <span className="text-neutral-400">-</span> : p.agree ? <span className="text-[var(--bank-green)]">Yes</span> : <span className="text-[var(--red)]">No</span>}
                    </td>
                    <td className="max-w-[280px] truncate px-2.5 py-1.5 text-[11px] text-neutral-500"><Reasons reasons={p.diy?.reasons} max={3} /></td>
                  </tr>
                ))}
                {!cmp?.pairs.length && (
                  <tr><td colSpan={5} className="px-2.5 py-8 text-center text-neutral-400">
                    {cmp ? 'No payment is decided by both paths yet. Start live traffic and warm up the DIY job.' : 'Loading...'}
                  </td></tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      </div>
      <div className="text-[11.5px] text-neutral-400">
        Agreement counts only payments both paths decided. Feature Views decisions are the in-memory scorer results.
      </div>
    </div>
  );
}
