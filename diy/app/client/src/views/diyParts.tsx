import { useEffect, useState } from 'react';
import { api, DECISION_STYLE, ms, money, type CustomerDetail, type DiyLive } from '@/lib/api';
import { diyStartingLine } from '@/lib/diyReadiness';

/** Status of the DIY decisions table, shown above the map and the live tables. Silent when the table is ready. */
export function DiyNotice({ diy }: { diy: DiyLive | undefined }) {
  if (!diy || diy.status === 'ok') return null;
  const starting = diy.status !== 'error' ? diyStartingLine(diy.job) : null;
  if (starting) {
    return <div className="mb-4 rounded-xl border border-amber-200 bg-amber-50 px-4 py-2.5 text-[12.5px] text-amber-800">{starting}. Start live traffic when it is ready.</div>;
  }
  if (diy.status === 'error') {
    return (
      <div className="mb-4 rounded-xl border border-red-200 bg-red-50 px-4 py-2.5 text-[12.5px] text-red-700">
        DIY decisions unavailable: {diy.error ?? 'unknown error'}
      </div>
    );
  }
  return (
    <div className="mb-4 rounded-xl border border-amber-200 bg-amber-50 px-4 py-2.5 text-[12.5px] text-amber-800">
      {diy.status === 'waiting' ? 'Waiting for the DIY job. ' : ''}{diy.detail ?? 'DIY decisions are not read.'}
    </div>
  );
}

/** Reasons the DIY job gave for a flag, most important first. */
export function Reasons({ reasons, max = 2 }: { reasons?: string[]; max?: number }) {
  if (!reasons?.length) return null;
  return <span title={reasons.join('; ')} className="truncate">{reasons.slice(0, max).join(' · ')}</span>;
}

/** One customer's DIY state (customer_state in Lakebase) and their decisions in the last two minutes. */
export function DiyCustomerPanel({ customerId }: { customerId: string | null }) {
  const [detail, setDetail] = useState<CustomerDetail | null>(null);
  const [err, setErr] = useState('');
  useEffect(() => {
    if (!customerId) return undefined;
    let stop = false;
    const load = () => {
      api.diyCustomer(customerId).then((d) => {
        if (stop) return;
        setDetail(d);
        setErr('');
      }, (e) => {
        if (!stop) setErr(String(e));
      });
    };
    load();
    const t = setInterval(load, 3_000);
    return () => {
      stop = true;
      clearInterval(t);
    };
  }, [customerId]);

  const current = detail?.customer_id === customerId ? detail : null;
  const st = current?.state;
  const cell = (label: string, value: string) => (
    <div className="flex justify-between border-b border-[var(--bank-line)] py-1 text-[12px]">
      <span className="text-neutral-500">{label}</span><span className="tabular font-semibold">{value}</span>
    </div>
  );
  return (
    <div className="xr flex flex-col overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm lg:flex-1">
      <span className="xr-label">customer_state · DIY Lakebase</span>
      <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
        Customer {customerId ? <span className="font-mono normal-case tracking-normal text-neutral-600">{customerId}</span> : null}
      </div>
      {/* Fixed height for the 7 state rows, so the panel is the same size empty or filled. */}
      <div className="min-h-[206px] px-4 py-3">
        {!customerId && <div className="text-[12.5px] text-neutral-400">Select a flagged payment to see that customer&apos;s DIY state.</div>}
        {customerId && current?.status === 'waiting' && <div className="text-[12px] text-amber-700">{current.detail}</div>}
        {customerId && current?.status === 'ok' && !st && <div className="text-[12px] text-neutral-400">No customer_state row yet for this customer.</div>}
        {err && <div className="text-[12px] text-red-600">{err}</div>}
        {st && (
          <>
            {cell('Payments, last 5 min', st.txn_count_5m === null ? '-' : String(st.txn_count_5m))}
            {cell('Amount, last 10 min', st.amount_sum_10m === null ? '-' : money(st.amount_sum_10m))}
            {cell('Payments, all time (in state)', st.amount_n === null ? '-' : st.amount_n.toLocaleString())}
            {cell('Mean / std amount', st.amount_mean === null ? '-' : `${money(st.amount_mean)} / ${money(st.amount_std ?? 0)}`)}
            {cell('Last decision', st.last_decision ? DECISION_STYLE[st.last_decision].label : '-')}
            {cell('Last P(fraud)', st.last_fraud_probability === null ? '-' : `${(st.last_fraud_probability * 100).toFixed(1)}%`)}
            {cell('State updated', st.updated_ts ? new Date(st.updated_ts).toLocaleTimeString([], { hour12: false }) : '-')}
          </>
        )}
      </div>
      <div className="border-t border-[var(--bank-line)] px-4 py-2 text-[11px] font-semibold uppercase tracking-wide text-neutral-400">Recent DIY decisions</div>
      {/* On desktop the list scrolls inside the space left, so the panel never sets the row height. */}
      <div className="relative min-h-[96px] lg:flex-1">
      <div className="max-h-[220px] overflow-auto lg:absolute lg:inset-0 lg:max-h-none">
        {(current?.recent ?? []).slice(0, 8).map((d) => (
          <div key={d.txn_id} className="border-t border-[var(--bank-line)] px-4 py-1.5 text-[11.5px]">
            <div className="flex items-center justify-between">
              <span className="tabular">{new Date(d.at).toLocaleTimeString([], { hour12: false })} · {money(d.amount)}</span>
              {d.decision && <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[d.decision].bg, color: DECISION_STYLE[d.decision].fg }}>{DECISION_STYLE[d.decision].label}</span>}
            </div>
            <div className="flex justify-between gap-2 text-neutral-500">
              <Reasons reasons={d.reasons} max={3} />
              <span className="tabular whitespace-nowrap">{ms(d.score_ms)}</span>
            </div>
          </div>
        ))}
        {customerId && current && !current.recent.length && <div className="px-4 py-4 text-[12px] text-neutral-400">No decisions for this customer in the last 2 min.</div>}
      </div>
      </div>
    </div>
  );
}
