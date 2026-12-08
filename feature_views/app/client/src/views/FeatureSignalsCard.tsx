import { DECISION_STYLE, money, type Decision } from '@/lib/api';
import type { Level, Signal } from '@/lib/featureSignals';

// Why a payment was flagged, in numbers: one row per flagged payment, with the features the model scored and the
// values over a threshold in red (strong) or amber (mild). Shared layout; each app supplies its own signals.

export interface SignalRow {
  txn_id: string;
  at: number;
  customer_id: string;
  amount: number;
  decision: Decision | null;
  signals: Signal[] | null; // null: features not available for this payment
}

const CELL: Record<Exclude<Level, null>, string> = {
  high: 'bg-[#fde8e6] font-semibold text-[#b42318]',
  warn: 'bg-[#fff4e0] text-[#9a5b00]',
};

export function FeatureSignalsCard({ title, sub, columns, rows, emptyText }: {
  title: string; sub: string; columns: readonly string[]; rows: SignalRow[]; emptyText: string;
}) {
  return (
    <div className="xr mt-3 overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
      <span className="xr-label">features behind each flag</span>
      <div className="flex flex-wrap items-baseline justify-between gap-2 border-b border-[var(--bank-line)] px-4 py-2.5">
        <div className="text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
          {title} <span className="font-normal normal-case tracking-normal">· {sub}</span>
        </div>
        <div className="flex gap-3 text-[11px] text-neutral-500">
          <span><i className="mr-1 inline-block h-2.5 w-2.5 rounded-sm align-middle" style={{ background: '#fde8e6', outline: '1px solid #f4b4ad' }} />over threshold</span>
          <span><i className="mr-1 inline-block h-2.5 w-2.5 rounded-sm align-middle" style={{ background: '#fff4e0', outline: '1px solid #f1cf8f' }} />elevated</span>
        </div>
      </div>
      <div className="max-h-[320px] overflow-auto">
        <table className="w-full whitespace-nowrap text-[12px]">
          <thead className="sticky top-0 bg-neutral-50 text-left text-[11px] uppercase tracking-wide text-neutral-400">
            <tr>
              <th className="px-2.5 py-2 font-semibold">Time</th>
              <th className="px-2.5 py-2 font-semibold">Customer</th>
              <th className="px-2.5 py-2 text-right font-semibold">Amount</th>
              {columns.map((c) => <th key={c} className="px-2.5 py-2 text-right font-semibold">{c}</th>)}
              <th className="px-2.5 py-2 text-right font-semibold">Decision</th>
            </tr>
          </thead>
          <tbody className="tabular">
            {rows.map((r) => (
              <tr key={r.txn_id} className="border-t border-[var(--bank-line)]">
                <td className="px-2.5 py-1.5 text-neutral-500">{new Date(r.at).toLocaleTimeString([], { hour12: false })}</td>
                <td className="px-2.5 py-1.5 font-mono text-[11.5px]">{r.customer_id}</td>
                <td className="px-2.5 py-1.5 text-right">{money(r.amount)}</td>
                {r.signals
                  ? r.signals.map((s) => (
                    <td key={s.key} className={`px-2.5 py-1.5 text-right ${s.level ? CELL[s.level] : ''}`}>{s.value}</td>
                  ))
                  : <td colSpan={columns.length} className="px-2.5 py-1.5 text-center text-neutral-400">features not available</td>}
                <td className="px-2.5 py-1.5 text-right">
                  {r.decision && (
                    <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[r.decision].bg, color: DECISION_STYLE[r.decision].fg }}>
                      {DECISION_STYLE[r.decision].label}
                    </span>
                  )}
                </td>
              </tr>
            ))}
            {!rows.length && (
              <tr><td colSpan={columns.length + 4} className="px-2.5 py-8 text-center text-neutral-400">{emptyText}</td></tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
