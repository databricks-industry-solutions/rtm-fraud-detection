import type { ReactNode } from 'react';
import { DECISION_STYLE, type Decision } from '@/lib/api';
import type { Level, Signal } from '@/lib/featureSignals';

// Flagged payments in one table: the payment and its decision, then the features it was scored on, with the values
// over a threshold in red (strong) or amber (mild). Shared layout; each console supplies its own lead columns and
// signals.

export interface LeadColumn<T> {
  label: string;
  right?: boolean;
  cell: (row: T) => ReactNode;
  className?: string;
}

const CELL: Record<Exclude<Level, null>, string> = {
  high: 'bg-[#fde8e6] font-semibold text-[#b42318]',
  warn: 'bg-[#fff4e0] text-[#9a5b00]',
};

export function FlaggedTable<T extends { txn_id: string; customer_id: string; decision: Decision | null }>({
  title, sub, lead, signalColumns, signals, rows, emptyText, selected, onPick,
}: {
  title: string;
  sub: string;
  lead: LeadColumn<T>[];
  signalColumns: readonly string[];
  signals: (row: T) => Signal[] | null; // null: no features for this payment
  rows: T[];
  emptyText: string;
  selected?: string | null; // customer_id highlighted
  onPick?: (customerId: string) => void;
}) {
  const span = lead.length + signalColumns.length + 1;
  return (
    <div className="xr mt-3 overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
      <span className="xr-label">STEP_UP + DECLINE, last 2 min · features as scored</span>
      <div className="flex flex-wrap items-baseline justify-between gap-2 border-b border-[var(--bank-line)] px-4 py-2.5">
        <div className="text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
          {title} <span className="font-normal normal-case tracking-normal">· {sub}</span>
        </div>
        <div className="flex gap-3 text-[11px] text-neutral-500">
          <span><i className="mr-1 inline-block h-2.5 w-2.5 rounded-sm align-middle" style={{ background: '#fde8e6', outline: '1px solid #f4b4ad' }} />over threshold</span>
          <span><i className="mr-1 inline-block h-2.5 w-2.5 rounded-sm align-middle" style={{ background: '#fff4e0', outline: '1px solid #f1cf8f' }} />elevated</span>
        </div>
      </div>
      <div className="max-h-[420px] overflow-auto">
        <table className="w-full whitespace-nowrap text-[12px]">
          <thead className="sticky top-0 z-10 bg-neutral-50 text-left text-[11px] uppercase tracking-wide text-neutral-400">
            <tr>
              {lead.map((c) => <th key={c.label} className={`px-2 py-2 font-semibold${c.right ? ' text-right' : ''}`}>{c.label}</th>)}
              <th className="px-2 py-2 font-semibold">Decision</th>
              {signalColumns.map((c, i) => (
                <th key={c} className={`px-2 py-2 text-right font-semibold${i === 0 ? ' border-l border-[var(--bank-line)]' : ''}`}>{c}</th>
              ))}
            </tr>
          </thead>
          <tbody className="tabular">
            {rows.map((r) => {
              const s = signals(r);
              return (
                <tr key={r.txn_id} onClick={onPick ? () => onPick(r.customer_id) : undefined}
                  className={`border-t border-[var(--bank-line)] hover:bg-neutral-50${onPick ? ' cursor-pointer' : ''}${selected && selected === r.customer_id ? ' bg-[var(--bank-soft,#f4f8fb)]' : ''}`}>
                  {lead.map((c) => <td key={c.label} className={`px-2 py-1.5${c.right ? ' text-right' : ''}${c.className ? ` ${c.className}` : ''}`}>{c.cell(r)}</td>)}
                  <td className="px-2 py-1.5">
                    {r.decision && (
                      <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[r.decision].bg, color: DECISION_STYLE[r.decision].fg }}>
                        {DECISION_STYLE[r.decision].label}
                      </span>
                    )}
                  </td>
                  {s
                    ? s.map((x, i) => (
                      <td key={x.key} className={`px-2 py-1.5 text-right${i === 0 ? ' border-l border-[var(--bank-line)]' : ''}${x.level ? ` ${CELL[x.level]}` : ''}`}>{x.value}</td>
                    ))
                    : <td colSpan={signalColumns.length} className="border-l border-[var(--bank-line)] px-2 py-1.5 text-center text-neutral-400">features not available</td>}
                </tr>
              );
            })}
            {!rows.length && <tr><td colSpan={span} className="px-2.5 py-8 text-center text-neutral-400">{emptyText}</td></tr>}
          </tbody>
        </table>
      </div>
    </div>
  );
}
