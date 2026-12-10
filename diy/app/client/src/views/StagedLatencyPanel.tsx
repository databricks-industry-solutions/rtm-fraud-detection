import type { ReactNode } from 'react';
import { ms } from '@/lib/api';

// Shared layout for the "payment -> usable" latency panels: a newest-payment card with one stacked bar, a milestone
// table (p50 / p95 per milestone), and the last few payments as stacked bars on a shared scale. The DIY panel
// (DiyLandingPanel) maps its data onto it.

export interface StageDef { key: string; label: string; color: string }
/** Milliseconds per stage key for one payment. Missing stages draw as 0. */
export type StageMs = Record<string, number | null | undefined>;

export interface MilestoneDef { label: string; note: string; color: string; p50: number | null; p95: number | null }
export interface RecentRow {
  key: string;
  at: number;
  segs: StageMs;
  total: number | null;
  missing?: string; // text shown instead of the bar (e.g. "not served within 30 s")
  flash?: boolean;
}

export interface StagedLatencyPanelProps {
  className?: string;
  xr: string; // red overlay label, shown only in the x-ray mode
  title: string;
  description: ReactNode;
  stages: readonly StageDef[];
  newest: { headline: number | null; unit: string; segs: StageMs | null };
  milestoneHeading: string;
  milestones: MilestoneDef[];
  recentHeading: string;
  rows: RecentRow[];
  rowScale: number; // shared max for the recent bars
  emptyText: string;
  footnote: ReactNode;
}

/** One stacked bar. `scale` is the value that fills the whole bar. */
export function StageBar({ stages, segs, scale, tall }: { stages: readonly StageDef[]; segs: StageMs; scale: number; tall?: boolean }) {
  const w = (v: number) => `${Math.max(0, Math.min(100, (v / scale) * 100))}%`;
  return (
    <div className={`flex w-full overflow-hidden rounded-md bg-neutral-100 ${tall ? 'h-7' : 'h-2.5'}`}>
      {stages.map((st) => {
        const v = segs[st.key] ?? 0;
        return (
          <div key={st.key} style={{ width: w(v), background: st.color }}
            className="h-full transition-[width] duration-300" title={`${st.label}: ${Math.round(v)} ms`} />
        );
      })}
    </div>
  );
}

function MilestoneRow({ label, note, p50, p95, color }: MilestoneDef) {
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

export function StagedLatencyPanel(p: StagedLatencyPanelProps) {
  const scaleNewest = Math.max(p.newest.headline ?? 0, 1);
  return (
    <div className={`xr flex flex-col rounded-2xl border border-[var(--bank-line)] bg-white p-4 shadow-sm${p.className ? ` ${p.className}` : ''}`}>
      <span className="xr-label">{p.xr}</span>
      <div className="text-[12px] font-semibold uppercase tracking-wide text-neutral-400">{p.title}</div>
      <div className="text-[11.5px] text-neutral-500">{p.description}</div>

      {/* The newest payment, stage by stage */}
      <div className="mt-3 rounded-xl bg-[#f6f4f0] px-3 py-3">
        <div className="flex items-baseline justify-between">
          <span className="text-[11px] font-semibold uppercase tracking-wide text-neutral-500">Newest payment</span>
          <span className="tabular text-[24px] font-semibold leading-none text-[var(--navy)]">
            {ms(p.newest.headline)}<span className="ml-1 text-[11px] font-normal text-neutral-500">{p.newest.unit}</span>
          </span>
        </div>
        <div className="mt-2.5">
          {p.newest.segs
            ? <StageBar stages={p.stages} segs={p.newest.segs} scale={scaleNewest} tall />
            : <div className="h-7 rounded-md bg-neutral-100" />}
        </div>
        <div className="tabular mt-1.5 grid gap-2 text-[10.5px] text-neutral-500" style={{ gridTemplateColumns: `repeat(${p.stages.length}, minmax(0, 1fr))` }}>
          {p.stages.map((st) => (
            <div key={st.key}>
              <span className="mr-1 inline-block h-2 w-2 rounded-sm align-middle" style={{ background: st.color }} />
              {st.label} <b className="text-neutral-700">{p.newest.segs ? `${Math.round(p.newest.segs[st.key] ?? 0)} ms` : '-'}</b>
            </div>
          ))}
        </div>
      </div>

      {/* Percentiles per milestone */}
      <table className="tabular mt-3 w-full text-[12px]">
        <thead className="text-[10.5px] uppercase tracking-wide text-neutral-400">
          <tr><th className="pb-1 text-left font-semibold">{p.milestoneHeading}</th><th className="pb-1 text-right font-semibold">p50</th><th className="pb-1 text-right font-semibold">p95</th></tr>
        </thead>
        <tbody>
          {p.milestones.map((m) => <MilestoneRow key={m.label} {...m} />)}
        </tbody>
      </table>

      {/* The last few payments */}
      <div className="mt-3 text-[11px] font-semibold uppercase tracking-wide text-neutral-400">{p.recentHeading}</div>
      <div className="mt-1 flex min-h-[172px] flex-1 flex-col gap-1.5">{/* room for 8 rows, so the panel does not grow when data arrives */}
        {p.rows.map((r) => (
          <div key={r.key} className={`tabular grid grid-cols-[64px_1fr_56px] items-center gap-2 text-[11px] ${r.flash ? 'fc-flash' : ''}`}>
            <span className="text-neutral-400">{new Date(r.at).toLocaleTimeString([], { hour12: false })}</span>
            {r.missing ? <span className="text-amber-700">{r.missing}</span> : <StageBar stages={p.stages} segs={r.segs} scale={p.rowScale} />}
            <span className="text-right font-semibold text-neutral-700">{r.missing ? '-' : ms(r.total)}</span>
          </div>
        ))}
        {!p.rows.length && <div className="py-6 text-center text-[12px] text-neutral-400">{p.emptyText}</div>}
      </div>
      <div className="mt-2 text-[10.5px] text-neutral-400">{p.footnote}</div>
    </div>
  );
}
