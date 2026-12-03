// ---------------------------------------------------------------------------
// Shared window aggregates for the fraud map and the live feed. The same function serves the Feature Views decisions
// (stream.ts) and the DIY decisions (diy.ts), so both paths draw the same map and counters.
// ---------------------------------------------------------------------------
import type { Decision } from './stream.js';

export const RECENT_MS = 3_500; // payments drawn as arcs on the map
export const MAP_WINDOW_MS = 60_000; // per-country and per-corridor counts

/** The fields the map, feed and counters read from a decision. */
export interface ViewRow {
  txn_id: string;
  origin: string;
  dest: string;
  amount: number;
  at: number; // ms, decision time
  p: number | null;
  decision: Decision | null;
}

export interface ViewCore<T> {
  recent: T[];
  feed: T[];
  flagged: T[];
  countries_60s: Record<string, { total: number; flagged: number }>;
  top_corridors: { origin: string; dest: string; total: number; flagged: number; step_up: number; decline: number; amount: number; rate: number }[];
  risk_histogram: { APPROVE: number; STEP_UP: number; DECLINE: number }[];
  volume: { t: number; APPROVE: number; STEP_UP: number; DECLINE: number; unscored: number }[];
}

/** Nearest-rank percentile; null for an empty list. */
export function pct(values: number[], percentile: number): number | null {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((percentile / 100) * sorted.length) - 1))];
}

export const flaggedDecision = (d: Pick<ViewRow, 'decision'>) => d.decision === 'STEP_UP' || d.decision === 'DECLINE';

/** Map, feed and counters over `rows` (oldest first). `now` sets the 60 s windows and the per-second volume. */
export function aggregateView<T extends ViewRow>(rows: T[], now: number): ViewCore<T> {
  const since60 = now - MAP_WINDOW_MS;
  const countries: Record<string, { total: number; flagged: number }> = {};
  const corridors: Record<string, { origin: string; dest: string; total: number; flagged: number; step_up: number; decline: number; amount: number }> = {};
  const hist = Array.from({ length: 10 }, () => ({ APPROVE: 0, STEP_UP: 0, DECLINE: 0 }));
  const seconds = Array.from({ length: 60 }, (_, i) => ({ t: Math.floor(now / 1000) - 59 + i, APPROVE: 0, STEP_UP: 0, DECLINE: 0, unscored: 0 }));
  for (const d of rows) {
    if (d.at < since60) continue;
    const flagged = flaggedDecision(d);
    for (const c of new Set([d.origin, d.dest])) {
      countries[c] ??= { total: 0, flagged: 0 };
      countries[c].total += 1;
      if (flagged) countries[c].flagged += 1;
    }
    const k = `${d.origin}>${d.dest}`;
    corridors[k] ??= { origin: d.origin, dest: d.dest, total: 0, flagged: 0, step_up: 0, decline: 0, amount: 0 };
    const cr = corridors[k];
    cr.total += 1;
    if (flagged) {
      cr.flagged += 1;
      cr.amount += d.amount;
      if (d.decision === 'STEP_UP') cr.step_up += 1;
      else cr.decline += 1;
    }
    if (d.p !== null && d.decision) hist[Math.min(9, Math.max(0, Math.floor(d.p * 10)))][d.decision] += 1;
    const s = seconds[Math.floor(d.at / 1000) - seconds[0].t];
    if (s) {
      if (d.decision) s[d.decision] += 1;
      else s.unscored += 1;
    }
  }
  const top = Object.values(corridors)
    .filter((c) => c.flagged > 0)
    .sort((a, b) => b.flagged - a.flagged || b.amount - a.amount)
    .slice(0, 8)
    .map((c) => ({ ...c, rate: c.flagged / c.total, amount: Math.round(c.amount) }));
  return {
    recent: rows.filter((d) => d.at >= now - RECENT_MS).slice(-250),
    feed: rows.slice(-40).reverse(),
    flagged: rows.filter(flaggedDecision).slice(-60).reverse(),
    countries_60s: countries,
    top_corridors: top,
    risk_histogram: hist,
    volume: seconds,
  };
}
