// ---------------------------------------------------------------------------
// DIY vs Feature Views: the decisions both paths made for the same payments (matched by txn_id within the window),
// their agreement, and the latency of each path side by side. Pure functions over the two windows.
// ---------------------------------------------------------------------------
import type { Decision, Decided } from './stream.js';
import type { DiyDecision } from './diy.js';
import { flaggedDecision } from './view.js';

export interface ComparePair {
  txn_id: string;
  amount: number;
  origin: string;
  dest: string;
  at: number;
  fv: { p: number | null; decision: Decision | null; score_ms: number | null } | null;
  diy: { p: number | null; decision: Decision | null; latency_ms: number | null; visible_ms: number | null; reasons: string[] } | null;
  agree: boolean | null; // both decided and the decisions match; null when one side has no decision
}

export interface CompareView {
  pairs: ComparePair[]; // newest first, up to `limit`
  matched: number; // txn_ids decided by both paths
  compared: number; // matched and both decided
  fv_only: number; // decided by Feature Views, not (yet) by DIY
  diy_only: number;
  agreement_rate: number | null; // exact decision match, over compared
  flag_agreement_rate: number | null; // both flagged or both approved, over compared
  latency: {
    diy_visible_p50: number | null; diy_visible_p95: number | null; // produce -> visible in Lakebase
    diy_processing_p95: number | null; // Spark processing_latency_ms
    fv_scorer_p50: number | null; fv_scorer_p95: number | null; // route-optimized scorer round trip
    fv_served_p95: number | null; // event -> first Feature Serving read
    fv_freshness_p95: number | null; // commit_time - event_time in the online table
  };
}

export interface CompareInputs {
  fv: Decided[];
  diy: DiyDecision[];
  fvStats: Pick<Stats, 'scorer_p50' | 'scorer_p95' | 'served_p95' | 'freshness_p95'>;
  diyStats: Pick<Stats, 'visible_p50' | 'visible_p95' | 'latency_p95'>;
}

type Stats = Record<string, number | null>;

const rate = (n: number, d: number) => (d ? Math.round((n / d) * 1000) / 1000 : null);

export function compareView(input: CompareInputs, limit = 40): CompareView {
  const fvById = new Map(input.fv.map((d) => [d.txn_id, d]));
  const diyById = new Map(input.diy.map((d) => [d.txn_id, d]));
  const pairs: ComparePair[] = [];
  let matched = 0;
  let compared = 0;
  let agree = 0;
  let flagAgree = 0;
  for (const [id, f] of fvById) {
    const g = diyById.get(id);
    if (!g) continue;
    matched += 1;
    const both = f.decision !== null && g.decision !== null;
    if (both) {
      compared += 1;
      if (f.decision === g.decision) agree += 1;
      if (flaggedDecision(f) === flaggedDecision(g)) flagAgree += 1;
    }
    pairs.push({
      txn_id: id, amount: f.amount, origin: f.origin, dest: f.dest, at: Math.max(f.at, g.at),
      fv: { p: f.p, decision: f.decision, score_ms: f.score_ms },
      diy: { p: g.p, decision: g.decision, latency_ms: g.score_ms, visible_ms: g.visible_ms, reasons: g.reasons },
      agree: both ? f.decision === g.decision : null,
    });
  }
  pairs.sort((a, b) => b.at - a.at);
  return {
    pairs: pairs.slice(0, limit),
    matched,
    compared,
    fv_only: [...fvById.keys()].filter((id) => !diyById.has(id)).length,
    diy_only: [...diyById.keys()].filter((id) => !fvById.has(id)).length,
    agreement_rate: rate(agree, compared),
    flag_agreement_rate: rate(flagAgree, compared),
    latency: {
      diy_visible_p50: input.diyStats.visible_p50,
      diy_visible_p95: input.diyStats.visible_p95,
      diy_processing_p95: input.diyStats.latency_p95,
      fv_scorer_p50: input.fvStats.scorer_p50,
      fv_scorer_p95: input.fvStats.scorer_p95,
      fv_served_p95: input.fvStats.served_p95,
      fv_freshness_p95: input.fvStats.freshness_p95,
    },
  };
}
