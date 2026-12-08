// The features behind a flagged payment, as the DIY job scored them (read from state before the payment updated it),
// with the values that pushed it over a threshold marked. Thresholds mirror rule_points and rule_decision
// (STEP_UP 40, DECLINE 70) in rtm_fraud_core.py.
import { money, type DiyDecision } from '@/lib/api';

export type Level = 'high' | 'warn' | null;
export interface Signal { key: string; label: string; value: string; level: Level }

export const SIGNAL_COLUMNS = ['Txns 5m', 'Spend 10m', 'Amount vs 30d', 'New destination', 'Rule score'] as const;

/** One cell per SIGNAL_COLUMNS entry, in order. Unknown values show as an em dash. */
export function diySignals(d: Pick<DiyDecision, 'txn_count_5m' | 'amount_sum_10m' | 'amount_z' | 'is_new_dest' | 'rule_score' | 'dest' | 'origin'>): Signal[] {
  const c5 = d.txn_count_5m;
  const z = d.amount_z;
  const s10 = d.amount_sum_10m;
  return [
    { key: 'txn_count_5m', label: 'Txns 5m', value: c5 === null ? '—' : String(c5), level: c5 === null ? null : c5 >= 5 ? 'high' : c5 >= 3 ? 'warn' : null },
    { key: 'amount_sum_10m', label: 'Spend 10m', value: s10 === null ? '—' : money(s10), level: null },
    { key: 'amount_z', label: 'Amount vs 30d', value: z === null ? '—' : `${z >= 0 ? '+' : ''}${z.toFixed(1)}σ`, level: z === null ? null : z >= 4 ? 'high' : z >= 2.5 ? 'warn' : null },
    { key: 'is_new_dest', label: 'New destination', value: d.is_new_dest === null ? '—' : d.is_new_dest ? `yes · ${d.dest}` : 'no', level: d.is_new_dest && d.dest !== d.origin ? 'high' : null },
    { key: 'rule_score', label: 'Rule score', value: d.rule_score === null ? '—' : String(d.rule_score), level: d.rule_score === null ? null : d.rule_score >= 70 ? 'high' : d.rule_score >= 40 ? 'warn' : null },
  ];
}
