// The features behind a flagged payment, as the scorer saw them (read from Feature Serving before the payment was
// published), with the values over a threshold marked. Thresholds match the DIY track's rules, so both consoles read
// the same way.
import { money, type Decided } from '@/lib/api';

export type Level = 'high' | 'warn' | null;
export interface Signal { key: string; label: string; value: string; level: Level }

export const SIGNAL_COLUMNS = ['Txns 5m', 'Spend 10m', 'Amount vs 30d', 'Txns 90d', 'Fraud reports 90d', 'Cross-border'] as const;

const num = (f: Record<string, number>, k: string): number | null => (Number.isFinite(f[k]) ? f[k] : null);

/** Amount deviation from the customer's 30-day profile, in standard deviations (the CustomUDF's amount_deviation). */
export function amountDeviation(amount: number, avg: number | null, std: number | null): number | null {
  if (avg === null || std === null || std <= 0) return null;
  return (amount - avg) / std;
}

/** One cell per SIGNAL_COLUMNS entry, in order; null when the payment has no features attached. */
export function fvSignals(d: Pick<Decided, 'amount' | 'origin' | 'dest' | 'features'>): Signal[] | null {
  const f = d.features;
  if (!f) return null;
  const c5 = num(f, 'customer_txn_count_5m');
  const s10 = num(f, 'customer_amount_sum_10m');
  const z = amountDeviation(d.amount, num(f, 'customer_avg_amount_30d'), num(f, 'customer_stddev_amount_30d'));
  const c90 = num(f, 'customer_txn_count_90d');
  const rep = num(f, 'customer_fraud_reports_90d');
  const cross = d.origin !== d.dest;
  return [
    { key: 'txn_count_5m', label: 'Txns 5m', value: c5 === null ? '—' : String(c5), level: c5 === null ? null : c5 >= 5 ? 'high' : c5 >= 3 ? 'warn' : null },
    { key: 'amount_sum_10m', label: 'Spend 10m', value: s10 === null ? '—' : money(s10), level: null },
    { key: 'amount_z', label: 'Amount vs 30d', value: z === null ? '—' : `${z >= 0 ? '+' : ''}${z.toFixed(1)}σ`, level: z === null ? null : z >= 4 ? 'high' : z >= 2.5 ? 'warn' : null },
    { key: 'txn_count_90d', label: 'Txns 90d', value: c90 === null ? '—' : String(c90), level: c90 === 0 ? 'warn' : null },
    { key: 'fraud_reports_90d', label: 'Fraud reports 90d', value: rep === null ? '—' : String(rep), level: rep !== null && rep >= 1 ? 'high' : null },
    { key: 'cross_border', label: 'Cross-border', value: cross ? `${d.origin} -> ${d.dest}` : 'no', level: cross ? 'warn' : null },
  ];
}
