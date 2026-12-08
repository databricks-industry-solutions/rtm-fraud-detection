import { describe, expect, it } from 'vitest';
import { amountDeviation, fvSignals, SIGNAL_COLUMNS } from './featureSignals';

const features = {
  customer_txn_count_5m: 1, customer_amount_sum_10m: 40, customer_avg_amount_30d: 50, customer_stddev_amount_30d: 10,
  customer_txn_count_90d: 30, customer_fraud_reports_90d: 0,
};
const pay = (amount: number, f: Record<string, number> = features, origin = 'US', dest = 'US') => ({ amount, origin, dest, features: f });
const level = (s: ReturnType<typeof fvSignals>, key: string) => s?.find((c) => c.key === key)?.level;

describe('Feature Views feature signals', () => {
  it('has one cell per column, in order, and none without features', () => {
    expect(fvSignals(pay(50))!.map((s) => s.label)).toEqual([...SIGNAL_COLUMNS]);
    expect(fvSignals({ amount: 1, origin: 'US', dest: 'US' })).toBeNull();
  });

  it('computes the amount deviation from the 30-day profile', () => {
    expect(amountDeviation(90, 50, 10)).toBe(4);
    expect(amountDeviation(90, 50, 0)).toBeNull();
    expect(level(fvSignals(pay(75)), 'amount_z')).toBe('warn'); // +2.5σ
    expect(level(fvSignals(pay(90)), 'amount_z')).toBe('high'); // +4σ
  });

  it('marks velocity, fraud reports, a customer with no history and cross-border', () => {
    expect(level(fvSignals(pay(50, { ...features, customer_txn_count_5m: 6 })), 'txn_count_5m')).toBe('high');
    expect(level(fvSignals(pay(50, { ...features, customer_fraud_reports_90d: 1 })), 'fraud_reports_90d')).toBe('high');
    expect(level(fvSignals(pay(50, { ...features, customer_txn_count_90d: 0 })), 'txn_count_90d')).toBe('warn');
    expect(level(fvSignals(pay(50, features, 'US', 'NG')), 'cross_border')).toBe('warn');
    expect(fvSignals(pay(50))!.every((c) => c.level === null)).toBe(true);
  });
});
