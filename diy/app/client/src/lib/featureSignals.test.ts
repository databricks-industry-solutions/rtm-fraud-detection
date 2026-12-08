import { describe, expect, it } from 'vitest';
import { diySignals, SIGNAL_COLUMNS } from './featureSignals';

const base = { txn_count_5m: 1, amount_sum_10m: 20, amount_z: 0.4, is_new_dest: false, rule_score: 10, dest: 'US', origin: 'US' };

describe('DIY feature signals', () => {
  it('has one cell per column, in order', () => {
    expect(diySignals(base).map((s) => s.label)).toEqual([...SIGNAL_COLUMNS]);
  });

  it('marks the same thresholds as rule_points and rule_decision', () => {
    const lv = (d: Partial<typeof base>) => Object.fromEntries(diySignals({ ...base, ...d }).map((s) => [s.key, s.level]));
    expect(lv({})).toEqual({ txn_count_5m: null, amount_sum_10m: null, amount_z: null, is_new_dest: null, rule_score: null });
    expect(lv({ txn_count_5m: 3 }).txn_count_5m).toBe('warn');
    expect(lv({ txn_count_5m: 5 }).txn_count_5m).toBe('high');
    expect(lv({ amount_z: 2.5 }).amount_z).toBe('warn');
    expect(lv({ amount_z: 4 }).amount_z).toBe('high');
    expect(lv({ is_new_dest: true, dest: 'NG' }).is_new_dest).toBe('high');
    expect(lv({ is_new_dest: true }).is_new_dest).toBeNull(); // a domestic "new" destination is not a signal
    expect(lv({ rule_score: 40 }).rule_score).toBe('warn');
    expect(lv({ rule_score: 70 }).rule_score).toBe('high');
  });

  it('shows missing values as a dash with no highlight', () => {
    const s = diySignals({ ...base, txn_count_5m: null, amount_z: null, amount_sum_10m: null, is_new_dest: null, rule_score: null });
    expect(s.every((c) => c.value === '—' && c.level === null)).toBe(true);
  });
});
