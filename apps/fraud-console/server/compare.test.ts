import { describe, expect, it } from 'vitest';
import { compareView } from './compare';
import type { Decided } from './stream';
import type { DiyDecision } from './diy';

const T = Date.parse('2026-12-03T12:00:00.000Z');
const fv = (id: string, decision: Decided['decision'], p: number | null = 0.2, extra: Partial<Decided> = {}): Decided => ({
  txn_id: id, customer_id: 'c', amount: 50, payment_type: 'ecommerce', merchant_category: 'retail', origin: 'US', dest: 'US',
  event_time: '', at: T, scenario: 'legit', p, decision, score_ms: 14, ...extra,
});
const diy = (id: string, decision: DiyDecision['decision'], extra: Partial<DiyDecision> = {}): DiyDecision => ({
  txn_id: id, customer_id: 'c', amount: 50, payment_type: 'ecommerce', merchant_category: 'retail', origin: 'US', dest: 'US',
  event_time: '', at: T, p: 0.3, decision, scenario: null, score_ms: 60, rule_score: 1, reasons: ['burst'], model_version: 'v',
  txn_count_5m: 1, amount_z: 0, is_new_dest: false, visible_ms: 220, seen_at: T + 300, ...extra,
});

const stats = { scorer_p50: 9, scorer_p95: 21, served_p95: 180, freshness_p95: 120 };
const dstats = { visible_p50: 150, visible_p95: 300, latency_p95: 90 };

describe('DIY vs Feature Views', () => {
  it('matches by txn_id and counts agreement on decisions and on flags', () => {
    const v = compareView({
      fv: [fv('a', 'APPROVE'), fv('b', 'DECLINE'), fv('c', 'STEP_UP'), fv('only_fv', 'APPROVE')],
      diy: [diy('a', 'APPROVE'), diy('b', 'STEP_UP'), diy('c', 'STEP_UP'), diy('only_diy', 'APPROVE')],
      fvStats: stats, diyStats: dstats,
    });
    expect(v.matched).toBe(3);
    expect(v.compared).toBe(3);
    expect(v.agreement_rate).toBeCloseTo(2 / 3, 3);
    expect(v.flag_agreement_rate).toBe(1); // DECLINE vs STEP_UP are both flagged
    expect(v.fv_only).toBe(1);
    expect(v.diy_only).toBe(1);
    expect(v.pairs.find((p) => p.txn_id === 'b')).toMatchObject({ agree: false, fv: { decision: 'DECLINE' }, diy: { decision: 'STEP_UP', reasons: ['burst'] } });
  });

  it('leaves agreement empty when a side has no decision (scorer error)', () => {
    const v = compareView({ fv: [fv('a', null, null, { error: 'down' })], diy: [diy('a', 'APPROVE')], fvStats: stats, diyStats: dstats });
    expect(v.matched).toBe(1);
    expect(v.compared).toBe(0);
    expect(v.agreement_rate).toBeNull();
    expect(v.pairs[0].agree).toBeNull();
  });

  it('reports latency side by side: DIY produce -> visible and FV scorer, served and freshness', () => {
    const v = compareView({ fv: [], diy: [], fvStats: stats, diyStats: dstats });
    expect(v.latency).toEqual({
      diy_visible_p50: 150, diy_visible_p95: 300, diy_processing_p95: 90,
      fv_scorer_p50: 9, fv_scorer_p95: 21, fv_served_p95: 180, fv_freshness_p95: 120,
    });
    expect(v.agreement_rate).toBeNull();
  });

  it('lists matched pairs newest first, up to the limit', () => {
    const ids = Array.from({ length: 5 }, (_, i) => `t${i}`);
    const v = compareView({
      fv: ids.map((id, i) => fv(id, 'APPROVE', 0.1, { at: T + i })),
      diy: ids.map((id, i) => diy(id, 'APPROVE', { at: T + i })),
      fvStats: stats, diyStats: dstats,
    }, 3);
    expect(v.pairs.map((p) => p.txn_id)).toEqual(['t4', 't3', 't2']);
  });
});
