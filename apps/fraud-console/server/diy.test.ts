import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  advanceCursor, clampCursor, customerState, diyError, diyStats, diyStatus, diyView, ingestDecisions, isMissingTable, parseCustomerState,
  parseDecision, pollOnce, readFrom, resetDiyForTests, startCursor, startDiy, toDecision, toMs, toNum, toReasons, windowRows,
  type NewDecision, type Queryable,
} from './diy';
import { producedAt, recordProduced, producedSince, resetLedger } from './ledger';

const MIN = 60_000;
const NOW = Date.parse('2026-12-03T12:00:00.000Z');

function row(id: string, at: number, extra: Partial<Record<string, unknown>> = {}): Record<string, unknown> {
  return {
    txn_id: id, customer_id: 'cust_1', amount: 120.5, payment_type: 'ecommerce', merchant_category: 'retail',
    origin_country: 'US', dest_country: 'NG', txn_count_5m: 4, amount_sum_10m: 300, amount_z: 3.2, is_new_dest: true,
    rule_score: 2, reasons: '4 payments in 5 min; cross-border US->NG', fraud_probability: 0.91, decision: 'DECLINE',
    model_version: 'v7', event_ts: new Date(at - 50).toISOString(), kafka_ts: new Date(at - 20), decision_ts: new Date(at),
    processing_latency_ms: '87', ...extra,
  };
}
const decision = (id: string, at: number, decision: NewDecision['decision'] = 'APPROVE', extra: Partial<NewDecision> = {}): NewDecision => ({
  txn_id: id, customer_id: 'cust_1', amount: 10, payment_type: 'ach', merchant_category: 'utilities', origin: 'US', dest: 'US',
  event_time: '', at, p: 0.1, decision, scenario: null, score_ms: 50, rule_score: 0, reasons: [], model_version: 'v7',
  txn_count_5m: 1, amount_z: 0, is_new_dest: false, ...extra,
});

/** A fake pg pool that answers the decisions query from `pages` (one array per call), and records the parameters. */
function fakePool(pages: Record<string, unknown>[][] | Error) {
  const calls: unknown[][] = [];
  let i = 0;
  const query = vi.fn(async (_text: string, values?: unknown[]) => {
    calls.push(values ?? []);
    if (pages instanceof Error) throw pages;
    return { rows: pages[Math.min(i++, pages.length - 1)] ?? [] };
  });
  return { q: { query } as Queryable, query, calls };
}

const api = async <T,>(): Promise<T> => ({ status: { hosts: { host: 'h' } } }) as T;
const deps = (over: Partial<Parameters<typeof startDiy>[0]> = {}) => ({
  api, endpoint: 'projects/p/branches/b/endpoints/e', database: 'databricks_postgres', schema: 'rtm_diy', watched: () => false, ...over,
});

beforeEach(() => {
  resetDiyForTests();
  resetLedger();
});
afterEach(() => {
  resetDiyForTests();
});

describe('row parsing', () => {
  it('reads numbers, bigint text and nulls', () => {
    expect(toNum(12)).toBe(12);
    expect(toNum('87')).toBe(87);
    expect(toNum(null)).toBeNull();
    expect(toNum('')).toBeNull();
    expect(toNum('NaN')).toBeNull();
  });

  it('reads timestamptz from pg Dates and from text', () => {
    expect(toMs(new Date(NOW))).toBe(NOW);
    expect(toMs(NOW)).toBe(NOW);
    expect(toMs('2026-12-03 12:00:00.000+00')).toBe(NOW);
    expect(toMs('not a date')).toBeNull();
    expect(toMs(undefined)).toBeNull();
  });

  it('accepts only the three decisions and splits "; "-joined reasons', () => {
    expect(toDecision('decline')).toBe('DECLINE');
    expect(toDecision('MAYBE')).toBeNull();
    expect(toReasons('a; b;  ; c')).toEqual(['a', 'b', 'c']);
    expect(toReasons(null)).toEqual([]);
  });

  it('parses a decisions row, including bigint latency as text', () => {
    const d = parseDecision(row('txn_1', NOW));
    expect(d).toMatchObject({
      txn_id: 'txn_1', customer_id: 'cust_1', amount: 120.5, origin: 'US', dest: 'NG', at: NOW, p: 0.91,
      decision: 'DECLINE', score_ms: 87, rule_score: 2, reasons: ['4 payments in 5 min', 'cross-border US->NG'],
      model_version: 'v7', is_new_dest: true, scenario: null,
    });
    expect(d!.event_time).toBe(new Date(NOW - 50).toISOString());
  });

  it('drops rows without a txn_id or decision_ts', () => {
    expect(parseDecision(row('', NOW))).toBeNull();
    expect(parseDecision(row('txn_x', NOW, { decision_ts: null }))).toBeNull();
  });

  it('parses customer_state rows', () => {
    const s = parseCustomerState({ customer_id: 'c', txn_count_5m: '3', amount_mean: 42.5, last_decision: 'STEP_UP', updated_ts: new Date(NOW) });
    expect(s).toMatchObject({ customer_id: 'c', txn_count_5m: 3, amount_mean: 42.5, last_decision: 'STEP_UP', updated_ts: new Date(NOW).toISOString() });
    expect(parseCustomerState({})).toBeNull();
  });
});

describe('cursor', () => {
  it('starts two minutes back and reads with a lookback behind the cursor', () => {
    const c = startCursor(NOW);
    expect(c).toEqual({ ts: NOW - 120_000, id: '' });
    expect(readFrom(c).ts).toBe(c.ts - 2_000);
  });

  it('advances to the largest (decision_ts, txn_id) and never moves backwards', () => {
    const c = { ts: NOW, id: 'm' };
    expect(advanceCursor(c, [])).toEqual(c);
    expect(advanceCursor(c, [{ at: NOW - 5, txn_id: 'z' }])).toEqual(c);
    expect(advanceCursor(c, [{ at: NOW, txn_id: 'n' }, { at: NOW, txn_id: 'a' }])).toEqual({ ts: NOW, id: 'n' });
    expect(advanceCursor(c, [{ at: NOW + 1, txn_id: 'a' }])).toEqual({ ts: NOW + 1, id: 'a' });
  });

  it('restarts from the window after a quiet spell', () => {
    const stale = { ts: NOW - 10 * MIN, id: 'x' };
    expect(clampCursor(stale, NOW)).toEqual(startCursor(NOW));
    const fresh = { ts: NOW - 30_000, id: 'x' };
    expect(clampCursor(fresh, NOW)).toBe(fresh);
  });
});

describe('window and stats', () => {
  it('keeps one row per txn_id and the first read of it', () => {
    expect(ingestDecisions([decision('a', NOW)], NOW)).toBe(1);
    expect(ingestDecisions([decision('a', NOW, 'DECLINE')], NOW + 500)).toBe(0);
    expect(windowRows(NOW)[0]).toMatchObject({ txn_id: 'a', decision: 'APPROVE', seen_at: NOW });
  });

  it('drops rows older than the two-minute window', () => {
    ingestDecisions([decision('old', NOW - 3 * MIN), decision('new', NOW)], NOW);
    expect(windowRows(NOW).map((r) => r.txn_id)).toEqual(['new']);
  });

  it('measures produce -> visible for payments this app produced, matched by txn_id', () => {
    recordProduced(['mine'], NOW - 900);
    ingestDecisions([decision('mine', NOW), decision('theirs', NOW)], NOW);
    const rows = windowRows(NOW);
    expect(rows.find((r) => r.txn_id === 'mine')!.visible_ms).toBe(900);
    expect(rows.find((r) => r.txn_id === 'theirs')!.visible_ms).toBeNull();
  });

  it('counts by decision and takes p50/p95 of Spark processing latency over the last minute', () => {
    const latencies = Array.from({ length: 100 }, (_, i) => i + 1);
    ingestDecisions([
      ...latencies.map((ms, i) => decision(`t${i}`, NOW - 1_000, i % 10 === 0 ? 'DECLINE' : 'APPROVE', { score_ms: ms })),
      decision('old', NOW - 90_000, 'STEP_UP', { score_ms: 999 }),
    ], NOW);
    const s = diyStats(NOW);
    expect(s.decisions_60s).toBe(100);
    expect(s.decisions_120s).toEqual({ APPROVE: 90, STEP_UP: 1, DECLINE: 10, total: 101 });
    expect(s.flagged_60s).toBe(10);
    expect(s.latency_p50).toBe(50);
    expect(s.latency_p95).toBe(95);
    expect(s.latency_n).toBe(100);
  });

  it('builds the same map and feed shape as the Feature Views path', () => {
    ingestDecisions([decision('a', NOW, 'DECLINE', { origin: 'US', dest: 'NG' }), decision('b', NOW, 'APPROVE')], NOW);
    const v = diyView(NOW);
    expect(v.feed.map((d) => d.txn_id)).toEqual(['b', 'a']);
    expect(v.flagged.map((d) => d.txn_id)).toEqual(['a']);
    expect(v.top_corridors[0]).toMatchObject({ origin: 'US', dest: 'NG', flagged: 1 });
    expect(v.volume).toHaveLength(60);
  });
});

describe('polling with a fake Lakebase pool', () => {
  it('reads from the cursor, ingests decisions and advances', async () => {
    const { q, calls } = fakePool([[row('t1', NOW - 1_000), row('t2', NOW - 500)]]);
    startDiy(deps({ makePool: async () => q }));
    const n = await pollOnce(NOW);
    expect(n).toBe(2);
    expect(calls[0]).toEqual([new Date(NOW - 120_000 - 2_000).toISOString(), '']);
    expect(windowRows(NOW).map((r) => r.txn_id)).toEqual(['t1', 't2']);
    expect(diyStatus()).toMatchObject({ status: 'ok', detail: null, error: null });
    // The next read starts at the newest decision (less the lookback), not at the window start.
    await pollOnce(NOW + 1_000);
    expect(calls[1][0]).toBe(new Date(NOW - 500 - 2_000).toISOString());
    expect(calls[1][1]).toBe('');
  });

  it('pages through a full page before returning', async () => {
    const full = Array.from({ length: 5_000 }, (_, i) => row(`p${String(i).padStart(5, '0')}`, NOW - 2_000 + i));
    const { q, calls } = fakePool([full, [row('last', NOW)]]);
    startDiy(deps({ makePool: async () => q }));
    expect(await pollOnce(NOW)).toBe(5_001);
    expect(calls).toHaveLength(2);
    expect(calls[1][0]).toBe(new Date(NOW - 2_000 + 4_999).toISOString());
  });

  it('reports "waiting" (not an error) while the table does not exist', async () => {
    const missing = Object.assign(new Error('relation "rtm_diy.decisions" does not exist'), { code: '42P01' });
    const { q } = fakePool(missing);
    startDiy(deps({ makePool: async () => q, watched: () => true }));
    await vi.waitFor(() => expect(diyStatus().detail).toContain('not there yet'));
    expect(diyStatus().status).toBe('waiting');
    expect(diyStatus().detail).toContain('rtm_diy.decisions');
    expect(diyError()).toBeNull();
    expect(windowRows(NOW)).toEqual([]);
  });

  it('surfaces other failures as the last error and rebuilds the pool', async () => {
    const makePool = vi.fn(async () => fakePool(new Error('connection reset')).q);
    startDiy(deps({ makePool, watched: () => true }));
    await vi.waitFor(() => expect(diyStatus().status).toBe('error'));
    expect(diyError()).toBe('Error: connection reset');
    expect(makePool).toHaveBeenCalled();
  });

  it('does not read Lakebase while nobody is watching', async () => {
    const { q, query } = fakePool([[row('t1', NOW)]]);
    startDiy(deps({ makePool: async () => q, watched: () => false }));
    await new Promise((r) => setTimeout(r, 30));
    expect(query).not.toHaveBeenCalled();
    expect(diyStatus().status).toBe('waiting');
  });

  it('recognises a missing table or schema, and nothing else as missing', () => {
    expect(isMissingTable({ code: '42P01' })).toBe(true);
    expect(isMissingTable({ code: '3F000' })).toBe(true);
    expect(isMissingTable(new Error('schema "rtm_diy" does not exist'))).toBe(true);
    expect(isMissingTable({ code: '42501', message: 'permission denied for table decisions' })).toBe(false);
  });

  it('reads one customer state, or reports waiting when customer_state is missing', async () => {
    const missing = Object.assign(new Error('relation does not exist'), { code: '42P01' });
    const { q } = fakePool(missing);
    startDiy(deps({ makePool: async () => q }));
    await expect(customerState('cust_1')).resolves.toMatchObject({ state: null, status: 'waiting' });
  });
});

describe('MOCK window', () => {
  it('takes no reads and reports ok', () => {
    startDiy(deps({ mock: true }));
    expect(diyStatus().status).toBe('ok');
  });

  it('derives customer state from the window', async () => {
    ingestDecisions([decision('a', NOW - 1_000, 'APPROVE', { amount: 10 }), decision('b', NOW, 'DECLINE', { amount: 30, p: 0.9 })], NOW);
    startDiy(deps({ mock: true }));
    const out = await customerState('cust_1', NOW);
    expect(out.state).toMatchObject({ txn_count_5m: 2, amount_sum_10m: 40, amount_n: 2, amount_mean: 20, last_decision: 'DECLINE', last_fraud_probability: 0.9 });
  });
});

describe('producedAt matching', () => {
  it('is the ack time of the produced payment, and expires after ten minutes', () => {
    recordProduced(['x'], NOW - 11 * MIN);
    recordProduced(['y'], NOW);
    expect(producedAt('y')).toBe(NOW);
    expect(producedAt('x')).toBeUndefined();
    expect(producedSince(NOW - 1_000)).toBe(1);
  });
});
