import { describe, expect, it, vi } from 'vitest';
import {
  freshPointsSince, lastRunSnapshot, liveView, nextPayment, pct, startStream, startTraffic, stats, stopTraffic, trafficState,
  tryPayment, TRY_PROFILES, SCORE_ERROR_SHOW_MS,
  type Payment, type ScoreResult,
} from './stream';
import { mockCustomers, mockFreshness, mockLookup, mockProduce, mockScore } from './mock';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const KEYS: (keyof Payment)[] = ['txn_id', 'customer_id', 'account_id', 'event_time', 'amount', 'payment_type', 'merchant_category', 'origin_country', 'dest_country'];

describe('payment stream', () => {
  it('pct uses nearest rank', () => {
    expect(pct([], 95)).toBeNull();
    expect(pct([5, 1, 3, 2, 4], 50)).toBe(3);
    expect(pct(Array.from({ length: 100 }, (_, i) => i + 1), 95)).toBe(95);
  });

  it('scores every payment before it is written to Kafka, and times probes until servable', async () => {
    const order: string[] = [];
    const produced: Payment[] = [];
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(200),
      score: async (payments): Promise<ScoreResult[]> => {
        for (const p of payments) order.push(`score:${p.txn_id}`);
        return Promise.all(payments.map((p) => mockScore(p)));
      },
      produce: async (events) => {
        for (const e of events) order.push(`produce:${e.txn_id}`);
        produced.push(...events);
        await mockProduce(events);
      },
      lookup: mockLookup,
      freshness: mockFreshness,
    });

    await startTraffic(40, 60);
    expect(trafficState()).toMatchObject({ running: true, eps: 40 });
    await sleep(3_000);
    const s = stats();
    const v = liveView();
    stopTraffic();

    const payments = produced.filter((e) => !/^(probe_|warm_)/.test(e.customer_id));
    expect(payments.length).toBeGreaterThan(80);
    // The Kafka value is exactly the spec's event schema.
    for (const e of payments.slice(0, 20)) expect(Object.keys(e).sort()).toEqual([...KEYS].sort());
    expect(payments.every((e) => /^[A-Z]{2}$/.test(e.origin_country) && /^[A-Z]{2}$/.test(e.dest_country))).toBe(true);
    // Blog ordering: each payment's score request comes before its Kafka write.
    for (const e of payments) expect(order.indexOf(`score:${e.txn_id}`)).toBeLessThan(order.indexOf(`produce:${e.txn_id}`));

    // A tick in flight when the counters were read can be written to Kafka but not yet recorded.
    expect(Math.abs(s.payments_60s - payments.length)).toBeLessThanOrEqual(12);
    expect(s.decisions_120s.total).toBe(s.payments_60s);
    expect(s.scorer_p95).not.toBeNull();
    expect(s.served_n).toBeGreaterThan(3);
    expect(s.served_p50!).toBeGreaterThanOrEqual(60);
    expect(s.freshness_n).toBeGreaterThan(3);
    expect(s.freshness_p95!).toBeLessThan(600);
    expect(freshPointsSince(0).length).toBeGreaterThanOrEqual(s.freshness_n);
    expect(v.feed.length).toBe(40);
    expect(v.volume).toHaveLength(60);
    expect(v.risk_histogram.flatMap((b) => [b.APPROVE, b.STEP_UP, b.DECLINE]).reduce((a, b) => a + b, 0)).toBeGreaterThanOrEqual(s.payments_60s);
    expect(Object.keys(v.countries_60s).length).toBeGreaterThan(0);
    // Landing panel: newest probes first, each timed event -> Kafka ack -> servable.
    expect(v.landing.length).toBeGreaterThan(3);
    expect(v.landing[0].at).toBeGreaterThanOrEqual(v.landing[v.landing.length - 1].at);
    const served = v.landing.filter((p) => p.served_ms !== null);
    expect(served.length).toBeGreaterThan(0);
    expect(served.every((p) => p.kafka_ms !== null && p.kafka_ms <= p.served_ms!)).toBe(true);
    expect(s.kafka_p95).not.toBeNull();

    const last = lastRunSnapshot();
    expect(last?.eps).toBe(40);
    expect(last?.stats.payments_60s).toBeGreaterThanOrEqual(s.payments_60s);
    expect(last?.landing.length).toBeGreaterThan(0);
  }, 15_000);

  it('attaches the features the scorer saw to flagged payments, read before the payment is published', async () => {
    const looked = new Set<string>();
    const lookedBeforePublish: boolean[] = [];
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(50),
      score: async (payments) => payments.map(() => ({ fraud_probability: 0.9, decision: 'DECLINE' as const, latencyMs: 5 })),
      produce: async (events) => {
        for (const e of events) if (!/^(probe_|warm_)/.test(e.customer_id)) lookedBeforePublish.push(looked.has(e.customer_id));
      },
      lookup: async (ids) => {
        for (const id of ids) looked.add(id);
        return { outputs: ids.map(() => ({ customer_txn_count_5m: 7, customer_avg_amount_30d: '42.5', note: 'x' })), latencyMs: 3 };
      },
    });
    const startedAt = Date.now();
    await startTraffic(20, 30);
    await sleep(1_200);
    const v = liveView();
    stopTraffic();
    const flagged = v.flagged.filter((d) => d.at >= startedAt);
    expect(flagged.length).toBeGreaterThan(3);
    expect(flagged.every((d) => d.features?.customer_txn_count_5m === 7 && d.features?.customer_avg_amount_30d === 42.5)).toBe(true);
    expect(flagged.every((d) => d.features && !('note' in d.features))).toBe(true); // numbers only
    expect(lookedBeforePublish.length).toBeGreaterThan(3);
    expect(lookedBeforePublish.every(Boolean)).toBe(true); // every flagged payment's features were read before publish
  }, 10_000);

  it('tries each profile like live traffic: features, score, then publish; card testing is a burst', async () => {
    const order: string[] = [];
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(50),
      score: async (payments) => {
        for (const p of payments) order.push(`score:${p.txn_id}`);
        return Promise.all(payments.map((p) => mockScore(p)));
      },
      produce: async (events) => {
        for (const e of events) if (!/^(probe_|warm_)/.test(e.customer_id)) order.push(`produce:${e.txn_id}`);
        await mockProduce(events);
      },
      lookup: mockLookup,
    });
    for (const profile of TRY_PROFILES) {
      const r = await tryPayment(profile);
      expect(r.profile).toBe(profile);
      expect(r.payments.length).toBe(profile === 'card_testing' ? 6 : 1);
      expect(new Set(r.payments.map((p) => p.txn_id)).size).toBe(r.payments.length);
      for (const p of r.payments) {
        expect(p.decision).not.toBeNull();
        expect(p.features).not.toBeNull();
        expect(order.indexOf(`score:${p.txn_id}`)).toBeLessThan(order.indexOf(`produce:${p.txn_id}`));
      }
    }
    const spike = (await tryPayment('account_takeover')).payments[0];
    expect(spike.payment_type).toBe('wire');
    expect(spike.dest).not.toBe(spike.origin);
  }, 20_000);

  it('shows a scorer error only while it is recent, and keeps the count', async () => {
    let failing = true;
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(50),
      score: async (payments) => payments.map((p) => (failing ? { error: 'online store unavailable' } : { fraud_probability: 0.1, decision: 'APPROVE' as const, latencyMs: 5 })),
      produce: async () => undefined,
      lookup: mockLookup,
    });
    await startTraffic(20, 30);
    await sleep(600);
    failing = false;
    await sleep(400);
    expect(stats().score_error).toBe('online store unavailable'); // just happened
    const errors = stats().score_errors;
    expect(errors).toBeGreaterThan(0);
    const real = Date.now;
    vi.spyOn(Date, 'now').mockImplementation(() => real() + SCORE_ERROR_SHOW_MS + 1_000);
    try {
      expect(stats().score_error).toBeNull(); // the scorer answers again: no stale banner
      expect(stats().score_errors).toBe(errors);
    } finally {
      vi.restoreAllMocks();
      stopTraffic();
    }
  }, 10_000);

  it('records a scorer failure on the payment and still writes it to Kafka', async () => {
    const produced: Payment[] = [];
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(50),
      score: async (payments) => payments.map(() => ({ error: 'scorer down' })),
      produce: async (events) => { produced.push(...events); },
      lookup: mockLookup,
    });
    const startedAt = Date.now();
    await startTraffic(20, 30);
    await sleep(1_200);
    const s = stats();
    const v = liveView();
    stopTraffic();
    expect(produced.filter((e) => !/^(probe_|warm_)/.test(e.customer_id)).length).toBeGreaterThan(5);
    expect(s.score_errors).toBeGreaterThan(5);
    expect(s.score_error).toBe('scorer down');
    const run = v.feed.filter((d) => d.at >= startedAt);
    expect(run.length).toBeGreaterThan(5);
    expect(run.every((d) => d.decision === null && d.error === 'scorer down')).toBe(true);
  }, 10_000);

  it('generates every fraud scenario with the right shape', async () => {
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(500), score: async (p) => p.map(() => ({ error: 'x' })), produce: async () => undefined, lookup: mockLookup,
    });
    await startTraffic(1, 10); // loads the customers
    stopTraffic();
    const seen = new Map<string, Payment[]>();
    for (let i = 0; i < 20_000; i++) {
      const { payment, scenario } = nextPayment(Date.now() + i * 2_500);
      seen.set(scenario, [...(seen.get(scenario) ?? []), payment]);
    }
    expect([...seen.keys()].sort()).toEqual(['account_takeover', 'amount_spike', 'card_testing', 'legit', 'travel']);
    expect(seen.get('card_testing')!.every((p) => p.payment_type === 'ecommerce' && p.amount <= 5)).toBe(true);
    expect(seen.get('account_takeover')!.every((p) => p.amount >= 2_000 && p.origin_country !== p.dest_country && ['wire', 'p2p_transfer'].includes(p.payment_type))).toBe(true);
    expect(seen.get('travel')!.every((p) => p.origin_country !== p.dest_country)).toBe(true);
    expect(seen.get('legit')!.every((p) => p.origin_country === p.dest_country)).toBe(true);
    const fraud = ['card_testing', 'account_takeover', 'amount_spike'].reduce((a, k) => a + seen.get(k)!.length, 0);
    expect(fraud / 20_000).toBeLessThan(0.15);
  });

  it('walks the customer pool before reusing a customer for everyday traffic', async () => {
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(2_000), score: async (p) => p.map(() => ({ error: 'x' })), produce: async () => undefined, lookup: mockLookup,
    });
    await startTraffic(1, 10);
    stopTraffic();
    // Far-apart timestamps so no burst is due: every draw takes the next customer from the shuffled pool.
    const ids: string[] = [];
    for (let i = 0; ids.length < 1_500; i++) {
      const { payment, scenario } = nextPayment(Date.now() + 1e9 + i * 1e7);
      if (scenario === 'legit' || scenario === 'travel' || scenario === 'amount_spike') ids.push(payment.customer_id);
    }
    expect(new Set(ids).size).toBe(ids.length);
  });
});
