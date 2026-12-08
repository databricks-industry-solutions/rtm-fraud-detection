import { describe, expect, it } from 'vitest';
import { kafkaMessages, nextPayment, startStream, startTraffic, stats, stopTraffic, trafficState, tryPayment, TRY_PROFILES, type Payment } from './stream';
import { mockCustomers, mockDiyFeed } from './mock';
import { producedAt, resetLedger } from './ledger';
import { pct } from './view';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const KEYS: (keyof Payment)[] = ['txn_id', 'customer_id', 'account_id', 'event_time', 'amount', 'payment_type', 'merchant_category', 'origin_country', 'dest_country'];

function start(customers: number, produce: (events: Payment[]) => Promise<void>) {
  startStream({
    host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't',
    customers: () => mockCustomers(customers), produce,
  });
}

describe('payment stream (DIY track: generate, stamp, produce)', () => {
  it('tries each profile: publishes, then returns the DIY job\'s decision from Lakebase', async () => {
    const order: string[] = [];
    start(50, async (events) => {
      for (const e of events) order.push(e.txn_id);
      mockDiyFeed(events); // the simulated job decides each payment and its decision "commits" ~60 ms later
    });
    for (const profile of TRY_PROFILES) {
      const r = await tryPayment(profile);
      expect(r.payments.length).toBe(profile === 'card_testing' ? 6 : 1);
      for (const p of r.payments) {
        expect(order).toContain(p.txn_id);
        expect(p.decision?.txn_id).toBe(p.txn_id);
        expect(p.decision?.customer_id).toBe(r.customer_id);
      }
    }
  }, 30_000);

  it('pct uses nearest rank', () => {
    expect(pct([], 95)).toBeNull();
    expect(pct([5, 1, 3, 2, 4], 50)).toBe(3);
    expect(pct(Array.from({ length: 100 }, (_, i) => i + 1), 95)).toBe(95);
  });

  it('produces every payment with the spec schema, event_time stamped at the send, and records it in the ledger', async () => {
    resetLedger();
    const produced: Payment[] = [];
    start(200, async (events) => { produced.push(...events); });

    await startTraffic(40, 60);
    expect(trafficState()).toMatchObject({ running: true, eps: 40 });
    await sleep(1_200);
    const s = stats();
    stopTraffic();

    expect(produced.length).toBeGreaterThan(20);
    for (const e of produced.slice(0, 20)) expect(Object.keys(e).sort()).toEqual([...KEYS].sort());
    expect(produced.every((e) => /^[A-Z]{2}$/.test(e.origin_country) && /^[A-Z]{2}$/.test(e.dest_country))).toBe(true);
    // event_time is one of the send times: each tick stamps its whole batch with one ISO time, ms precision, UTC.
    expect(produced.every((e) => /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(e.event_time))).toBe(true);
    const sendTimes = new Set(produced.map((e) => e.event_time));
    expect(sendTimes.size).toBeLessThan(produced.length);
    // Every produced payment is in the ledger (the DIY match-up by txn_id).
    expect(produced.every((e) => producedAt(e.txn_id) !== undefined)).toBe(true);
    expect(s.produced_60s).toBeGreaterThanOrEqual(produced.length - 12);
    expect(s.customers).toBe(200);
    expect(s.customers_error).toBeNull();
  }, 15_000);

  it('keys each Kafka message by customer_id, with the payment as the JSON value', () => {
    const e = nextPayment(Date.now()).payment;
    const [m] = kafkaMessages([e]);
    expect(m.key).toBe(e.customer_id);
    expect(JSON.parse(m.value)).toEqual(e);
  });

  it('keeps the error on the traffic state when a produce fails, and does not stop the run', async () => {
    start(50, async () => { throw new Error('kafka down'); });
    await startTraffic(20, 30);
    await sleep(600);
    expect(trafficState()).toMatchObject({ running: true });
    expect(JSON.stringify(trafficState())).toContain('kafka down');
    stopTraffic();
    expect(trafficState()).toEqual({ running: false });
  }, 10_000);

  it('generates every fraud scenario with the right shape', async () => {
    start(500, async () => undefined);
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
    start(2_000, async () => undefined);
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
