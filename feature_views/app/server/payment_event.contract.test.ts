// Contract: every payment the generator produces is a payment_event (contracts/payment_event.schema.json, the Kafka
// value both tracks share), and the probe and warm events follow the schema's x-conventions. The schema is checked by
// hand here (no JSON-schema dependency): the subset this app relies on, which is what the schema file asks of a producer.
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { beforeAll, describe, expect, it } from 'vitest';
import { kafkaMessage, nextPayment, startStream, startTraffic, stopTraffic, type Payment, type ScoreResult } from './stream';
import { mockCustomers, mockLookup, mockProduce, mockScore } from './mock';

interface Prop { type: string; enum?: string[]; format?: string }
interface Schema {
  required: string[];
  additionalProperties: boolean;
  properties: Record<string, Prop>;
  'x-conventions': { non_payment_records: { customer_id_prefixes: string[] } };
}

// contracts/ sits at the repo root; this file is in feature_views/app/server.
const SCHEMA_PATH = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../../contracts/payment_event.schema.json');
const schema = JSON.parse(readFileSync(SCHEMA_PATH, 'utf8')) as Schema;
const isIsoMsZ = (v: unknown) => typeof v === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(v) && new Date(v).toISOString() === v;

/** Every way the record breaks the schema, empty when it conforms. */
function violations(e: Record<string, unknown>): string[] {
  const out: string[] = [];
  for (const k of schema.required) if (!(k in e)) out.push(`missing ${k}`);
  if (!schema.additionalProperties) for (const k of Object.keys(e)) if (!(k in schema.properties)) out.push(`extra ${k}`);
  for (const [k, p] of Object.entries(schema.properties)) {
    if (!(k in e)) continue;
    const v = e[k];
    const typeOk = p.type === 'number' ? typeof v === 'number' && Number.isFinite(v) : typeof v === p.type;
    if (!typeOk) out.push(`${k} is not a ${p.type}`);
    if (p.enum && !p.enum.includes(v as string)) out.push(`${k} = ${String(v)} is not in the enum`);
    if (p.format === 'date-time' && !isIsoMsZ(v)) out.push(`${k} is not ISO-8601 with milliseconds and Z: ${String(v)}`);
  }
  return out;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const isNonPayment = (e: { customer_id: string }) => schema['x-conventions'].non_payment_records.customer_id_prefixes.some((p) => e.customer_id.startsWith(p));

describe('payment_event contract (contracts/payment_event.schema.json)', () => {
  // nextPayment() draws from the customer pool, which startTraffic() loads: start the generator once with a fake Kafka.
  beforeAll(async () => {
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(500),
      score: async (payments): Promise<ScoreResult[]> => payments.map(() => ({ error: 'not scored in this test' })),
      produce: async () => undefined,
      lookup: mockLookup,
    });
    await startTraffic(1, 10);
    stopTraffic();
  });

  it('the schema file has the fields this check reads', () => {
    expect(schema.required).toHaveLength(9);
    expect(schema.additionalProperties).toBe(false);
    expect(schema.properties.payment_type.enum).toEqual(['card_present', 'ecommerce', 'p2p_transfer', 'wire', 'ach']);
    expect(schema.properties.event_time.format).toBe('date-time');
  });

  it('a payment from every scenario has exactly the required fields, typed, with a valid enum, time and key', () => {
    const seen = new Set<string>();
    for (let i = 0; i < 20_000; i++) {
      const { payment, scenario } = nextPayment(Date.now() + i * 2_500);
      seen.add(scenario);
      const rec = payment as unknown as Record<string, unknown>;
      expect(violations(rec), `${scenario}: ${JSON.stringify(payment)}`).toEqual([]);
      expect(kafkaMessage(payment).key).toBe(payment.customer_id);
    }
    expect([...seen].sort()).toEqual(['account_takeover', 'amount_spike', 'card_testing', 'legit', 'travel']);
  });

  it('the Kafka key is customer_id and the value is the payment JSON, unchanged', () => {
    const p: Payment = nextPayment().payment;
    const m = kafkaMessage(p);
    expect(m.key).toBe(p.customer_id);
    expect(JSON.parse(m.value)).toEqual(p);
  });

  it('the traffic on the topic: payments conform, and probe events follow the non-payment conventions', async () => {
    const produced: Payment[] = [];
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't', warmupMs: 0,
      customers: () => mockCustomers(200),
      score: async (payments): Promise<ScoreResult[]> => Promise.all(payments.map((p) => mockScore(p))),
      produce: async (events) => {
        produced.push(...events);
        await mockProduce(events);
      },
      lookup: mockLookup,
    });
    await startTraffic(60, 30);
    await sleep(1_500);
    stopTraffic();

    const payments = produced.filter((e) => !isNonPayment(e));
    const probes = produced.filter((e) => e.customer_id.startsWith('probe'));
    expect(payments.length).toBeGreaterThan(20);
    expect(probes.length).toBeGreaterThan(0);
    for (const e of payments) {
      expect(violations(e as unknown as Record<string, unknown>)).toEqual([]);
      expect(kafkaMessage(e).key).toBe(e.customer_id);
    }
    // Probe events: a fresh key with the probe prefix, and a valid event like any other record on the topic.
    for (const e of probes) {
      expect(e.customer_id).toMatch(/^probe_[0-9a-f]{12}$/);
      expect(violations(e as unknown as Record<string, unknown>)).toEqual([]);
    }
  }, 10_000);
});
