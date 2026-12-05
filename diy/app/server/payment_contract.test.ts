// Contract: the payments this app produces match contracts/payment_event.schema.json (repo root, shared by both tracks).
// No JSON-schema library: the checks below read the schema's required fields, property types and enum, and hand-check
// the rest (ISO-8601 time with milliseconds and Z, Kafka key = customer_id).
import { readFileSync } from 'node:fs';
import { beforeAll, describe, expect, it } from 'vitest';
import { kafkaMessages, nextPayment, startStream, startTraffic, stopTraffic, type Payment } from './stream';
import { mockCustomers } from './mock';

// This file is diy/app/server/, so ../../../ is the repo root.
const SCHEMA_PATH = new URL('../../../contracts/payment_event.schema.json', import.meta.url);

interface PropertyDef { type?: string; enum?: string[] }
interface EventSchema { required: string[]; additionalProperties: boolean; properties: Record<string, PropertyDef> }
const schema = JSON.parse(readFileSync(SCHEMA_PATH, 'utf8')) as EventSchema;

const ISO_MS_Z = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;

/** Every way one payload breaks the schema. An empty list means it conforms. */
function violations(e: Record<string, unknown>): string[] {
  const out: string[] = [];
  const keys = Object.keys(e).sort();
  const required = [...schema.required].sort();
  if (JSON.stringify(keys) !== JSON.stringify(required)) out.push(`fields ${keys.join(',')} != required ${required.join(',')}`);
  for (const [name, def] of Object.entries(schema.properties)) {
    const v = e[name];
    if (def.type === 'string' && typeof v !== 'string') out.push(`${name} is ${typeof v}, not string`);
    if (def.type === 'number' && typeof v !== 'number') out.push(`${name} is ${typeof v}, not number`);
    if (def.enum && !def.enum.includes(v as string)) out.push(`${name}=${String(v)} not in enum`);
  }
  if (typeof e.event_time !== 'string' || !ISO_MS_Z.test(e.event_time)) out.push(`event_time ${String(e.event_time)} is not ISO-8601 with ms and Z`);
  else if (new Date(e.event_time).toISOString() !== e.event_time) out.push(`event_time ${e.event_time} does not round-trip`);
  return out;
}

describe('payment event contract (contracts/payment_event.schema.json)', () => {
  beforeAll(async () => {
    // The generator draws from the customer pool, so load it (a one-second run that produces nothing).
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't',
      customers: () => mockCustomers(300), produce: async () => undefined,
    });
    await startTraffic(1, 1);
    stopTraffic();
  });

  it('the schema is the one this track is checked against: 9 required fields, closed, payment_type enum', () => {
    expect(schema.additionalProperties).toBe(false);
    expect(schema.required).toHaveLength(9);
    expect(Object.keys(schema.properties).sort()).toEqual([...schema.required].sort());
    expect(schema.properties.payment_type.enum).toEqual(['card_present', 'ecommerce', 'p2p_transfer', 'wire', 'ach']);
  });

  it('every payment the generator draws conforms, and covers every payment_type in the enum', () => {
    const seenTypes = new Set<string>();
    const bad: string[] = [];
    for (let i = 0; i < 5_000; i++) {
      // Spread the draws in time so bursts start and finish: every scenario's payments are checked.
      const { payment } = nextPayment(Date.now() + i * 3_000);
      seenTypes.add(payment.payment_type);
      bad.push(...violations({ ...payment }));
    }
    expect(bad.slice(0, 5)).toEqual([]);
    expect([...seenTypes].sort()).toEqual([...schema.properties.payment_type.enum!].sort());
  });

  it('the payloads the producer writes to Kafka conform, and each message is keyed by customer_id', async () => {
    const produced: Payment[] = [];
    startStream({
      host: 'https://example.invalid', getToken: async () => 't', connection: 'c', credential: 'c', topic: 't',
      customers: () => mockCustomers(300),
      produce: async (events) => { produced.push(...events); },
    });
    await startTraffic(100, 5);
    await new Promise((r) => setTimeout(r, 800));
    stopTraffic();

    expect(produced.length).toBeGreaterThan(30);
    const bad = produced.flatMap((e) => violations({ ...e }));
    expect(bad.slice(0, 5)).toEqual([]);

    const messages = kafkaMessages(produced);
    expect(messages).toHaveLength(produced.length);
    messages.forEach((m, i) => {
      expect(m.key).toBe(produced[i].customer_id);
      expect(JSON.parse(m.value)).toEqual(produced[i]);
    });
  }, 15_000);

  it('a violation is reported, so the checks above can fail', () => {
    const good = nextPayment(Date.now()).payment as unknown as Record<string, unknown>;
    expect(violations(good)).toEqual([]);
    expect(violations({ ...good, event_time: '2026-12-04 10:00:00' })).toEqual(expect.arrayContaining([expect.stringContaining('ISO-8601')]));
    expect(violations({ ...good, payment_type: 'crypto' })).toEqual(expect.arrayContaining([expect.stringContaining('enum')]));
    expect(violations({ ...good, amount: '12.5' })).toEqual(expect.arrayContaining([expect.stringContaining('amount')]));
    expect(violations({ ...good, probe: true })).toEqual(expect.arrayContaining([expect.stringContaining('fields')]));
  });
});
