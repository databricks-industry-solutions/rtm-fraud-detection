import { describe, expect, it } from 'vitest';
import { SNIPPETS, SPECS } from './code';
import { edgeKey, howModel, namesOf, type HowModel, type Names } from './howModel';
import type { AppConfig } from './api';

const names: Names = { topic: 'rtm-fraud-payments-jdoe', online: 'fraudstore', scorer: 'my-scorer', fvSchema: 'cat.sch' };
const ids = new Set(SPECS.map((s) => s.id));

/** Every reference a model makes must resolve inside the model (and every excerpt must exist). */
function checkConsistent(m: HowModel) {
  const boxes = new Set(m.boxes.map((b) => b.id));
  expect(boxes.size, 'box ids are unique').toBe(m.boxes.length);
  const keys = new Set(m.edges.map(edgeKey));
  for (const e of m.edges) {
    expect(boxes.has(e.from), `edge from ${e.from}`).toBe(true);
    expect(boxes.has(e.to), `edge to ${e.to}`).toBe(true);
  }
  for (const b of m.boxes) {
    expect(b.row, b.id).toBeGreaterThanOrEqual(0);
    expect(b.row, b.id).toBeLessThan(m.rows);
    expect(b.col, b.id).toBeGreaterThanOrEqual(1);
    expect(b.col + b.span - 1, b.id).toBeLessThanOrEqual(m.cols);
    expect(ids.has(b.code), `${b.id} -> ${b.code}`).toBe(true);
  }
  for (const s of m.steps) {
    for (const id of s.boxes) expect(boxes.has(id), `${s.key} box ${id}`).toBe(true);
    for (const k of s.edges) expect(keys.has(k), `${s.key} edge ${k}`).toBe(true);
    for (const c of s.code) expect(ids.has(c), `${s.key} code ${c}`).toBe(true);
    expect(s.code.length, s.key).toBeGreaterThan(0);
  }
  // Each box's own excerpt is offered by some step, so a click always lands on a tab that exists.
  for (const b of m.boxes) expect(m.steps.some((s) => s.code.includes(b.code)), `${b.id} has a step`).toBe(true);
  // A lane's boxes sit in that lane's row (the lane label is drawn above it).
  for (const l of m.lanes) expect(l.row).toBeLessThan(m.rows);
}

/** Every string a model draws: boxes, edges, lanes, steps. Excerpts are checked separately. */
const drawnText = (m: HowModel) => JSON.stringify({
  boxes: m.boxes, edges: m.edges, lanes: m.lanes,
  steps: m.steps.map((s) => ({ key: s.key, title: s.title, body: s.body })),
});

describe('How it works model (Feature Views)', () => {
  const m = howModel(names);

  it('is the Feature Views track only: no DIY text, box, lane, edge, step or excerpt', () => {
    expect(m.boxes.some((b) => b.track === 'offline')).toBe(false);
    expect(drawnText(m)).not.toMatch(/DIY|diy|Spark|decisions table|RTM_02/);
    expect(m.lanes.map((l) => l.label).join(' ')).not.toMatch(/DIY/i);
    expect(m.steps.flatMap((s) => s.code).some((c) => c.startsWith('diy') || c.startsWith('app_diy'))).toBe(false);
  });

  it('has the walkthrough in order: score and publish, streaming, batch, lookup, training', () => {
    expect(m.steps.map((s) => s.key)).toEqual(['fv_score', 'fv_stream', 'fv_features', 'fv_serve', 'fv_train']);
    expect(m.steps[0].code).toEqual(expect.arrayContaining(['app_score', 'app_produce']));
    expect(m.steps[1].code).toEqual(expect.arrayContaining(['stream', 'streaming_features']));
    expect(m.steps[2].code).toEqual(expect.arrayContaining(['batch_features', 'materialize']));
    expect(m.steps[3].code).toEqual(expect.arrayContaining(['endpoints', 'udf', 'batch_features']));
    expect(m.steps[3].code).not.toContain('feature_spec'); // Model Serving looks features up itself
    expect(m.steps[4].code).toEqual(['training_set']);
  });

  it('is internally consistent', () => checkConsistent(m));

  it('shows no DIY text in the code excerpts its steps offer', () => {
    for (const id of new Set(m.steps.flatMap((s) => s.code))) {
      const snippet = SNIPPETS.find((s) => s.id === id)!;
      expect(snippet.html.replace(/<[^>]+>/g, ''), id).not.toMatch(/DIY|diy|RTM_02|Spark/);
    }
  });

  it('keeps the bus as the one shared box, and the console sits on the Feature Views lane', () => {
    expect(m.boxes.find((b) => b.id === 'kafka')?.bus).toBe(true);
    expect(m.boxes.find((b) => b.id === 'fvconsole')?.row).toBe(1);
  });

  it('names the live topic, store, endpoint and schema, and nothing hardcoded', () => {
    const text = JSON.stringify(m);
    expect(text).toContain('rtm-fraud-payments-jdoe');
    expect(text).toContain('fraudstore');
    expect(text).toContain('my-scorer');
    expect(text).toContain('cat.sch');
    expect(text).not.toContain('fins-payment-events');
    expect(text).not.toContain('fraudfv');
    expect(text).not.toContain('fraud-scorer-realtime');
  });

  it('trains point in time on batch and streaming history', () => {
    const train = m.steps[4];
    expect(train.title).toMatch(/Train/);
    expect(train.edges).toEqual(expect.arrayContaining(['batchfv>trainfv', 'ingest>trainfv']));
    expect(drawnText(m)).not.toMatch(/[Oo]ut-of-time/);
  });

  it('has the online lane and the offline lane', () => {
    expect(m.rows).toBe(3);
    expect(m.lanes.map((l) => l.row)).toEqual([1, 2]);
  });
});

describe('names from the live config', () => {
  it('reads the topic, store, endpoint and schema from /api/config', () => {
    const c: AppConfig = {
      catalog: 'cat', schema: 'sch', scorer_endpoint: 'scorer-x', feature_endpoint: 'feat-x', kafka_topic: 'topic-x', online_store: 'store-x', mock: true,
    };
    expect(namesOf(c)).toEqual({ topic: 'topic-x', online: 'store-x', scorer: 'scorer-x', fvSchema: 'cat.sch' });
    expect(namesOf(null).topic).toBe('the payments topic');
  });
});
