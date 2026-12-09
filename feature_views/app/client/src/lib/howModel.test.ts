import { describe, expect, it } from 'vitest';
import { SNIPPETS, SPECS } from './code';
import { howModel, namesOf, type HowModel, type Names } from './howModel';
import type { AppConfig } from './api';

const names: Names = { topic: 'rtm-fraud-payments-jdoe', online: 'fraudstore', scorer: 'my-scorer', fvSchema: 'cat.sch' };
const ids = new Set(SPECS.map((s) => s.id));
const allBoxes = (m: HowModel) => [...m.left, ...m.fsRow, m.lakehouse, ...m.right, ...m.bottom];

/** Everything the diagram draws as text: boxes, edge labels, step titles and bodies. Excerpts are checked separately. */
const drawnText = (m: HowModel) => JSON.stringify({ boxes: allBoxes(m), edges: m.edges, steps: m.steps.map((s) => ({ t: s.t, b: s.b })) });

describe('How it works model (Feature Views)', () => {
  const m = howModel(names);

  it('is the fraud console diagram without the FeatureSpec box', () => {
    expect(m.left.map((b) => b.id)).toEqual(['stream', 'lhdata']);
    expect(m.fsRow.map((b) => b.id)).toEqual(['ingest', 'rtm', 'lakebase']);
    expect(m.lakehouse.id).toBe('lakehouse');
    expect(m.right.map((b) => b.id)).toEqual(['scorer', 'train']);
    expect(m.bottom.map((b) => b.id)).toEqual(['app']);
    expect(drawnText(m)).not.toMatch(/FeatureSpec/);
    expect(m.steps.flatMap((s) => s.code)).not.toContain('feature_spec');
    // Lakebase feeds Model Serving directly
    expect(m.edges.some((e) => e.f === 'lakebase' && e.t === 'scorer')).toBe(true);
  });

  it('describes batch as final values and Sawtooth as partial aggregates, and backfills as streaming', () => {
    expect(m.steps[2].b).toContain('batch features as final values, Sawtooth features as daily partial aggregates');
    expect(m.steps[2].b).not.toContain('pre-aggregated');
    expect(m.steps[1].b).toContain('streaming backfills');
    expect(m.steps[1].b).not.toContain('online store backfills');
  });

  it('names the steps by what they do, in order', () => {
    expect(m.steps.map((s) => s.t)).toEqual([
      '1 · Publish stream data', '2 · Process streaming', '3 · Process batch', '4 · Inference-time lookup', '5 · Train a model',
    ]);
    expect(m.steps[0].code).toEqual(['app_produce', 'app_generate']);
    expect(m.steps[1].code[0]).toBe('streaming_features');
    expect(m.steps[2].code[0]).toBe('batch_features');
    expect(m.steps[3].code).toEqual(['udf', 'endpoints', 'app_score', 'app_score_request', 'app_query']);
    // step 1 is publishing only: Kafka lit, no scoring arrow
    expect(m.edges.filter((e) => e.steps.includes(1))).toEqual([]);
    expect([...m.left, ...m.fsRow, m.lakehouse, ...m.right, ...m.bottom].filter((b) => b.s.includes(1)).map((b) => b.id)).toEqual(['stream']);
    expect(m.steps[4].code).toEqual(['training_set']);
  });

  it('is internally consistent', () => {
    const boxes = allBoxes(m);
    const idsInModel = new Set(boxes.map((b) => b.id));
    expect(idsInModel.size, 'box ids are unique').toBe(boxes.length);
    const n = m.steps.length;
    for (const b of boxes) {
      expect(ids.has(m.boxCode[b.id]), `${b.id} -> ${m.boxCode[b.id]}`).toBe(true);
      // a click on a box lands on a step that offers its excerpt
      expect(m.steps.some((s) => s.code.includes(m.boxCode[b.id])), `${b.id} has a step`).toBe(true);
      for (const s of b.s) expect(s >= 1 && s <= n, `${b.id} step ${s}`).toBe(true);
    }
    for (const e of m.edges) {
      expect(idsInModel.has(e.f), `edge from ${e.f}`).toBe(true);
      expect(idsInModel.has(e.t), `edge to ${e.t}`).toBe(true);
      expect(e.steps.length, `${e.f}>${e.t} is drawn`).toBeGreaterThan(0);
      for (const s of e.steps) {
        // both ends are lit in every step that draws the edge
        for (const id of [e.f, e.t]) expect(boxes.find((b) => b.id === id)!.s, `${e.f}>${e.t} lights ${id} in step ${s}`).toContain(s);
      }
    }
    for (const s of m.steps) {
      expect(s.code.length, s.t).toBeGreaterThan(0);
      for (const c of s.code) expect(ids.has(c), `${s.t} code ${c}`).toBe(true);
    }
  });

  it('is the Feature Views track only: no DIY text or excerpt', () => {
    expect(drawnText(m)).not.toMatch(/DIY|diy|Spark|decisions table|RTM_02/);
    for (const id of new Set(m.steps.flatMap((s) => s.code))) {
      const snippet = SNIPPETS.find((s) => s.id === id)!;
      expect(snippet.html.replace(/<[^>]+>/g, ''), id).not.toMatch(/DIY|diy|RTM_02|Spark/);
    }
  });

  it('shows what a streaming Feature View is: source, entity, time column and window', () => {
    const text = SNIPPETS.find((s) => s.id === 'streaming_features')!.html.replace(/<[^>]+>/g, '');
    for (const part of ['StreamSource', 'entity=', 'timeseries_column=', 'RollingWindow', 'SawtoothWindow']) expect(text).toContain(part);
  });

  it('trains point in time on batch and streaming, never out of time', () => {
    expect(m.right.find((b) => b.id === 'train')!.span).toMatch(/point in time · batch \+ streaming/);
    expect(m.edges.some((e) => e.f === 'lakehouse' && e.t === 'train')).toBe(true);
    expect(drawnText(m)).not.toMatch(/[Oo]ut[- ]of[- ]time/);
  });

  it('names the live topic, store and endpoint, and nothing hardcoded', () => {
    const text = JSON.stringify(m);
    expect(text).toContain('rtm-fraud-payments-jdoe');
    expect(text).toContain('fraudstore');
    expect(text).toContain('my-scorer');
    expect(text).not.toContain('fins-payment-events');
    expect(text).not.toContain('fraudfv');
    expect(text).not.toContain('fraud-scorer-realtime');
  });
});

describe('names from the live config', () => {
  it('reads the topic, store, endpoint and schema from /api/config', () => {
    const c: AppConfig = {
      catalog: 'cat', schema: 'sch', scorer_endpoint: 'scorer-x', feature_endpoint: 'feat-x', kafka_topic: 'topic-x', online_store: 'store-x', mock: true,
    };
    expect(namesOf(c)).toEqual({ topic: 'topic-x', online: 'store-x', scorer: 'scorer-x', fvSchema: 'cat.sch' });
    expect(namesOf(null).topic).toBe('the payments topic');
    expect(howModel(namesOf(null)).fsRow.find((b) => b.id === 'lakebase')!.span).toBe('online store');
  });
});
