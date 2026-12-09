import { describe, expect, it } from 'vitest';
import { SNIPPETS, SPECS } from './code';
import { AREAS, edgeKey, howModel, namesOf, type Edge, type HowModel, type Names } from './howModel';
import { route, type Rect } from './howRoute';
import type { AppConfig } from './api';

const names: Names = { topic: 'rtm-fraud-payments-jdoe', online: 'fraudstore', scorer: 'my-scorer', fvSchema: 'cat.sch' };
const ids = new Set(SPECS.map((s) => s.id));

/** Every reference a model makes must resolve inside the model (and every excerpt must exist). */
function checkConsistent(m: HowModel) {
  const boxes = new Set(m.boxes.map((b) => b.id));
  expect(boxes.size, 'box ids are unique').toBe(m.boxes.length);
  const keys = new Set(m.edges.map(edgeKey));
  expect(keys.size, 'edges are unique').toBe(m.edges.length);
  for (const e of m.edges) {
    expect(boxes.has(e.from), `edge from ${e.from}`).toBe(true);
    expect(boxes.has(e.to), `edge to ${e.to}`).toBe(true);
  }
  for (const b of m.boxes) {
    expect(AREAS, b.id).toContain(b.area);
    expect(ids.has(b.code), `${b.id} -> ${b.code}`).toBe(true);
  }
  for (const s of m.steps) {
    for (const id of s.boxes) expect(boxes.has(id), `${s.key} box ${id}`).toBe(true);
    for (const k of s.edges) expect(keys.has(k), `${s.key} edge ${k}`).toBe(true);
    for (const c of s.code) expect(ids.has(c), `${s.key} code ${c}`).toBe(true);
    expect(s.code.length, s.key).toBeGreaterThan(0);
    // An edge's two ends are lit in the step that draws it.
    for (const k of s.edges) {
      const [from, to] = k.split('>');
      expect(s.boxes, `${s.key} lights both ends of ${k}`).toEqual(expect.arrayContaining([from, to]));
    }
  }
  // Each box's own excerpt is offered by some step, so a click always lands on a tab that exists.
  for (const b of m.boxes) expect(m.steps.some((s) => s.code.includes(b.code)), `${b.id} has a step`).toBe(true);
  // Every edge is drawn in some step.
  for (const k of keys) expect(m.steps.some((s) => s.edges.includes(k)), `${k} is drawn`).toBe(true);
}

/** Every string a model draws: boxes, edges, the block, steps. Excerpts are checked separately. */
const drawnText = (m: HowModel) => JSON.stringify({
  block: m.block, boxes: m.boxes, edges: m.edges,
  steps: m.steps.map((s) => ({ key: s.key, title: s.title, body: s.body })),
});

describe('How it works model (Feature Views)', () => {
  const m = howModel(names);

  it('is the Feature Views track only: no DIY text, box, edge, step or excerpt', () => {
    expect(drawnText(m)).not.toMatch(/DIY|diy|Spark|decisions table|RTM_02/);
    expect(m.steps.flatMap((s) => s.code).some((c) => c.startsWith('diy') || c.startsWith('app_diy'))).toBe(false);
  });

  it('names the steps by what they do, in order', () => {
    expect(m.steps.map((s) => s.key)).toEqual(['fv_score', 'fv_stream', 'fv_features', 'fv_serve', 'fv_train']);
    expect(m.steps.map((s) => s.title)).toEqual([
      '1 · Publish stream data', '2 · Process streaming', '3 · Process batch', '4 · Inference-time lookup', '5 · Train a model',
    ]);
    expect(m.steps[0].code).toEqual(expect.arrayContaining(['app_score', 'app_produce']));
    expect(m.steps[1].code).toEqual(expect.arrayContaining(['stream', 'streaming_features']));
    expect(m.steps[2].code).toEqual(expect.arrayContaining(['batch_features', 'materialize']));
    expect(m.steps[4].code).toEqual(['training_set']);
  });

  it('opens on the Feature View definitions wherever features are computed or looked up', () => {
    expect(m.steps[1].code[0]).toBe('streaming_features');
    expect(m.steps[2].code[0]).toBe('batch_features');
    expect(m.steps[3].code.slice(0, 2)).toEqual(['batch_features', 'streaming_features']);
    expect(m.steps[3].code).toEqual(expect.arrayContaining(['udf', 'endpoints']));
  });

  it('serves from one Model Serving block, with no FeatureSpec', () => {
    expect(m.boxes.filter((b) => /Model Serving/.test(b.title))).toHaveLength(1);
    expect(drawnText(m)).not.toMatch(/FeatureSpec/);
    expect(m.steps.flatMap((s) => s.code)).not.toContain('feature_spec');
    const serving = m.boxes.find((b) => b.id === 'serving')!;
    expect(serving.sub).toMatch(/looks up features/);
    expect(serving.sub).toMatch(/Python UDF/);
    expect(serving.sub).toMatch(/prediction/);
  });

  it('says what each part does', () => {
    const sub = (id: string) => m.boxes.find((b) => b.id === id)!.sub;
    expect(sub('rtm')).toMatch(/RocksDB/);
    expect(sub('rtm')).toMatch(/model-ready/);
    expect(sub('ingest')).toMatch(/managed ingestion table/);
    expect(sub('ingest')).toMatch(/backfills/);
    expect(sub('online')).toMatch(/partial aggregates/);
    expect(sub('online')).toMatch(/batch and streaming/);
  });

  it('labels the rows streaming and batch, not a Feature Views track', () => {
    expect(m.block.stream).toBe('Streaming');
    expect(m.block.batch).toMatch(/^Batch/);
    expect(drawnText(m)).not.toMatch(/Feature Views [Tt]rack/);
  });

  it('is internally consistent', () => checkConsistent(m));

  it('shows no DIY text in the code excerpts its steps offer', () => {
    for (const id of new Set(m.steps.flatMap((s) => s.code))) {
      const snippet = SNIPPETS.find((s) => s.id === id)!;
      expect(snippet.html.replace(/<[^>]+>/g, ''), id).not.toMatch(/DIY|diy|RTM_02|Spark/);
    }
  });

  it('shows what a streaming Feature View is: source, entity, time column and window', () => {
    const text = SNIPPETS.find((s) => s.id === 'streaming_features')!.html.replace(/<[^>]+>/g, '');
    for (const part of ['StreamSource', 'entity=', 'timeseries_column=', 'RollingWindow', 'SawtoothWindow']) expect(text).toContain(part);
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
    const into = m.edges.filter((e) => e.to === 'trainfv');
    expect(new Set(into.map((e) => e.kind))).toEqual(new Set(['batch', 'stream']));
    expect(m.boxes.find((b) => b.id === 'trainfv')!.title).toMatch(/Point-in-time/);
    expect(drawnText(m)).not.toMatch(/[Oo]ut[- ]of[- ]time/);
  });

  it('lays the boxes out like the fraud console diagram', () => {
    const area = (a: string) => m.boxes.filter((b) => b.area === a).map((b) => b.id);
    expect(area('left')).toEqual(['kafka', 'delta']);
    expect(area('stream')).toEqual(['ingest', 'rtm', 'online']);
    expect(area('batch')).toEqual(['batchfv']);
    expect(area('right')).toEqual(['serving', 'trainfv']);
    expect(area('bottom')).toEqual(['fvconsole']);
  });
});

describe('edge routes', () => {
  const rect = (l: number, t: number, w: number, h: number): Rect => ({ l, r: l + w, t, b: t + h, cx: l + w / 2, cy: t + h / 2 });
  const e = (r: Edge['route'], extra: Partial<Edge> = {}): Edge => ({ from: 'a', to: 'b', kind: 'stream', route: r, ...extra });
  const left = rect(0, 100, 100, 60);
  const right = rect(300, 110, 100, 60);

  it('draws a same-row edge between the facing sides, in either direction', () => {
    expect(route(e('h'), left, right).d).toBe('M100,135 H300');
    expect(route(e('h'), right, left).d).toBe('M300,135 H100');
    expect(route(e('h', { dy: 10 }), left, right).d).toBe('M100,145 H300');
  });

  it('centers a same-row label in the gap, even next to a wide box', () => {
    const wide = rect(0, 100, 600, 80);
    const box = rect(700, 110, 100, 60);
    expect(route(e('h', { label: 'x' }), wide, box).label!.x).toBe(650);
    expect(route(e('h', { label: 'x' }), box, wide).label!.x).toBe(650);
  });

  it('starts and ends every route on the boxes it joins', () => {
    const top = rect(300, 0, 100, 60);
    const wide = rect(0, 200, 400, 80);
    const cases: [Edge['route'], Rect, Rect][] = [
      ['h', left, right], ['up', wide, top], ['down', top, wide], ['vert', right, top], ['gap', top, rect(500, 300, 100, 60)],
      ['side', rect(300, 400, 100, 60), top], ['around', rect(300, 400, 100, 60), left],
    ];
    for (const [r, a, b] of cases) {
      const d = route(e(r), a, b).d;
      const [x0, y0] = d.slice(1).split(/[\s,]/).map(Number);
      expect(x0 >= a.l && x0 <= a.r && y0 >= a.t && y0 <= a.b, `${r} starts on the source (${d})`).toBe(true);
      const last = d.trim().split(/\s+/).pop()!;
      const v = Number(last.slice(1));
      expect(last[0] === 'H' ? v === b.l || v === b.r : v === b.t || v === b.b, `${r} ends on the target (${last})`).toBe(true);
    }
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
