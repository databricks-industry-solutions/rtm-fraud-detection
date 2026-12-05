import { describe, expect, it } from 'vitest';
import { SNIPPETS, SPECS } from './code';
import { edgeKey, howModel, namesOf, type HowModel, type Names } from './howModel';
import type { AppConfig } from './api';

const names: Names = { topic: 'rtm-fraud-payments-jdoe', diySchema: 'rtm_diy_x' };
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

/** Every string the model draws: boxes, edges, lanes, steps. Excerpts are checked separately. */
const drawnText = (m: HowModel) => JSON.stringify({
  boxes: m.boxes, edges: m.edges, lanes: m.lanes,
  steps: m.steps.map((s) => ({ key: s.key, title: s.title, body: s.body })),
});

describe('How it works model (DIY track only)', () => {
  const m = howModel(names);

  it('is the DIY track and its offline training row: no Feature Views anything', () => {
    expect(drawnText(m)).not.toMatch(/Feature Views|feature_view|FeatureSpec|scorer|online store|Feature Serving|RTM_0/i);
    const code = m.steps.flatMap((s) => s.code);
    expect(code.some((c) => c.startsWith('batch_') || c.startsWith('streaming_') || c === 'feature_spec' || c === 'endpoints' || c === 'training_set')).toBe(false);
    expect(code.some((c) => c === 'app_score' || c === 'app_score_request' || c === 'app_query' || c === 'app_freshness')).toBe(false);
  });

  it('has the DIY steps in order: Kafka, state, rules and model, sink, console', () => {
    expect(m.steps.map((s) => s.key)).toEqual(['kafka', 'diy_state', 'diy_score', 'diy_sink', 'diy_console']);
  });

  it('is internally consistent', () => checkConsistent(m));

  it('shows the producer stamping event_time, then the Kafka read, state, rules, model, sink and readiness', () => {
    expect(m.steps[0].boxes).toEqual(expect.arrayContaining(['kafka', 'read']));
    expect(m.steps[0].code).toEqual(expect.arrayContaining(['app_send', 'app_produce', 'diy_read']));
    expect(m.steps[1].code).toEqual(['diy_state']);
    expect(m.steps[2].code).toEqual(expect.arrayContaining(['diy_rules', 'diy_features', 'diy_train']));
    expect(m.steps[3].code).toEqual(expect.arrayContaining(['diy_sink', 'diy_ready']));
    expect(m.steps[4].code).toEqual(expect.arrayContaining(['app_diy_read', 'app_diy_ready']));
  });

  it('keeps the Kafka topic as the one shared bus, spanning the lane', () => {
    const bus = m.boxes.find((b) => b.id === 'kafka');
    expect(bus?.bus).toBe(true);
    expect(bus && bus.col + bus.span - 1).toBe(m.cols);
  });

  it('the console excerpts stay generic: no Feature Views or scorer text in the generator, stamp and producer', () => {
    for (const id of ['app_generate', 'app_send', 'app_produce']) {
      const snippet = SNIPPETS.find((s) => s.id === id)!;
      expect(snippet.html.replace(/<[^>]+>/g, ''), id).not.toMatch(/Feature Views|scorer/);
    }
  });

  it('uses the deployment names, not the hardcoded ones', () => {
    const text = JSON.stringify(m);
    expect(text).toContain('rtm-fraud-payments-jdoe');
    expect(text).toContain('rtm_diy_x.decisions');
    expect(text).not.toContain('fins-payment-events');
    expect(text).not.toContain('fraudfv');
    expect(text).not.toContain('fraud-scorer-realtime');
  });
});

describe('names from the live config', () => {
  it('reads the topic and the DIY schema from /api/config', () => {
    const c: AppConfig = {
      catalog: 'cat', schema: 'sch', kafka_topic: 'topic-x', mock: true,
      diy: { endpoint: null, database: 'databricks_postgres', schema: 'diy_s', job_id: '1' },
    };
    expect(namesOf(c)).toEqual({ topic: 'topic-x', diySchema: 'diy_s' });
    expect(namesOf(null)).toEqual({ topic: 'the payments topic', diySchema: 'rtm_diy' });
  });

  it('falls back to the default DIY schema when the config has no DIY section', () => {
    const c: AppConfig = { catalog: 'cat', schema: 'sch', kafka_topic: 'topic-x', mock: false, diy: null };
    expect(namesOf(c).diySchema).toBe('rtm_diy');
  });
});
