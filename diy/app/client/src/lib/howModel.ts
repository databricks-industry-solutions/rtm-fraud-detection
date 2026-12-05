// The How it works model: which boxes, edges and steps the tab draws, with the deployment's own names (topic, DIY
// schema) from /api/config. Pure data, so the tests can check it without a DOM.
//
// One layout: the DIY track (a Spark Real-Time Mode job on classic compute, in-stream) and its offline training row.
// Rows are grid rows (six columns); each box sits at (row, col) and may span columns.
import type { AppConfig } from '@/lib/api';

export type Track = 'shared' | 'diy' | 'offline';

export interface Names {
  topic: string;
  diySchema: string;
}

export interface Box {
  id: string;
  track: Track;
  row: number;
  col: number;
  span: number;
  title: string;
  sub: string;
  code: string; // the excerpt a click on the box shows (SPECS id)
  bus?: boolean; // the Kafka topic: a full-width bar that the lane hangs from
}

export interface Edge {
  from: string;
  to: string;
  kind: 'stream' | 'batch'; // red = streaming path, slate = offline or batch
  dashed?: boolean;
  label?: string;
}

export interface Step {
  key: string;
  title: string;
  body: string;
  boxes: string[]; // lit up in this step
  edges: string[]; // `${from}>${to}`, drawn in this step
  code: string[]; // excerpts offered as tabs, in order
}

export interface Lane {
  row: number;
  label: string;
}

export interface HowModel {
  cols: number;
  rows: number;
  lanes: Lane[];
  boxes: Box[];
  edges: Edge[];
  steps: Step[];
}

export const edgeKey = (e: Pick<Edge, 'from' | 'to'>) => `${e.from}>${e.to}`;

/** The deployment's names, with placeholders while the config is still loading. */
export function namesOf(c: AppConfig | null): Names {
  return {
    topic: c?.kafka_topic ?? 'the payments topic',
    diySchema: c?.diy?.schema ?? 'rtm_diy',
  };
}

const COLS = 6;

// ── boxes ───────────────────────────────────────────────────────────────────

const kafkaBus = (n: Names, row: number): Box => ({
  id: 'kafka', track: 'shared', row, col: 1, span: COLS, bus: true,
  title: `Kafka topic ${n.topic}`,
  sub: 'The payment generator in the console produces every payment here, keyed by customer_id',
  code: 'app_produce',
});

/** The DIY lane: one row, six boxes, left to right. */
function diyLane(n: Names, row: number): Box[] {
  return [
    { id: 'read', track: 'diy', row, col: 1, span: 1, title: 'Read payments', sub: 'read_payments() · UC Kafka connection · drops marker events', code: 'diy_read' },
    { id: 'state', track: 'diy', row, col: 2, span: 1, title: 'Customer state', sub: 'transformWithState · velocity, amount profile, destinations seen', code: 'diy_state' },
    { id: 'score', track: 'diy', row, col: 3, span: 1, title: 'Rules + model', sub: 'rule_points and the @champion model in a Python UDF · APPROVE, STEP_UP or DECLINE', code: 'diy_rules' },
    { id: 'sink', track: 'diy', row, col: 4, span: 1, title: 'Managed Lakebase sink', sub: 'writeStream postgresql · upsertkey · merge strategy', code: 'diy_sink' },
    { id: 'decisions', track: 'diy', row, col: 5, span: 1, title: `Lakebase ${n.diySchema}.decisions`, sub: 'commit_ts stamped by Lakebase; customer_state beside it', code: 'diy_sink' },
    { id: 'console', track: 'diy', row, col: 6, span: 1, title: 'Fraud console', sub: 'map, feed and reasons from Lakebase · DIY readiness', code: 'app_diy_read' },
  ];
}

/** The DIY offline row: training from payment history, with the same features as the stream. */
function diyOffline(row: number): Box[] {
  return [
    { id: 'history', track: 'offline', row, col: 1, span: 1, title: 'payment_history', sub: 'Delta · labeled payments with the same fields', code: 'diy_train' },
    { id: 'replica', track: 'offline', row, col: 2, span: 1, title: 'Batch replica of state', sub: 'the stream features, rebuilt from history', code: 'diy_state' },
    { id: 'train', track: 'offline', row, col: 3, span: 1, title: 'Train + thresholds', sub: 'the training notebook · HistGradientBoosting · @champion in Unity Catalog', code: 'diy_train' },
  ];
}

// ── steps ───────────────────────────────────────────────────────────────────

export function howModel(n: Names): HowModel {
  // rows: 0 Kafka, 1 DIY lane, 2 offline training
  const boxes = [kafkaBus(n, 0), ...diyLane(n, 1), ...diyOffline(2)];
  const edges: Edge[] = [
    { from: 'kafka', to: 'read', kind: 'stream' },
    { from: 'read', to: 'state', kind: 'stream' },
    { from: 'state', to: 'score', kind: 'stream' },
    { from: 'score', to: 'sink', kind: 'stream' },
    { from: 'sink', to: 'decisions', kind: 'stream' },
    { from: 'decisions', to: 'console', kind: 'stream', label: 'poll' },
    { from: 'history', to: 'replica', kind: 'batch' },
    { from: 'replica', to: 'train', kind: 'batch' },
    { from: 'train', to: 'score', kind: 'batch', dashed: true, label: 'model' },
  ];
  const steps: Step[] = [
    {
      key: 'kafka', title: '1 · Payments reach Kafka',
      body: `The console's payment generator stamps each payment's event_time as it is sent, and writes it to ${n.topic}, keyed by customer_id. The DIY job reads that topic in-stream: read_payments() connects through the Unity Catalog Kafka connection and its service credential, and drops marker records.`,
      boxes: ['kafka', 'read'], edges: ['kafka>read'], code: ['app_generate', 'app_send', 'app_produce', 'diy_read'],
    },
    {
      key: 'diy_state', title: '2 · Per-customer state',
      body: 'transformWithState keeps each customer\'s state. Recent payments (10-minute TTL) give the 5-minute count and the 10-minute sum. A running mean and variance of the amount (Welford, 30-day TTL) give the amount deviation. Destinations seen (90-day TTL) show a first payment to a new country. Features are read before the payment is folded into state, so a payment never counts itself.',
      boxes: ['read', 'state'], edges: ['read>state'], code: ['diy_state'],
    },
    {
      key: 'diy_score', title: '3 · Rules and model decide',
      body: 'rule_points gives an explainable score and its reasons: velocity, amount, first payment to a new destination, high-risk country. The @champion model uses model_features, the same function as training, so the vector is built one way. The training notebook chose the STEP_UP and DECLINE thresholds on dollar loss, offline, from payment_history. Each payment gets APPROVE, STEP_UP or DECLINE with its reasons.',
      boxes: ['state', 'score', 'history', 'replica', 'train'], edges: ['state>score', 'history>replica', 'replica>train', 'train>score'],
      code: ['diy_rules', 'diy_features', 'diy_train'],
    },
    {
      key: 'diy_sink', title: '4 · The decision lands in Lakebase',
      body: `A managed Lakebase sink upserts each decision by txn_id into ${n.diySchema}.decisions, and each customer's state by customer_id into ${n.diySchema}.customer_state with a merge strategy, so a late event never overwrites newer state. Lakebase stamps commit_ts. The service writes a ready heartbeat once both queries are live.`,
      boxes: ['score', 'sink', 'decisions'], edges: ['score>sink', 'sink>decisions'], code: ['diy_sink', 'diy_ready'],
    },
    {
      key: 'diy_console', title: '5 · The console reads it back',
      body: 'The console polls Lakebase for decisions after its cursor and keeps a two-minute window for the map, the feed and the counters. It times each payment from its own event_time to the Lakebase commit. The DIY phase (starting, ready, off) comes from the job run and that heartbeat, so traffic is not started before the service is consuming.',
      boxes: ['decisions', 'console'], edges: ['decisions>console'], code: ['app_diy_read', 'app_diy_ready'],
    },
  ];
  return {
    cols: COLS, rows: 3,
    lanes: [
      { row: 1, label: 'DIY track · Spark Real-Time Mode on classic compute · in-stream' },
      { row: 2, label: 'Offline · the training notebook trains the model from payment history' },
    ],
    boxes, edges, steps,
  };
}
