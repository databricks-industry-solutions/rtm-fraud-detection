// The How it works model: the boxes, edges and steps the tab draws, with the deployment's own names (topic, online
// store, scorer, catalog and schema) from /api/config. Pure data, so the tests can check it without a DOM.
//
// Two lanes: the online path (serverless: streaming features, online store, Model Serving) and the offline path
// (batch Feature Views and point-in-time training), with the Kafka topic as the bus between the console and the stream. Rows are grid rows (six
// columns); each box sits at (row, col) and may span columns.
import type { AppConfig } from '@/lib/api';

export type Track = 'shared' | 'fv' | 'offline';

export interface Names {
  topic: string;
  online: string;
  scorer: string;
  fvSchema: string; // catalog.schema of the Feature Views add-on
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
  bus?: boolean; // the Kafka topic: a full-width bar that the lanes hang from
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
    online: c?.online_store ?? 'the online store',
    scorer: c?.scorer_endpoint ?? 'the scorer endpoint',
    fvSchema: c ? `${c.catalog}.${c.schema}` : '',
  };
}

const COLS = 6;

// ── boxes ───────────────────────────────────────────────────────────────────

const kafkaBus = (n: Names, row: number, span: number): Box => ({
  id: 'kafka', track: 'shared', row, col: 1, span, bus: true,
  title: `Kafka topic ${n.topic}`,
  sub: 'Every payment, keyed by customer_id',
  code: 'app_produce',
});

/** The online path: ingest the stream, compute streaming features, serve them, score. */
function onlineBoxes(n: Names, row: number): Box[] {
  return [
    { id: 'ingest', track: 'fv', row, col: 1, span: 1, title: 'Stream ingestion', sub: 'Lands the topic in a managed table: history for training and backfills', code: 'stream' },
    { id: 'rtm', track: 'fv', row, col: 2, span: 1, title: 'Real-Time Mode pipelines', sub: 'Keep per-customer window state and update features as payments arrive', code: 'streaming_features' },
    { id: 'online', track: 'fv', row, col: 3, span: 1, title: 'Lakebase online store', sub: `${n.online} · batch and streaming features, keyed by customer_id`, code: 'materialize' },
    { id: 'serving', track: 'fv', row, col: 4, span: 2, title: 'Model Serving', sub: `${n.scorer} · looks up features, runs the Python UDFs and the model, returns a decision`, code: 'endpoints' },
  ];
}

/** The console on the online path: it scores each payment, then publishes it to Kafka. */
const consoleBox = (row: number): Box => ({ id: 'fvconsole', track: 'fv', row, col: 6, span: 1, title: 'Fraud console', sub: 'Scores each payment, then publishes it', code: 'app_score' });

/** The offline path: batch features on Delta, and point-in-time training on batch and streaming history. */
function offlineBoxes(row: number): Box[] {
  return [
    { id: 'delta', track: 'fv', row, col: 2, span: 1, title: 'Delta tables', sub: 'transactions · fraud_reports · customers', code: 'data_model' },
    { id: 'batchfv', track: 'fv', row, col: 3, span: 1, title: 'Batch Feature Views', sub: 'Windowed aggregates over Delta, refreshed daily', code: 'batch_features' },
    { id: 'trainfv', track: 'fv', row, col: 5, span: 1, title: 'Point-in-time training', sub: 'Every feature as of each payment, batch and streaming', code: 'training_set' },
  ];
}

// ── steps ───────────────────────────────────────────────────────────────────

function fvModel(n: Names): HowModel {
  // rows: 0 Kafka, 1 online path, 2 offline path
  const boxes = [
    kafkaBus(n, 0, COLS - 1), // stops short of the last column, so the console's publish line comes up beside it
    ...onlineBoxes(n, 1),
    consoleBox(1),
    ...offlineBoxes(2),
  ];
  const edges: Edge[] = [
    { from: 'fvconsole', to: 'serving', kind: 'stream' },
    { from: 'fvconsole', to: 'kafka', kind: 'stream' },
    { from: 'kafka', to: 'ingest', kind: 'stream' },
    { from: 'ingest', to: 'rtm', kind: 'stream' },
    { from: 'rtm', to: 'online', kind: 'stream' },
    { from: 'online', to: 'serving', kind: 'stream' },
    { from: 'delta', to: 'batchfv', kind: 'batch' },
    { from: 'batchfv', to: 'online', kind: 'batch', label: 'materialize' },
    { from: 'batchfv', to: 'trainfv', kind: 'batch' },
    { from: 'ingest', to: 'trainfv', kind: 'batch', label: 'stream history' },
    { from: 'trainfv', to: 'serving', kind: 'batch', dashed: true, label: 'model' },
  ];
  const steps: Step[] = [
    {
      key: 'fv_score', title: '1 · Score & publish payment',
      body: `The console scores each payment on ${n.scorer} before it publishes it to ${n.topic}, so the decision uses the customer's features as they stood before this payment.`,
      boxes: ['fvconsole', 'serving', 'kafka'], edges: ['fvconsole>serving', 'fvconsole>kafka'],
      code: ['app_score', 'app_generate', 'app_score_request', 'app_query', 'app_produce'],
    },
    {
      key: 'fv_stream', title: '2 · Process streaming features',
      body: `Stream ingestion lands ${n.topic} in a managed table. Real-Time Mode pipelines keep each customer's window state (Rolling 5 and 10 minutes, Sawtooth 30 days) and upsert the new feature values to ${n.online}, typically within 100 ms of the payment.`,
      boxes: ['kafka', 'ingest', 'rtm', 'online'], edges: ['kafka>ingest', 'ingest>rtm', 'rtm>online'],
      code: ['streaming_features', 'stream', 'app_freshness'],
    },
    {
      key: 'fv_features', title: '3 · Process batch features',
      body: `Batch Feature Views compute 90-day counts and averages, 30-day destinations and 90-day fraud reports from Delta, and refresh ${n.online} daily. Each feature is defined once and used for both training and serving.`,
      boxes: ['delta', 'batchfv', 'online'], edges: ['delta>batchfv', 'batchfv>online'],
      code: ['batch_features', 'materialize', 'data_model'],
    },
    {
      key: 'fv_serve', title: '4 · Inference-time lookup',
      body: `For each request, Model Serving looks up the customer's batch and streaming features in ${n.online}, runs the Python UDFs (amount deviation, cross-border), runs the model and returns fraud_probability with APPROVE, STEP_UP or DECLINE. The caller sends only the payment.`,
      boxes: ['online', 'serving'], edges: ['online>serving'],
      code: ['endpoints', 'udf', 'batch_features', 'streaming_features'],
    },
    {
      key: 'fv_train', title: '5 · Train a model',
      body: 'create_training_set joins every feature, batch and streaming, as of each payment\'s event_time, so training sees exactly what serving saw. The model is validated on the latest 20% of payments, logged with fe.log_model and served as is.',
      boxes: ['delta', 'batchfv', 'ingest', 'trainfv', 'serving'], edges: ['batchfv>trainfv', 'ingest>trainfv', 'trainfv>serving'],
      code: ['training_set'],
    },
  ];
  return {
    cols: COLS, rows: 3,
    lanes: [
      { row: 1, label: `Online path · serverless · ${n.fvSchema}` },
      { row: 2, label: 'Offline path · batch features and training' },
    ],
    boxes, edges, steps,
  };
}

/** The layout and steps of the Feature Views console. */
export function howModel(n: Names): HowModel {
  return fvModel(n);
}
