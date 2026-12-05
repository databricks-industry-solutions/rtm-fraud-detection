// The How it works model: the boxes, edges and steps the tab draws, with the deployment's own names (topic, online
// store, scorer, catalog and schema) from /api/config. Pure data, so the tests can check it without a DOM.
//
// Two lanes: the Feature Views track (serverless, streaming and serving) and the offline lane (batch Feature Views and
// out-of-time training), with the Kafka topic as the bus between the console and the stream. Rows are grid rows (six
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
  sub: 'The payment generator in the console produces every payment here, keyed by customer_id',
  code: 'app_produce',
});

/** The Feature Views lane's five boxes: stream ingestion to the online store, then the FeatureSpec and the scorer. */
function fvStreamBoxes(n: Names, row: number): Box[] {
  return [
    { id: 'ingest', track: 'fv', row, col: 1, span: 1, title: 'Stream ingestion', sub: `payment_events_stream · from ${n.topic}`, code: 'stream' },
    { id: 'rtm', track: 'fv', row, col: 2, span: 1, title: 'Real-Time Mode features', sub: 'Rolling 5m and 10m · Sawtooth 30d', code: 'streaming_features' },
    { id: 'online', track: 'fv', row, col: 3, span: 1, title: 'Lakebase online store', sub: n.online, code: 'materialize' },
    { id: 'spec', track: 'fv', row, col: 4, span: 1, title: 'FeatureSpec + CustomUDF', sub: 'batch and streaming features · amount_deviation on demand', code: 'feature_spec' },
    { id: 'scorer', track: 'fv', row, col: 5, span: 1, title: 'Route-optimized scorer', sub: `${n.scorer} · called before each produce`, code: 'endpoints' },
  ];
}

/** The console on the Feature Views lane: it scores each payment, then produces it to Kafka. */
const consoleBox = (row: number): Box => ({ id: 'fvconsole', track: 'fv', row, col: 6, span: 1, title: 'Fraud console', sub: 'generates payments · scores each before it is produced', code: 'app_score' });

/** The Feature Views offline row: batch features on Delta, and the out-of-time training set. */
function fvOffline(row: number): Box[] {
  return [
    { id: 'delta', track: 'fv', row, col: 2, span: 1, title: 'Delta tables', sub: 'transactions · fraud_reports · customers', code: 'data_model' },
    { id: 'batchfv', track: 'fv', row, col: 3, span: 1, title: 'Batch Feature Views', sub: 'Feature(...) on Delta, shared by training and serving', code: 'batch_features' },
    { id: 'trainfv', track: 'fv', row, col: 5, span: 1, title: 'Out-of-time training', sub: 'create_training_set · fe.log_model · UC model', code: 'training_set' },
  ];
}

// ── steps ───────────────────────────────────────────────────────────────────

function fvModel(n: Names): HowModel {
  // rows: 0 Kafka, 1 Feature Views lane, 2 Feature Views offline
  const boxes = [
    kafkaBus(n, 0, COLS - 1), // stops short of the last column, so the console's produce line comes up beside it
    ...fvStreamBoxes(n, 1),
    consoleBox(1),
    ...fvOffline(2),
  ];
  const edges: Edge[] = [
    { from: 'fvconsole', to: 'scorer', kind: 'stream' },
    { from: 'fvconsole', to: 'kafka', kind: 'stream' },
    { from: 'kafka', to: 'ingest', kind: 'stream' },
    { from: 'ingest', to: 'rtm', kind: 'stream' },
    { from: 'rtm', to: 'online', kind: 'stream' },
    { from: 'online', to: 'spec', kind: 'stream' },
    { from: 'spec', to: 'scorer', kind: 'stream' },
    { from: 'delta', to: 'batchfv', kind: 'batch' },
    { from: 'batchfv', to: 'online', kind: 'batch', label: 'materialize' },
    { from: 'batchfv', to: 'trainfv', kind: 'batch' },
    { from: 'trainfv', to: 'scorer', kind: 'batch', dashed: true, label: 'model' },
  ];
  const steps: Step[] = [
    {
      key: 'fv_score', title: '1 · Score, then produce',
      body: `The console's payment generator sends only customer_id, amount, payment type, origin and destination to the route-optimized scorer ${n.scorer}. The scorer reads the customer's features as they stood before this payment, and the console then writes the payment to ${n.topic}, keyed by customer_id.`,
      boxes: ['fvconsole', 'scorer', 'kafka'], edges: ['fvconsole>scorer', 'fvconsole>kafka'],
      code: ['app_generate', 'app_score', 'app_score_request', 'app_query', 'app_produce'],
    },
    {
      key: 'fv_stream', title: '2 · Real-Time Mode features',
      body: `payment_events_stream reads ${n.topic}. Real-Time Mode Feature Views keep Rolling 5- and 10-minute windows and Sawtooth 30-day statistics for each customer, and write them to the Lakebase online store ${n.online}. The next payment from that customer is scored on features that already include this one. The console times each probe payment from its event_time to that commit.`,
      boxes: ['kafka', 'ingest', 'rtm', 'online'], edges: ['kafka>ingest', 'ingest>rtm', 'rtm>online'],
      code: ['stream', 'streaming_features', 'app_freshness'],
    },
    {
      key: 'fv_features', title: '3 · Batch features and the online store',
      body: `Batch Feature Views read Delta with sliding windows (90-day count and average, 30-day destinations, 90-day fraud reports) and materialize to the same online store ${n.online}. Each Feature(...) is defined once, and training and serving read it.`,
      boxes: ['delta', 'batchfv', 'online'], edges: ['delta>batchfv', 'batchfv>online'],
      code: ['data_model', 'batch_features', 'materialize'],
    },
    {
      key: 'fv_serve', title: '4 · FeatureSpec and the scorer',
      body: `The FeatureSpec reads each customer's batch and streaming features from the online store by customer_id, and the CustomUDF computes amount_deviation on demand. The route-optimized scorer ${n.scorer} runs the model on that vector and returns fraud_probability with APPROVE, STEP_UP or DECLINE.`,
      boxes: ['online', 'spec', 'scorer'], edges: ['online>spec', 'spec>scorer'],
      code: ['feature_spec', 'udf', 'endpoints'],
    },
    {
      key: 'fv_train', title: '5 · Out-of-time training',
      body: 'create_training_set joins every feature as of each payment\'s event_time, so the model is trained out of time. fe.log_model registers it in Unity Catalog, and the scorer endpoint serves that registered model.',
      boxes: ['delta', 'batchfv', 'trainfv', 'scorer'], edges: ['batchfv>trainfv', 'trainfv>scorer'],
      code: ['training_set'],
    },
  ];
  return {
    cols: COLS, rows: 3,
    lanes: [
      { row: 1, label: `Feature Views track · serverless · ${n.fvSchema}` },
      { row: 2, label: 'Offline · batch Feature Views and out-of-time training' },
    ],
    boxes, edges, steps,
  };
}

/** The layout and steps of the Feature Views console. */
export function howModel(n: Names): HowModel {
  return fvModel(n);
}
