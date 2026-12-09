// The How it works model: the boxes, edges and steps the tab draws, with the deployment's own names (topic, online
// store, scorer, catalog and schema) from /api/config. Pure data, so the tests can check it without a DOM.
//
// Layout (HowView.tsx): sources on the left (Kafka, Delta), the Feature Views block in the middle with a streaming row
// (ingestion, Real-Time Mode, Lakebase) above the Lakehouse, destinations on the right (Model Serving, training), and
// the console under them. Each box sits in one area; each edge names the route it is drawn with.
import type { AppConfig } from '@/lib/api';

export interface Names {
  topic: string;
  online: string;
  scorer: string;
  fvSchema: string; // catalog.schema of the Feature Views track
}

/** Where a box is drawn. `stream` is the streaming row inside the Feature Views block, `batch` the row under it. */
export type Area = 'left' | 'stream' | 'batch' | 'right' | 'bottom';

export interface Box {
  id: string;
  area: Area;
  title: string;
  sub: string;
  code: string; // the excerpt a click on the box shows (SPECS id)
  cls?: 'src' | 'dst' | 'wide';
}

/**
 * How an edge is drawn between two boxes:
 * - h: straight across, between two boxes in the same row (dy shifts it, so two edges into one box do not overlap)
 * - up / down: straight up or down at the target's (up) or the source's (down) center, from a wide box or into one
 * - vert: straight up or down between two stacked boxes
 * - gap: down from the source into the gap above the Lakehouse, across, then into the target's left side
 * - side: out of the source's right side, up or down outside the right column, into the target's right side
 * - around: out of the source's left side, along the bottom, up outside the left column, into the target's left side
 */
export type Route = 'h' | 'up' | 'down' | 'vert' | 'gap' | 'side' | 'around';

export interface Edge {
  from: string;
  to: string;
  kind: 'stream' | 'batch'; // red = streaming features, slate = batch features
  route: Route;
  dashed?: boolean;
  both?: boolean; // a request and its response
  dy?: number;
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

export interface HowModel {
  /** The Feature Views block's heading and its two row labels. */
  block: { title: string; sub: string; code: string; stream: string; batch: string };
  boxes: Box[];
  edges: Edge[];
  steps: Step[];
}

export const AREAS: Area[] = ['left', 'stream', 'batch', 'right', 'bottom'];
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

/** The layout and steps of the Feature Views console. */
export function howModel(n: Names): HowModel {
  // Each box says what that part does, not just the asset it creates.
  const boxes: Box[] = [
    { id: 'kafka', area: 'left', cls: 'src', title: 'Kafka', sub: `${n.topic} · every payment, keyed by customer_id`, code: 'app_produce' },
    { id: 'delta', area: 'left', cls: 'src', title: 'Delta tables', sub: 'transactions · fraud_reports · customers', code: 'data_model' },
    { id: 'ingest', area: 'stream', title: 'Stream ingestion', sub: 'Lands every payment in a managed ingestion table: the history for training, Sawtooth baselines and online store backfills', code: 'stream' },
    { id: 'rtm', area: 'stream', title: 'Real-Time Mode', sub: 'Keeps window state in a local RocksDB instance and emits model-ready features as each payment arrives', code: 'streaming_features' },
    { id: 'online', area: 'stream', title: 'Lakebase online store', sub: `${n.online} · batch and streaming features as pre-aggregated partial aggregates, for fast lookups`, code: 'materialize' },
    { id: 'batchfv', area: 'batch', cls: 'wide', title: 'Lakehouse', sub: 'Batch Feature Views compute windowed aggregates over Delta daily · the managed ingestion table holds the streaming history', code: 'batch_features' },
    { id: 'serving', area: 'right', cls: 'dst', title: 'Model Serving', sub: `${n.scorer} · looks up features, runs the Python UDFs and the model, returns a prediction`, code: 'endpoints' },
    { id: 'trainfv', area: 'right', cls: 'dst', title: 'Point-in-time training', sub: 'Batch and streaming features as of each payment\'s event_time', code: 'training_set' },
    { id: 'fvconsole', area: 'bottom', cls: 'dst', title: 'Fraud console', sub: 'Scores each payment, then publishes it · APPROVE · STEP_UP · DECLINE', code: 'app_score' },
  ];
  const edges: Edge[] = [
    { from: 'fvconsole', to: 'serving', kind: 'stream', route: 'side', both: true, label: 'score' },
    { from: 'fvconsole', to: 'kafka', kind: 'stream', route: 'around', label: 'publish' },
    { from: 'kafka', to: 'ingest', kind: 'stream', route: 'h' },
    { from: 'ingest', to: 'rtm', kind: 'stream', route: 'h' },
    { from: 'rtm', to: 'online', kind: 'stream', route: 'h' },
    { from: 'ingest', to: 'batchfv', kind: 'stream', route: 'down', dashed: true, label: 'history' },
    { from: 'delta', to: 'batchfv', kind: 'batch', route: 'h' },
    { from: 'batchfv', to: 'online', kind: 'batch', route: 'up', label: 'materialize' },
    { from: 'online', to: 'serving', kind: 'stream', route: 'h', label: 'lookup' },
    { from: 'batchfv', to: 'trainfv', kind: 'batch', route: 'h', dy: 10, label: 'batch' },
    { from: 'ingest', to: 'trainfv', kind: 'stream', route: 'gap', label: 'streaming history, as of event_time' },
    { from: 'trainfv', to: 'serving', kind: 'batch', route: 'vert', dashed: true, label: 'model' },
  ];
  const steps: Step[] = [
    {
      key: 'fv_score', title: '1 · Publish stream data',
      body: `The console scores each payment on ${n.scorer}, then publishes it to ${n.topic}, keyed by customer_id. Scoring first means the decision uses the customer's features as they stood before this payment.`,
      boxes: ['fvconsole', 'serving', 'kafka'], edges: ['fvconsole>serving', 'fvconsole>kafka'],
      code: ['app_score', 'app_generate', 'app_score_request', 'app_query', 'app_produce'],
    },
    {
      key: 'fv_stream', title: '2 · Process streaming',
      body: `Stream ingestion lands ${n.topic} in a managed ingestion table, the history that training, Sawtooth baselines and online store backfills read. Real-Time Mode keeps each customer's window state (Rolling 5 and 10 minutes, Sawtooth 30 days) in a local RocksDB instance and writes model-ready values to ${n.online}, typically within 100 ms of the payment.`,
      boxes: ['kafka', 'ingest', 'rtm', 'online', 'batchfv'], edges: ['kafka>ingest', 'ingest>rtm', 'rtm>online', 'ingest>batchfv'],
      code: ['streaming_features', 'stream', 'app_freshness'],
    },
    {
      key: 'fv_features', title: '3 · Process batch',
      body: `Batch Feature Views compute 90-day counts and averages, 30-day destinations and 90-day fraud reports from Delta and refresh ${n.online} daily. Lakebase keeps batch and streaming features as pre-aggregated partial aggregates, so a lookup merges a few rows instead of scanning history. Each feature is defined once and used for both training and serving.`,
      boxes: ['delta', 'batchfv', 'online'], edges: ['delta>batchfv', 'batchfv>online'],
      code: ['batch_features', 'materialize', 'data_model'],
    },
    {
      key: 'fv_serve', title: '4 · Inference-time lookup',
      body: `The caller sends only the payment. For each request, Model Serving automatically looks up the customer's batch and streaming features in ${n.online}, runs the last-mile transformations in Python UDFs (amount deviation, cross-border), runs the model and returns fraud_probability with APPROVE, STEP_UP or DECLINE.`,
      boxes: ['online', 'serving', 'fvconsole'], edges: ['online>serving', 'fvconsole>serving'],
      code: ['batch_features', 'streaming_features', 'udf', 'endpoints'],
    },
    {
      key: 'fv_train', title: '5 · Train a model',
      body: 'create_training_set joins every feature as of each payment\'s event_time: batch Feature Views from Delta and streaming Feature Views from the managed ingestion table, so training sees exactly what serving saw at that moment, with no future data. The model is validated on the latest 20% of payments, logged with fe.log_model and served as is.',
      boxes: ['batchfv', 'ingest', 'trainfv', 'serving'], edges: ['batchfv>trainfv', 'ingest>trainfv', 'trainfv>serving'],
      code: ['training_set'],
    },
  ];
  return {
    block: {
      title: 'Feature Views',
      sub: `Define a feature once, use it for training and serving${n.fvSchema ? ` · ${n.fvSchema}` : ''}`,
      code: 'fe.create_feature(...)',
      stream: 'Streaming',
      batch: 'Batch',
    },
    boxes, edges, steps,
  };
}
