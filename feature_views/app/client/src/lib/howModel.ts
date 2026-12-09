// The How it works model: the same diagram as the FINS fraud Feature Views accelerator's fraud console (sources left,
// the Feature Store block with the streaming row above the Lakehouse, destinations right, the console's decision
// below), without the FeatureSpec box: Model Serving looks the features up itself. Names (topic, online store, scorer,
// catalog and schema) come from /api/config. Pure data, so the tests can check it without a DOM.
import type { AppConfig } from '@/lib/api';

export interface Names {
  topic: string;
  online: string;
  scorer: string;
  fvSchema: string; // catalog.schema of the Feature Views track
}

export type BoxId = 'stream' | 'lhdata' | 'ingest' | 'rtm' | 'lakebase' | 'lakehouse' | 'scorer' | 'train' | 'app';

export interface BoxDef {
  id: BoxId;
  s: number[]; // 1-based steps that light the box
  b: string;
  span: string;
  cls?: 'src' | 'dst' | 'wide';
}

export interface EdgeDef {
  f: BoxId;
  t: BoxId;
  steps: number[]; // 1-based steps that draw the edge
  kind: 'stream' | 'batch'; // red = streaming features, dark = batch features
  route?: 'up' | 'elbow' | 'side' | 'around';
  label?: string;
  both?: boolean;
  dashed?: boolean;
}

export interface Step {
  t: string;
  b: string;
  code: string[]; // excerpts offered as tabs, in order (SPECS ids)
}

export interface HowModel {
  steps: Step[];
  left: BoxDef[];
  fsRow: BoxDef[];
  lakehouse: BoxDef;
  right: BoxDef[];
  bottom: BoxDef[];
  boxCode: Record<BoxId, string>; // clicking a box shows the code that builds it
  edges: EdgeDef[];
}

/** The deployment's names, with placeholders while the config is still loading. */
export function namesOf(c: AppConfig | null): Names {
  return {
    topic: c?.kafka_topic ?? 'the payments topic',
    online: c?.online_store ?? 'the online store',
    scorer: c?.scorer_endpoint ?? 'the scorer endpoint',
    fvSchema: c ? `${c.catalog}.${c.schema}` : '',
  };
}

export function howModel(n: Names): HowModel {
  const steps: Step[] = [
    {
      t: '1 · Publish stream data',
      b: `The console scores each payment on ${n.scorer}, then publishes it to the Kafka topic ${n.topic}, keyed by customer_id. Scoring first means the decision uses the customer's features as they stood before this payment.`,
      code: ['app_score', 'app_generate', 'app_produce', 'app_score_request', 'app_query'],
    },
    {
      t: '2 · Process streaming',
      b: `Stream ingestion registers ${n.topic} as payment_events_stream and lands every payment in a managed ingestion table, the history that training, Sawtooth baselines and online store backfills read. Real-Time Mode keeps each customer's window state (Rolling 5 and 10 minutes, Sawtooth 30 days) in a local RocksDB instance and writes model-ready values straight to ${n.online}.`,
      code: ['streaming_features', 'stream', 'app_freshness'],
    },
    {
      t: '3 · Process batch',
      b: `Batch Feature Views read the Delta transactions and fraud_reports tables with sliding windows: payment count and average amount over 90 days, distinct destination countries over 30 days, and confirmed fraud reports over 90 days. Each is one Feature View definition that training and serving share, materialized to ${n.online}, which keeps batch and streaming features as pre-aggregated partial aggregates for fast lookups.`,
      code: ['batch_features', 'materialize', 'data_model'],
    },
    {
      t: '4 · Inference-time lookup',
      b: `The caller sends only the payment. Model Serving (${n.scorer}) automatically looks up the customer's batch and streaming features in ${n.online}, runs the last-mile transformations in Python UDFs (amount_deviation, has_amount_history, is_cross_border), runs the model and returns fraud_probability with APPROVE, STEP_UP or DECLINE.`,
      code: ['batch_features', 'streaming_features', 'udf', 'endpoints'],
    },
    {
      t: '5 · Train a model',
      b: 'create_training_set joins every batch and streaming feature as of each payment\'s event_time, point in time, so training sees exactly what serving saw and never the future. The model is validated on the latest payments, logged with fe.log_model and pinned pip_requirements, and served as is.',
      code: ['training_set'],
    },
  ];
  return {
    steps,
    left: [
      { id: 'stream', s: [1, 2], b: 'Kafka', span: `${n.topic} · key customer_id`, cls: 'src' },
      { id: 'lhdata', s: [3], b: 'Delta tables', span: 'transactions · fraud_reports · customers', cls: 'src' },
    ],
    fsRow: [
      { id: 'ingest', s: [2], b: 'Stream ingestion', span: 'payment_events_stream' },
      { id: 'rtm', s: [2], b: 'Real-Time Mode', span: 'Rolling 5m / 10m · Sawtooth 30d' },
      // While the config is loading (or in mock mode, with no Lakebase endpoint) there is no store name to show.
      { id: 'lakebase', s: [2, 3, 4], b: 'Lakebase', span: n.online.startsWith('the ') ? 'online store' : `online store ${n.online}` },
    ],
    lakehouse: {
      id: 'lakehouse',
      s: [2, 3, 5],
      b: 'Lakehouse',
      span: 'Batch Feature Views on Delta · payment history and backfills · point-in-time training sets',
      cls: 'wide',
    },
    right: [
      { id: 'scorer', s: [1, 4], b: 'Route-optimized scorer', span: `${n.scorer} · Model Serving`, cls: 'dst' },
      { id: 'train', s: [5], b: 'Training', span: 'point in time · batch + streaming · Unity Catalog model', cls: 'dst' },
    ],
    bottom: [
      { id: 'app', s: [1, 4], b: 'Fraud console decision', span: 'APPROVE · STEP_UP · DECLINE', cls: 'dst' },
    ],
    boxCode: {
      stream: 'app_produce', lhdata: 'data_model', ingest: 'stream', rtm: 'streaming_features', lakebase: 'materialize',
      lakehouse: 'batch_features', scorer: 'endpoints', train: 'training_set', app: 'app_score',
    },
    edges: [
      { f: 'app', t: 'stream', steps: [1], kind: 'stream', route: 'around', label: 'publish' },
      { f: 'lhdata', t: 'lakehouse', steps: [3], kind: 'batch' },
      { f: 'lakehouse', t: 'lakebase', steps: [3], kind: 'batch', route: 'up' },
      { f: 'stream', t: 'ingest', steps: [2], kind: 'stream' },
      { f: 'ingest', t: 'rtm', steps: [2], kind: 'stream' },
      { f: 'rtm', t: 'lakebase', steps: [2], kind: 'stream' },
      { f: 'stream', t: 'lakehouse', steps: [2], kind: 'stream', route: 'elbow', dashed: true },
      { f: 'lakehouse', t: 'train', steps: [5], kind: 'batch', label: 'create_training_set', both: true },
      { f: 'lakebase', t: 'scorer', steps: [4], kind: 'stream' },
      { f: 'scorer', t: 'app', steps: [1, 4], kind: 'stream', route: 'side', both: true },
    ],
  };
}
