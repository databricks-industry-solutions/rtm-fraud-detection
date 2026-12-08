// Typed client for the DIY console server API. Every number the UI shows comes from here.

export type Decision = 'APPROVE' | 'STEP_UP' | 'DECLINE';

export interface AppConfig {
  catalog: string;
  schema: string;
  kafka_topic: string;
  mock: boolean;
  workspace_host?: string;
  files_path?: string;
  diy: { endpoint: string | null; database: string; schema: string; job_id: string | null } | null;
}

/** One DIY decision (Lakebase `decisions`, read by the app): the fields the map, the feed and the tables draw. */
export interface DiyDecision {
  txn_id: string;
  customer_id: string;
  amount: number;
  payment_type: string;
  merchant_category: string;
  origin: string;
  dest: string;
  event_time: string;
  at: number; // ms, decision time (commit time in Lakebase)
  p: number | null;
  decision: Decision | null;
  score_ms: number | null; // Spark's processing time for the payment (processing_latency_ms)
  reasons: string[]; // why it was flagged, most important first
  rule_score: number | null;
  model_version: string | null;
  txn_count_5m: number | null;
  amount_sum_10m: number | null;
  amount_z: number | null;
  is_new_dest: boolean | null;
  visible_ms: number | null; // produce -> visible in Lakebase, on this app's clock (null if produced elsewhere)
  seen_at: number;
}

/** The map, feed and counters over one window. */
export interface MapView<T> {
  recent: T[]; // last few seconds, drawn as arcs
  feed: T[]; // newest 40, newest first
  flagged: T[]; // STEP_UP + DECLINE in the last 120 s, newest first
  countries_60s: Record<string, { total: number; flagged: number }>;
  top_corridors: Corridor[];
  risk_histogram: { APPROVE: number; STEP_UP: number; DECLINE: number }[];
  volume: { t: number; APPROVE: number; STEP_UP: number; DECLINE: number; unscored: number }[];
}

export interface Corridor { origin: string; dest: string; total: number; flagged: number; step_up: number; decline: number; amount: number; rate: number }
export interface TrafficState { running: boolean; eps?: number; ends_in_s?: number; error?: string | null }

/** Counters for the payments this app writes to Kafka. */
export interface LiveStats {
  produced_60s: number; // payments written to Kafka by the app, last 60 s
  produced_per_s: number;
  produce_p95: number | null; // one Kafka send (call -> all in-sync replicas acked)
  skipped_ticks: number;
  customers: number;
  customers_error: string | null;
}

export interface DiyStats {
  decisions_60s: number;
  decisions_120s: { APPROVE: number; STEP_UP: number; DECLINE: number; total: number };
  flagged_60s: number;
  flagged_120s: number;
  latency_p50: number | null; latency_p95: number | null; latency_n: number; // Spark processing time
  visible_p50: number | null; visible_p95: number | null; visible_n: number; // produce -> visible in Lakebase
  matched_60s: number;
  newest_decision_at: number | null;
  read_lag_ms: number | null;
}

export type PipelinePhase = 'checking' | 'off' | 'starting' | 'ready' | 'stopping' | 'unknown';

export interface DiyJobState {
  job_id: string | null;
  phase: PipelinePhase; // starting until the scoring service's heartbeat is newer than the run; ready after
  active: boolean | null;
  life_cycle: string | null;
  run_id: number | null;
  started_at: number | null; // the newest active run's start (epoch ms)
  ready_at: number | null; // the scoring service's heartbeat for that run, epoch ms
  error: string | null;
  checked_at: number | null;
}

/** One payment's stage bars from the job's own timestamps (ms). Null when a stage's endpoint is missing. */
export interface DiyLandingRow { key: string; at: number; kafka_ms: number | null; scoring_ms: number | null; lakebase_ms: number | null; total_ms: number | null }

export interface DiyLanding {
  n: number; // payments in the last 60 s with an event time
  newest: DiyLandingRow | null;
  milestones: {
    in_kafka_p50: number | null; in_kafka_p95: number | null;
    scored_p50: number | null; scored_p95: number | null;
    in_lakebase_p50: number | null; in_lakebase_p95: number | null;
  };
  recent: DiyLandingRow[]; // newest first
}

export interface DiyLive {
  enabled: boolean; // false: DIY_LAKEBASE_ENDPOINT is not set, so the decisions are not read
  status: 'off' | 'waiting' | 'ok' | 'error';
  detail: string | null; // e.g. "not there yet": the DIY job has not written decisions
  error: string | null;
  table: string;
  endpoint: string | null;
  last_ok_at: number | null;
  job: DiyJobState | null;
  view: MapView<DiyDecision>;
  stats: DiyStats;
  landing: DiyLanding;
}

export interface CustomerState {
  customer_id: string;
  txn_count_5m: number | null;
  amount_sum_10m: number | null;
  amount_n: number | null;
  amount_mean: number | null;
  amount_std: number | null;
  last_event_ms: number | null;
  last_decision: Decision | null;
  last_fraud_probability: number | null;
  updated_ts: string | null;
}
export interface CustomerDetail { customer_id: string; status: 'off' | 'waiting' | 'ok' | 'error'; detail: string | null; state: CustomerState | null; recent: DiyDecision[] }

export interface AutoOff { idle_min: number; turned_off_at: number | null; off_in_s: number | null }

/** The DIY job's status (Warm up / Turn off, and the phase the Live stream waits on). */
export interface DiyPipelineStatus {
  phase: PipelinePhase;
  pipes: { id: string; label: string; state: string }[];
  failed: string[];
  error: string | null;
  auto_off: AutoOff | null; // null when auto-off is disabled
}

export interface Live {
  server_ms: number;
  mock: boolean;
  stats: LiveStats;
  traffic: TrafficState;
  pipelines: DiyPipelineStatus;
  sample_customers: string[];
  diy: DiyLive;
}

async function call<T>(path: string, body?: unknown, method?: string, timeoutMs?: number): Promise<T> {
  const res = await fetch(path, {
    method: method ?? (body === undefined ? 'GET' : 'POST'),
    headers: body === undefined ? undefined : { 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: timeoutMs ? AbortSignal.timeout(timeoutMs) : undefined,
  });
  let data: unknown = null;
  try {
    data = await res.json();
  } catch {
    /* non-JSON body */
  }
  if (!res.ok) {
    const msg = (data as { error?: string } | null)?.error ?? `${res.status} ${res.statusText}`;
    throw new Error(msg);
  }
  return data as T;
}

export const TRY_PROFILES = [
  { id: 'everyday', label: 'Everyday purchase', hint: 'card present, home country, typical amount' },
  { id: 'traveler', label: 'Traveler', hint: 'card present abroad, typical amount' },
  { id: 'amount_spike', label: 'Amount spike', hint: 'about 30x the usual online amount' },
  { id: 'account_takeover', label: 'Account takeover', hint: 'large wire to a new high-risk country' },
  { id: 'card_testing', label: 'Card testing', hint: '6 small charges in 2 seconds' },
] as const;
export type TryProfile = (typeof TRY_PROFILES)[number]['id'];
export interface TryResult {
  profile: TryProfile; customer_id: string; total_ms: number;
  payments: { txn_id: string; amount: number; payment_type: string; origin: string; dest: string; decision: DiyDecision | null }[];
}

export const api = {
  config: () => call<AppConfig>('/api/config'),
  traffic: () => call<TrafficState>('/api/traffic'),
  trafficStart: (eps: number, seconds: number) => call<TrafficState>('/api/traffic', { eps, seconds }),
  trafficStop: () => call<TrafficState>('/api/traffic', undefined, 'DELETE'),
  warmUp: () => call<DiyPipelineStatus>('/api/pipelines', {}),
  tryPayment: (profile: TryProfile) => call<TryResult>('/api/try', { profile }, undefined, 25_000),
  turnOff: () => call<DiyPipelineStatus>('/api/pipelines', undefined, 'DELETE'),
  activity: () => call<AutoOff | null>('/api/activity', {}),
  autoOff: () => call<AutoOff | null>('/api/auto-off'),
  // A poll that hangs would stop the polling loop, so each one gives up after 5 s and the next one runs.
  live: () => call<Live>('/api/live', undefined, undefined, 5_000),
  diyCustomer: (customerId: string) => call<CustomerDetail>(`/api/diy/customer?customer_id=${encodeURIComponent(customerId)}`, undefined, undefined, 5_000),
};

export const ms = (v: number | null | undefined) => (v === null || v === undefined ? '-' : `${Math.round(v)} ms`);
export const money = (v: number) => v.toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: v < 100 ? 2 : 0 });

export const DECISION_STYLE: Record<Decision, { label: string; color: string; bg: string; fg: string }> = {
  APPROVE: { label: 'Approve', color: '#0f9d76', bg: '#e7f6f0', fg: '#0b6b51' },
  STEP_UP: { label: 'Step-up', color: '#d97706', bg: '#fff4e0', fg: '#8a4b00' },
  DECLINE: { label: 'Decline', color: '#ff3621', bg: '#ffe9e5', fg: '#b3200f' },
};
export const PAYMENT_LABEL: Record<string, string> = {
  card_present: 'Card present', ecommerce: 'Online card', p2p_transfer: 'P2P transfer', wire: 'Wire', ach: 'ACH',
};
