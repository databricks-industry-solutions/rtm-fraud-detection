// Typed client for the fraud console server API. Every number the UI shows comes from here.

export type Decision = 'APPROVE' | 'STEP_UP' | 'DECLINE';
export type Scenario = 'legit' | 'travel' | 'card_testing' | 'account_takeover' | 'amount_spike';

/** `diy`: DIY-only (FV_ENABLED=false). `diy+fv`: the Feature Views add-on is on too. */
export type Mode = 'diy' | 'diy+fv';

export interface AppConfig {
  catalog: string;
  schema: string;
  scorer_endpoint: string;
  feature_endpoint: string;
  kafka_topic: string;
  online_store: string | null;
  mock: boolean;
  workspace_host?: string;
  files_path?: string;
  mode: Mode;
  fv_enabled: boolean;
  diy: { endpoint: string | null; database: string; schema: string; job_id: string | null };
}

/** One scored payment, as the server keeps it for the map and the feeds. */
export interface Decided {
  txn_id: string;
  customer_id: string;
  amount: number;
  payment_type: string;
  merchant_category: string;
  origin: string;
  dest: string;
  event_time: string;
  at: number;
  scenario: Scenario | null; // null for DIY decisions: the generator's scenario is not in the Kafka payload
  p: number | null;
  decision: Decision | null;
  score_ms: number | null; // Feature Views: scorer round trip. DIY: Spark processing time (processing_latency_ms).
  error?: string;
}

/** One DIY decision (Lakebase `decisions`, read by the app). Same map and feed fields as a Feature Views decision. */
export interface DiyDecision extends Decided {
  scenario: null;
  reasons: string[]; // why it was flagged, most important first
  rule_score: number | null;
  model_version: string | null;
  txn_count_5m: number | null;
  amount_z: number | null;
  is_new_dest: boolean | null;
  visible_ms: number | null; // produce -> visible in Lakebase, on this app's clock (null if produced elsewhere)
  seen_at: number;
}

/** The map, feed and counters over one window (the same shape for Feature Views and DIY). */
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
export interface TrafficState { running: boolean; eps?: number; ends_in_s?: number; warming_up?: boolean; warm_left_s?: number; error?: string | null }

export interface LiveStats {
  payments_60s: number;
  payments_per_s: number;
  produced_60s: number; // payments written to Kafka by the app, last 60 s (both modes)
  produced_per_s: number;
  decisions_120s: { APPROVE: number; STEP_UP: number; DECLINE: number; total: number };
  flagged_60s: number;
  score_errors: number;
  score_error: string | null;
  skipped_ticks: number;
  customers: number;
  customers_error: string | null;
  scorer_p50: number | null; scorer_p95: number | null; scorer_n: number;
  feature_serving_p50: number | null; feature_serving_p95: number | null; feature_serving_n: number;
  produce_p95: number | null;
  freshness_p50: number | null; freshness_p95: number | null; freshness_n: number;
  served_p50: number | null; served_p95: number | null; served_n: number;
  kafka_p50: number | null; kafka_p95: number | null;
  probes_pending: number;
  probes_missing: number;
  poll_error: string | null;
}

export interface LandingProbe { key: string; at: number; kafka_ms: number | null; lakebase_ms: number | null; served_ms: number | null; missing: boolean }
export interface LastRun { started_at: number; ended_at: number; eps: number; stats: LiveStats; fresh_points: { id: string; t: number; v: number }[]; landing?: LandingProbe[] }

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

export interface DiyJobState {
  job_id: string | null;
  phase: PipelinePhase;
  active: boolean | null;
  life_cycle: string | null;
  run_id: number | null;
  error: string | null;
  checked_at: number | null;
}

export interface DiyLive {
  enabled: boolean;
  status: 'off' | 'waiting' | 'ok' | 'error';
  detail: string | null; // e.g. "not there yet": the DIY job has not written decisions
  error: string | null;
  table: string;
  endpoint: string | null;
  last_ok_at: number | null;
  job: DiyJobState | null;
  view: MapView<DiyDecision>;
  stats: DiyStats;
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

export interface ComparePair {
  txn_id: string;
  amount: number;
  origin: string;
  dest: string;
  at: number;
  fv: { p: number | null; decision: Decision | null; score_ms: number | null } | null;
  diy: { p: number | null; decision: Decision | null; latency_ms: number | null; visible_ms: number | null; reasons: string[] } | null;
  agree: boolean | null;
}
export interface CompareView {
  pairs: ComparePair[];
  matched: number;
  compared: number;
  fv_only: number;
  diy_only: number;
  agreement_rate: number | null;
  flag_agreement_rate: number | null;
  latency: {
    diy_visible_p50: number | null; diy_visible_p95: number | null; diy_processing_p95: number | null;
    fv_scorer_p50: number | null; fv_scorer_p95: number | null; fv_served_p95: number | null; fv_freshness_p95: number | null;
  };
  mode: Mode;
}

export interface PowerStatus { paused: boolean; lakebase: string | null; disabled: boolean | null; step: string | null; error: string | null }
export type PipelinePhase = 'checking' | 'off' | 'starting' | 'ready' | 'stopping' | 'unknown';
export interface AutoOff { idle_min: number; turned_off_at: number | null; off_in_s: number | null }
export interface PipelineStatus {
  phase: PipelinePhase;
  pipes: { id: string; label: string; role: 'ingestion' | 'rtm'; state: string; update: string | null }[];
  failed: string[];
  probe_ms: number | null;
  queued: boolean;
  auto_off?: AutoOff | null;
  after_ready?: { due: boolean; running: boolean; at: number | null }; // batch catch-up after Warm up
  error: string | null;
}

export interface Live {
  server_ms: number;
  cursor: number;
  mock: boolean;
  stats: LiveStats;
  traffic: TrafficState;
  mode: Mode;
  // Feature Views window (the map, feed and counters in mode 'diy+fv'); in mode 'diy' the view below is used instead.
  recent: Decided[]; // last few seconds, drawn as arcs
  feed: Decided[]; // newest 40, newest first
  flagged: Decided[]; // STEP_UP + DECLINE in the last 120 s, newest first
  countries_60s: Record<string, { total: number; flagged: number }>;
  top_corridors: Corridor[];
  risk_histogram: { APPROVE: number; STEP_UP: number; DECLINE: number }[]; // 10 bins of fraud_probability, last 60 s
  volume: { t: number; APPROVE: number; STEP_UP: number; DECLINE: number; unscored: number }[]; // per second, last 60 s
  fresh_points: { id: string; t: number; v: number }[];
  landing: LandingProbe[]; // newest timed probe payments, newest first
  last_run: LastRun | null;
  pipelines: PipelineStatus;
  serving: { status: 'WARMING' | 'READY' | 'ERROR'; at: number | null; error: string | null };
  power?: PowerStatus;
  pipeline_times_error: string | null;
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

export const api = {
  config: () => call<AppConfig>('/api/config'),
  traffic: () => call<TrafficState>('/api/traffic'),
  trafficStart: (eps: number, seconds: number) => call<TrafficState>('/api/traffic', { eps, seconds }),
  trafficStop: () => call<TrafficState>('/api/traffic', undefined, 'DELETE'),
  warmUp: () => call<PipelineStatus>('/api/pipelines', {}),
  turnOff: () => call<PipelineStatus>('/api/pipelines', undefined, 'DELETE'),
  activity: () => call<AutoOff | null>('/api/activity', {}),
  autoOff: () => call<AutoOff | null>('/api/auto-off'),
  // A poll that hangs would stop the polling loop, so each one gives up after 5 s and the next one runs.
  live: (cursor = 0) => call<Live>(`/api/live?cursor=${cursor}`, undefined, undefined, 5_000),
  diyCustomer: (customerId: string) => call<CustomerDetail>(`/api/diy/customer?customer_id=${encodeURIComponent(customerId)}`, undefined, undefined, 5_000),
  compare: () => call<CompareView>('/api/compare', undefined, undefined, 5_000),
};

// Errors that only mean the demo is off (paused app, disabled Lakebase compute, online store offline).
export const PAUSED_RE = /paused|unavailable or was deleted|has been disabled/i;

export const isNum = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);
export const ms = (v: number | null | undefined) => (v === null || v === undefined ? '-' : `${Math.round(v)} ms`);
export const money = (v: number) => v.toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: v < 100 ? 2 : 0 });

export const DECISION_STYLE: Record<Decision, { label: string; color: string; bg: string; fg: string }> = {
  APPROVE: { label: 'Approve', color: '#0f9d76', bg: '#e7f6f0', fg: '#0b6b51' },
  STEP_UP: { label: 'Step-up', color: '#d97706', bg: '#fff4e0', fg: '#8a4b00' },
  DECLINE: { label: 'Decline', color: '#ff3621', bg: '#ffe9e5', fg: '#b3200f' },
};
export const SCENARIO_LABEL: Record<Scenario, string> = {
  legit: 'Everyday spend',
  travel: 'Travel spend abroad',
  card_testing: 'Card testing burst',
  account_takeover: 'Account takeover transfer',
  amount_spike: 'Amount spike',
};
export const PAYMENT_LABEL: Record<string, string> = {
  card_present: 'Card present', ecommerce: 'Online card', p2p_transfer: 'P2P transfer', wire: 'Wire', ach: 'ACH',
};
