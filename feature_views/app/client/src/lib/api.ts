// Typed client for the fraud console server API. Every number the UI shows comes from here.

export type Decision = 'APPROVE' | 'STEP_UP' | 'DECLINE';
export type Scenario = 'legit' | 'travel' | 'card_testing' | 'account_takeover' | 'amount_spike';

/** The deployment's names and mode flags, from GET /api/config. */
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
  scenario: Scenario;
  p: number | null;
  decision: Decision | null;
  score_ms: number | null; // scorer round trip
  error?: string;
  features?: Record<string, number>; // flagged payments: the features the scorer saw (Feature Serving, before publish)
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
export interface TrafficState { running: boolean; eps?: number; ends_in_s?: number; warming_up?: boolean; warm_left_s?: number; error?: string | null }

export interface LiveStats {
  payments_60s: number;
  payments_per_s: number;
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

/** The Sawtooth day-partition guard job's last start (server/guard.ts). */
export interface GuardStatus { job_id: number | null; run_id: number | null; started_at: number | null; error: string | null }

/** One serving endpoint as Warm up found it (server/endpointHealth.ts). */
export interface EndpointHeal { name: string; action: 'ok' | 'updating' | 'redeployed' | 'error'; at: number; error?: string }

export interface Live {
  server_ms: number;
  cursor: number;
  mock: boolean;
  stats: LiveStats;
  traffic: TrafficState;
  // The map, feed and counters over the Feature Views window (the scored payments of the last two minutes).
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
  guard?: GuardStatus; // Sawtooth partition guard, started by Warm up
  endpoints?: EndpointHeal[]; // serving endpoints checked (and redeployed if stuck) by Warm up
  pipeline_times_error: string | null;
  sample_customers: string[];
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
export interface TriedPayment {
  txn_id: string; amount: number; payment_type: string; origin: string; dest: string;
  p: number | null; decision: Decision | null; score_ms: number | null; error?: string;
  features: Record<string, number> | null;
}
export interface TryResult { profile: TryProfile; customer_id: string; payments: TriedPayment[]; total_ms: number }

export const api = {
  config: () => call<AppConfig>('/api/config'),
  traffic: () => call<TrafficState>('/api/traffic'),
  trafficStart: (eps: number, seconds: number) => call<TrafficState>('/api/traffic', { eps, seconds }),
  trafficStop: () => call<TrafficState>('/api/traffic', undefined, 'DELETE'),
  warmUp: () => call<PipelineStatus>('/api/pipelines', {}),
  tryPayment: (profile: TryProfile) => call<TryResult>('/api/try', { profile }, undefined, 15_000),
  turnOff: () => call<PipelineStatus>('/api/pipelines', undefined, 'DELETE'),
  activity: () => call<AutoOff | null>('/api/activity', {}),
  autoOff: () => call<AutoOff | null>('/api/auto-off'),
  // A poll that hangs would stop the polling loop, so each one gives up after 5 s and the next one runs.
  live: (cursor = 0) => call<Live>(`/api/live?cursor=${cursor}`, undefined, undefined, 5_000),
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
