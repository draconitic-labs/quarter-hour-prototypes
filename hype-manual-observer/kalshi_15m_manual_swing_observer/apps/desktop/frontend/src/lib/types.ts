export type Direction = 'rising' | 'falling' | 'rotational' | 'indeterminate';
export type AdvisoryAction =
  | 'yes_leg_forming'
  | 'yes_entry_favorable'
  | 'ride_yes'
  | 'take_yes_profit'
  | 'prepare_flip_to_no'
  | 'no_leg_forming'
  | 'no_entry_favorable'
  | 'ride_no'
  | 'take_no_profit'
  | 'prepare_flip_to_yes'
  | 'reversal_developing'
  | 'hold_current_thesis'
  | 'source_recovery'
  | 'insufficient_evidence';

export interface MarketSummary {
  ticker: string;
  series_ticker: string;
  title: string;
  close_time: string;
  asset: string;
  status: string;
}

export interface ScaleContribution {
  name: string;
  horizon_ms: number;
  direction: Direction;
  leg_state: string;
  continuation: number;
  exhaustion: number;
  turn_up: number;
  turn_down: number;
  source_quality: number;
}

export interface SourceHealth {
  source_id: { 0: string } | string;
  state: string;
  event_age_ms?: number;
  backlog_age_ms?: number;
  detail?: string;
  transport?: string;
  time_basis?: string;
}

export interface Point {
  time: number;
  value: number;
}

export interface WindowInterpretation {
  bias: Direction;
  now_value?: number | string | null;
  target?: number | string | null;
  delta?: number | string | null;
  time_remaining_ms: number;
  accumulated_path_points: number;
  settlement_sensitivity?: number | string | null;
  source_provenance: string;
  final_minute_available: boolean;
  final_minute_count?: number | null;
}

export interface MicroThesisView {
  id: string;
  side?: 'yes' | 'no' | null;
  state: string;
  started_monotonic_ns: number;
  last_changed_monotonic_ns: number;
  entry_region_low?: number | string | null;
  entry_region_high?: number | string | null;
  current_yes_buy?: number | string | null;
  current_yes_sell?: number | string | null;
  current_no_buy?: number | string | null;
  current_no_sell?: number | string | null;
  expected_move_cents?: number | string | null;
  expected_move_available: boolean;
  reason: string;
  invalidation_reasons: string[];
  exit_evidence: string[];
  completion_time_ns?: number | null;
  result: string;
  attribution: string;
}

export interface CallMarker {
  time_unix: number;
  label: string;
  kind: string;
}

export interface RecordingItem {
  filename: string;
  ticker?: string;
  started_at?: string;
  duration_ms?: number;
  schema_version?: number;
  complete: boolean;
  event_count: number;
}

export interface SessionReadiness {
  ready: boolean;
  identity_ok: boolean;
  book_ok: boolean;
  essential_stream_ok: boolean;
  between_windows: boolean;
  label: string;
}

export interface ObserverView {
  generation: number;
  ticker: string;
  title: string;
  asset: string;
  closeTime: string;
  timeRemainingMs: number;
  action: AdvisoryAction;
  actionLabel: string;
  favorableSide?: 'yes' | 'no';
  legState: string;
  broadBias: Direction;
  strength: number;
  urgency: number;
  signalAgeMs: number;
  reasons: string[];
  sourceQuality: number;
  officialBenchmark?: number | null;
  publicReplica?: number | null;
  instantaneous?: number | null;
  priceSource: string;
  openingReference?: number | null;
  projectedClosing?: number | null;
  requiredMean?: number | null;
  finalCount?: number | null;
  yesBuy?: number | null;
  yesSell?: number | null;
  noBuy?: number | null;
  noSell?: number | null;
  evaluationQuantity: number;
  thesisState: string;
  thesisId: string;
  thesis?: MicroThesisView;
  window?: WindowInterpretation;
  readiness?: SessionReadiness;
  completedTheses: MicroThesisView[];
  callMarkers: CallMarker[];
  rulesPrimary?: string;
  benchmarkId?: string;
  scales: ScaleContribution[];
  health: SourceHealth[];
  benchmarkPath: Point[];
  replicaPath: Point[];
  yesPath: Point[];
  noPath: Point[];
  nativePath: Point[];
  yesCue: string;
  noCue: string;
  yesCueLabel: string;
  noCueLabel: string;
  windowOpenUnix?: number;
  windowCloseUnix?: number;
}
