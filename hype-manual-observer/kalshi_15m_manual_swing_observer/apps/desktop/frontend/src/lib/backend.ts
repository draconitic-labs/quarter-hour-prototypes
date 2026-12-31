import { mockView, markets as mockMarkets } from './mock';
import type {
  MarketSummary,
  MicroThesisView,
  ObserverView,
  Point,
  RecordingItem,
  WindowInterpretation,
} from './types';

// The desktop window's bridge (wisp-webview). Rust pushes events into the page as DOM events.
const isNative = () => typeof window !== 'undefined' && 'wisp' in window;
const invoke = <T = unknown>(command: string, args?: Record<string, unknown>): Promise<T> =>
  (window as any).wisp.invoke(command, args);
async function listen<T>(event: string, handler: (e: { payload: T }) => void): Promise<() => void> {
  const listener = (e: Event) => handler({ payload: (e as CustomEvent<T>).detail });
  window.addEventListener(event, listener);
  return () => window.removeEventListener(event, listener);
}
const API =
  typeof window !== 'undefined' && (window.location.port === '17420' || window.location.port === '')
    ? ''
    : 'http://127.0.0.1:17420';

let useLocal = false;
let sessionToken = '';

async function localOk(): Promise<boolean> {
  if (isNative()) return false;
  try {
    const response = await fetch(`${API}/api/snapshot`, { cache: 'no-store' });
    return response.ok;
  } catch {
    return false;
  }
}

async function ensureSession() {
  if (sessionToken || isNative()) return;
  try {
    const result = await fetch(`${API}/api/session`).then((r) => r.json());
    sessionToken = result.token ?? '';
  } catch {
    sessionToken = '';
  }
}

function headers(): HeadersInit {
  const result: Record<string, string> = { 'content-type': 'application/json' };
  if (sessionToken) result['x-observer-session'] = sessionToken;
  return result;
}

export async function listMarkets(): Promise<MarketSummary[]> {
  if (isNative()) {
    const cached = await invoke<any[]>('list_discovered_markets').catch(() => []);
    if (Array.isArray(cached) && cached.length) return cached.map(normalizeMarket);
    const result = await invoke<any[]>('refresh_markets').catch(() => []);
    return (result ?? []).map(normalizeMarket);
  }
  useLocal = await localOk();
  if (!useLocal) return mockMarkets;
  await ensureSession();
  const result = await fetch(`${API}/api/markets`).then((r) => r.json());
  return (Array.isArray(result) ? result : []).map(normalizeMarket);
}

export async function refreshMarkets(): Promise<MarketSummary[]> {
  if (isNative()) return (await invoke<any[]>('refresh_markets')).map(normalizeMarket);
  if (useLocal) {
    await ensureSession();
    const result = await fetch(`${API}/api/markets`, { method: 'POST', headers: headers() }).then((r) => r.json());
    return (Array.isArray(result) ? result : []).map(normalizeMarket);
  }
  return mockMarkets;
}

export async function selectMarket(ticker: string): Promise<number> {
  if (isNative()) return await invoke('select_market', { ticker });
  if (useLocal) {
    await ensureSession();
    const result = await fetch(`${API}/api/select`, {
      method: 'POST',
      headers: headers(),
      body: JSON.stringify({ ticker }),
    }).then((r) => r.json());
    return Number(result.generation ?? 1);
  }
  return 1;
}

export async function setEvaluationQuantity(value: number) {
  if (isNative()) await invoke('set_evaluation_quantity', { value: String(value) });
  else if (useLocal) {
    await ensureSession();
    await fetch(`${API}/api/quantity`, {
      method: 'POST',
      headers: headers(),
      body: JSON.stringify({ value: String(value) }),
    });
  }
}

export async function recordAction(kind: string, note?: string) {
  if (isNative()) return await invoke('record_manual_action', { kind, price: null, quantity: null, note });
  if (useLocal) {
    await ensureSession();
    const result = await fetch(`${API}/api/journal`, {
      method: 'POST',
      headers: headers(),
      body: JSON.stringify({ kind, note }),
    }).then((r) => r.json());
    return result.id ?? 'local-journal';
  }
  return 'mock-recording.jsonl';
}

export async function listRecordings(): Promise<RecordingItem[]> {
  if (isNative()) {
    const raw = await invoke<any>('list_recordings');
    return normalizeRecordings(raw);
  }
  if (useLocal) {
    await ensureSession();
    return normalizeRecordings(await fetch(`${API}/api/recordings`).then((r) => r.json()));
  }
  return [{ filename: 'hype_demo.jsonl', complete: false, event_count: 0 }];
}

export async function startReplay(recording: string, speed: number): Promise<string> {
  if (isNative()) return await invoke('start_replay', { recording, speed });
  if (useLocal) {
    await ensureSession();
    const result = await fetch(`${API}/api/replay?recording=${encodeURIComponent(recording)}&speed=${speed}`, {
      method: 'POST',
      headers: headers(),
    }).then(async (r) => {
      const body = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(body ?? r.statusText);
      return body;
    });
    return result.status ?? 'replay started';
  }
  return `mock replay ${recording}`;
}

export async function initialView(): Promise<ObserverView | undefined> {
  if (isNative()) {
    const snapshot = await invoke<any>('get_snapshot');
    return snapshot ? mapSnapshot(snapshot) : undefined;
  }
  useLocal = await localOk();
  if (!useLocal) return mockView();
  await ensureSession();
  const snapshot = await fetch(`${API}/api/snapshot`).then((r) => r.json());
  return snapshot ? mapSnapshot(snapshot) : undefined;
}

export async function subscribeView(onView: (view: ObserverView) => void): Promise<() => void> {
  if (isNative()) {
    const unlisten = await listen<any>('observer://snapshot', (e) => onView(mapSnapshot(e.payload)));
    return unlisten;
  }
  if (useLocal) {
    const source = new EventSource(`${API}/api/events`);
    source.onmessage = (event) => {
      if (!event.data || event.data === 'null') return;
      try {
        onView(mapSnapshot(JSON.parse(event.data)));
      } catch {
        /* ignore keepalives */
      }
    };
    return () => source.close();
  }
  const timer = setInterval(() => onView(mockView()), 1000);
  return () => clearInterval(timer);
}

const ASSET_LABELS: Record<string, string> = {
  bitcoin: 'BTC',
  ether: 'ETH',
  solana: 'SOL',
  xrp: 'XRP',
  dogecoin: 'DOGE',
  bnb: 'BNB',
  hype: 'HYPE',
  near: 'NEAR',
  zcash: 'ZEC',
};

function normalizeMarket(raw: any): MarketSummary {
  const rawAsset = typeof raw.asset === 'string' ? raw.asset : String(raw.asset ?? 'unknown');
  return {
    ticker: raw.ticker,
    series_ticker: raw.series_ticker ?? raw.seriesTicker,
    title: raw.title,
    close_time: raw.close_time ?? raw.closeTime,
    asset: ASSET_LABELS[rawAsset.toLowerCase()] ?? rawAsset,
    status: raw.status,
  };
}

function normalizeRecordings(raw: any): RecordingItem[] {
  if (!Array.isArray(raw)) return [];
  return raw.map((item) =>
    typeof item === 'string'
      ? { filename: item, complete: false, event_count: 0 }
      : {
          filename: item.filename,
          ticker: item.ticker,
          started_at: item.started_at ?? item.startedAt,
          duration_ms: item.duration_ms ?? item.durationMs,
          schema_version: item.schema_version ?? item.schemaVersion,
          complete: Boolean(item.complete),
          event_count: item.event_count ?? item.eventCount ?? 0,
        },
  );
}

function points(raw: any): Point[] {
  if (!Array.isArray(raw)) return [];
  return raw
    .map((item) => ({ time: Number(item.time), value: Number(item.value) }))
    .filter((item) => Number.isFinite(item.time) && Number.isFinite(item.value));
}

function num(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function thesis(raw: any): MicroThesisView | undefined {
  if (!raw) return undefined;
  return {
    id: raw.id,
    side: raw.side,
    state: raw.state,
    started_monotonic_ns: raw.started_monotonic_ns ?? raw.startedMonotonicNs ?? 0,
    last_changed_monotonic_ns: raw.last_changed_monotonic_ns ?? raw.lastChangedMonotonicNs ?? 0,
    entry_region_low: raw.entry_region_low ?? raw.entryRegionLow,
    entry_region_high: raw.entry_region_high ?? raw.entryRegionHigh,
    current_yes_buy: raw.current_yes_buy ?? raw.currentYesBuy,
    current_yes_sell: raw.current_yes_sell ?? raw.currentYesSell,
    current_no_buy: raw.current_no_buy ?? raw.currentNoBuy,
    current_no_sell: raw.current_no_sell ?? raw.currentNoSell,
    expected_move_cents: raw.expected_move_cents ?? raw.expectedMoveCents,
    expected_move_available: Boolean(raw.expected_move_available ?? raw.expectedMoveAvailable),
    reason: raw.reason ?? '',
    invalidation_reasons: raw.invalidation_reasons ?? raw.invalidationReasons ?? [],
    exit_evidence: raw.exit_evidence ?? raw.exitEvidence ?? [],
    completion_time_ns: raw.completion_time_ns ?? raw.completionTimeNs,
    result: raw.result ?? 'open',
    attribution: raw.attribution ?? '',
  };
}

function windowView(raw: any): WindowInterpretation | undefined {
  if (!raw) return undefined;
  return {
    bias: raw.bias,
    now_value: raw.now_value ?? raw.nowValue,
    target: raw.target,
    delta: raw.delta,
    time_remaining_ms: raw.time_remaining_ms ?? raw.timeRemainingMs ?? 0,
    accumulated_path_points: raw.accumulated_path_points ?? raw.accumulatedPathPoints ?? 0,
    settlement_sensitivity: raw.settlement_sensitivity ?? raw.settlementSensitivity,
    source_provenance: raw.source_provenance ?? raw.sourceProvenance ?? 'unavailable',
    final_minute_available: Boolean(raw.final_minute_available ?? raw.finalMinuteAvailable),
    final_minute_count: raw.final_minute_count ?? raw.finalMinuteCount,
  };
}

export function mapSnapshot(raw: any): ObserverView {
  if (raw && (raw.ticker || raw.actionLabel || raw.action_label)) {
    const instantaneous = num(raw.instantaneous);
    const openingReference = num(raw.openingReference ?? raw.opening_reference);
    return {
      generation: raw.generation,
      ticker: raw.ticker,
      title: raw.title,
      asset: raw.asset,
      closeTime: raw.closeTime ?? raw.close_time,
      timeRemainingMs: raw.timeRemainingMs ?? raw.time_remaining_ms,
      action: raw.action,
      actionLabel: raw.actionLabel ?? raw.action_label,
      favorableSide: raw.favorableSide ?? raw.favorable_side,
      legState: raw.legState ?? raw.leg_state,
      broadBias: raw.broadBias ?? raw.broad_bias,
      strength: raw.strength ?? 0,
      urgency: raw.urgency ?? 0,
      signalAgeMs: raw.signalAgeMs ?? raw.signal_age_ms ?? 0,
      reasons: raw.reasons ?? [],
      sourceQuality: raw.sourceQuality ?? raw.source_quality ?? 0,
      officialBenchmark: num(raw.officialBenchmark ?? raw.official_benchmark),
      publicReplica: num(raw.publicReplica ?? raw.public_replica),
      instantaneous,
      priceSource: raw.priceSource ?? raw.price_source ?? 'unavailable — waiting for selected streams',
      openingReference,
      projectedClosing: num(raw.projectedClosing ?? raw.projected_closing),
      requiredMean: num(raw.requiredMean ?? raw.required_mean),
      finalCount: raw.finalCount ?? raw.final_count ?? null,
      yesBuy: num(raw.yesBuy ?? raw.yes_buy),
      yesSell: num(raw.yesSell ?? raw.yes_sell),
      noBuy: num(raw.noBuy ?? raw.no_buy),
      noSell: num(raw.noSell ?? raw.no_sell),
      evaluationQuantity: raw.evaluationQuantity ?? raw.evaluation_quantity ?? 10,
      thesisState: raw.thesisState ?? raw.thesis_state ?? 'forming',
      thesisId: raw.thesisId ?? raw.thesis_id ?? '',
      thesis: thesis(raw.thesis),
      window: windowView(raw.window),
      readiness: raw.readiness,
      completedTheses: (raw.completedTheses ?? raw.completed_theses ?? []).map(thesis).filter(Boolean) as MicroThesisView[],
      callMarkers: raw.callMarkers ?? raw.call_markers ?? [],
      rulesPrimary: raw.rulesPrimary ?? raw.rules_primary,
      benchmarkId: raw.benchmarkId ?? raw.benchmark_id,
      scales: raw.scales ?? [],
      health: raw.health ?? [],
      benchmarkPath: points(raw.benchmarkPath ?? raw.benchmark_path),
      replicaPath: points(raw.replicaPath ?? raw.replica_path),
      yesPath: points(raw.yesPath ?? raw.yes_path),
      noPath: points(raw.noPath ?? raw.no_path),
      nativePath: points(raw.nativePath ?? raw.native_path),
      yesCue: raw.yesCue ?? raw.yes_cue ?? 'idle',
      noCue: raw.noCue ?? raw.no_cue ?? 'idle',
      yesCueLabel: raw.yesCueLabel ?? raw.yes_cue_label ?? 'WAIT',
      noCueLabel: raw.noCueLabel ?? raw.no_cue_label ?? 'WAIT',
      windowOpenUnix: raw.windowOpenUnix ?? raw.window_open_unix,
      windowCloseUnix: raw.windowCloseUnix ?? raw.window_close_unix,
    };
  }
  return mockView();
}
