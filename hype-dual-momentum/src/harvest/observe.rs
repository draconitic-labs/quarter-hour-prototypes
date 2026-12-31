//! Public discovery and books while Off. On only enables live write.
//! Prefer the public orderbook websocket; REST is the fallback.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Mutex};

use super::live::{PublicEvent, PublicKalshi};
use super::runtime::{wall_ns, HarvestRuntime};
use crate::recorder::{RecordKind, RecorderHandle};

type PublicUpdate = PublicEvent;

/// R4.2 (N2): the REST book fetch -- and therefore decide -- runs at this named
/// cadence regardless of WS state. Cadence is a decision, not an accident.
pub const BOOK_POLL_MS: u64 = 1000;
/// R4.2: WS reconnect backoff bounds (exponential 1s -> 30s between spawns).
pub const WS_BACKOFF_MIN_MS: u64 = 1_000;
pub const WS_BACKOFF_MAX_MS: u64 = 30_000;

/// R4.2: gates public-WS (re)spawn attempts on an exponential backoff so a WS
/// that can never connect (401) is not respawned every loop iteration and its
/// handshake latency cannot become the decide cadence.
#[derive(Debug, Clone)]
pub struct WsReconnect {
    backoff_ms: u64,
    next_attempt_ms: u64,
}

impl Default for WsReconnect {
    fn default() -> Self {
        Self::new()
    }
}

impl WsReconnect {
    pub fn new() -> Self {
        Self {
            backoff_ms: WS_BACKOFF_MIN_MS,
            next_attempt_ms: 0,
        }
    }

    /// True when a spawn attempt is allowed at `now_ms`.
    pub fn may_spawn(&self, now_ms: u64) -> bool {
        now_ms >= self.next_attempt_ms
    }

    /// Record a spawn attempt at `now_ms`; schedule the next one after the
    /// current backoff, then double it (capped at WS_BACKOFF_MAX_MS).
    pub fn record_attempt(&mut self, now_ms: u64) {
        self.next_attempt_ms = now_ms.saturating_add(self.backoff_ms);
        self.backoff_ms = self.backoff_ms.saturating_mul(2).min(WS_BACKOFF_MAX_MS);
    }

    /// A healthy book resets the backoff.
    pub fn reset(&mut self) {
        self.backoff_ms = WS_BACKOFF_MIN_MS;
        self.next_attempt_ms = 0;
    }

    pub fn backoff_ms(&self) -> u64 {
        self.backoff_ms
    }
}

/// R4.2: the loop never polls faster than BOOK_POLL_MS; a 429/error backoff or a
/// failed WS may only EXTEND the period, never shorten it.
pub fn loop_sleep_ms(error_backoff_ms: u64) -> u64 {
    error_backoff_ms.max(BOOK_POLL_MS)
}

pub async fn run_public_loop(
    runtime: Arc<Mutex<HarvestRuntime>>,
    recorder: Option<RecorderHandle>,
) {
    let signer = runtime.lock().await.public_ws_signer();
    let Ok(public) = PublicKalshi::production_with_signer(signer) else {
        tracing::warn!("public Kalshi client could not be constructed");
        return;
    };
    let mut error_backoff_ms: u64 = BOOK_POLL_MS;
    let mut ws = WsReconnect::new();
    let started = Instant::now();
    let mut ticks: u64 = 0;
    let mut ws_rx: Option<mpsc::Receiver<PublicUpdate>> = None;
    let dropped = Arc::new(AtomicU64::new(0));
    let mut ws_ticker = String::new();
    let mut last_ws_book = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let mut last_balance = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);

    loop {
        let ticker = runtime.lock().await.selected_ticker();
        let now_ms = started.elapsed().as_millis() as u64;
        if ticker != "unbound" {
            // R4.2: (re)spawn the public WS only when we have no live receiver or
            // the ticker changed, AND the reconnect backoff allows it. A failed
            // spawn does not immediately respawn (see the None arm below).
            let needs_spawn = ws_rx.is_none() || ticker != ws_ticker;
            if needs_spawn && ws.may_spawn(now_ms) {
                ws.record_attempt(now_ms);
                let (tx, rx) = mpsc::channel(512);
                ws_rx = Some(rx);
                ws_ticker = ticker.clone();
                let public_ws = public.clone();
                let stream_ticker = ticker.clone();
                let dropped_events = dropped.clone();
                tokio::spawn(async move {
                    let result = public_ws
                        .stream_selected_events(stream_ticker, move |event| {
                            match tx.try_send(event) {
                                Ok(()) => true,
                                Err(mpsc::error::TrySendError::Full(_)) => {
                                    dropped_events.fetch_add(1, Ordering::Relaxed);
                                    true
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => false,
                            }
                        })
                        .await;
                    if let Err(error) = result {
                        tracing::debug!(%error, "harvest public book websocket ended");
                    }
                });
            }
        } else {
            ws_rx = None;
            ws_ticker.clear();
        }

        let ws_stale = last_ws_book.elapsed() > Duration::from_secs(3);
        let dropped_now = dropped.swap(0, Ordering::Relaxed);
        if dropped_now > 0 {
            runtime.lock().await.note_public_drops(dropped_now);
        }
        let refresh_balance = last_balance.elapsed() > Duration::from_secs(15);
        match rest_tick(&public, &runtime, ticks, ws_stale, refresh_balance).await {
            Ok(did_balance) => {
                error_backoff_ms = BOOK_POLL_MS;
                if did_balance {
                    last_balance = Instant::now();
                }
            }
            Err(error) => {
                let busy = error.to_string().contains("429");
                error_backoff_ms = if busy {
                    error_backoff_ms.saturating_mul(2).min(8_000)
                } else {
                    BOOK_POLL_MS.max(2_000)
                };
                tracing::debug!(%error, error_backoff_ms, "public harvest observe tick failed");
            }
        }

        ticks = ticks.saturating_add(1);
        // R4.2: never shorter than BOOK_POLL_MS -- a failed WS or 429 only extends.
        let sleep_ms = loop_sleep_ms(error_backoff_ms);
        tokio::select! {
            maybe_event = recv_ws(&mut ws_rx) => {
                match maybe_event {
                    Some(event) if record_public_event(&runtime, recorder.as_ref(), &event).await.is_err() => {
                        // The required event was not persisted; do not hide the
                        // incomplete interval. Processing continues so disk
                        // pressure cannot block market/account handling.
                        runtime.lock().await.note_recorder_drop();
                        apply_public_event(&runtime, &mut ws, &mut last_ws_book, &ws_ticker, event).await;
                    }
                    Some(PublicEvent::Book(book, source_ns)) => {
                        let mut guard = runtime.lock().await;
                        if guard.selected_ticker() != ws_ticker {
                            guard.invalidate_sequence_book("book ticker is not the active generation");
                            continue;
                        }
                        guard.set_book_source("ws-sequence-valid");
                        if let Err(error) = guard.apply_book(ws_ticker.clone(), book, source_ns).await {
                            guard.invalidate_sequence_book("sequence book apply failed");
                            tracing::debug!(%error, "ws book apply failed");
                        } else {
                            last_ws_book = Instant::now();
                            ws.reset();
                        }
                    }
                    Some(PublicEvent::Reference(sample)) => {
                        if let Err(error) = runtime.lock().await.apply_hype_rti(sample).await {
                            tracing::debug!(%error, "HYPE RTI apply failed");
                        }
                    }
                    Some(PublicEvent::Lifecycle(update)) => {
                        if let Err(error) = runtime.lock().await.apply_lifecycle(update).await {
                            tracing::debug!(%error, "lifecycle apply failed");
                        }
                    }
                    None => {
                        // R4.2: the WS closed/failed. Drop the receiver so recv_ws
                        // parks (pending) instead of returning None every iteration
                        // and shortening the loop; the backoff gates the respawn.
                        ws_rx = None;
                        ws_ticker.clear();
                        runtime.lock().await.invalidate_sequence_book("websocket ended; snapshot recovery required");
                    }
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
        }
    }
}

async fn record_public_event(
    _runtime: &Arc<Mutex<HarvestRuntime>>,
    recorder: Option<&RecorderHandle>,
    event: &PublicEvent,
) -> anyhow::Result<()> {
    let Some(recorder) = recorder else {
        return Ok(());
    };
    recorder.try_record_required(RecordKind::Diagnostic(serde_json::json!({
        "harvest_public_event": event,
    })))
}

async fn apply_public_event(
    runtime: &Arc<Mutex<HarvestRuntime>>,
    ws: &mut WsReconnect,
    last_ws_book: &mut Instant,
    ticker: &str,
    event: PublicEvent,
) {
    match event {
        PublicEvent::Book(book, source_ns) => {
            let mut guard = runtime.lock().await;
            if guard.selected_ticker() != ticker {
                guard.invalidate_sequence_book("book ticker is not the active generation");
                return;
            }
            guard.set_book_source("ws-sequence-valid");
            if guard
                .apply_book(ticker.to_owned(), book, source_ns)
                .await
                .is_ok()
            {
                *last_ws_book = Instant::now();
                ws.reset();
            } else {
                guard.invalidate_sequence_book("sequence book apply failed");
            }
        }
        PublicEvent::Reference(sample) => {
            let _ = runtime.lock().await.apply_hype_rti(sample).await;
        }
        PublicEvent::Lifecycle(update) => {
            let _ = runtime.lock().await.apply_lifecycle(update).await;
        }
    }
}

async fn recv_ws(ws_rx: &mut Option<mpsc::Receiver<PublicUpdate>>) -> Option<PublicUpdate> {
    match ws_rx.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn rest_tick(
    public: &PublicKalshi,
    runtime: &Arc<Mutex<HarvestRuntime>>,
    ticks: u64,
    ws_stale: bool,
    refresh_balance: bool,
) -> anyhow::Result<bool> {
    // Advance TTC/reference-age policy even when the book and reference feeds
    // are silent. Off mode uses this as a non-mutating shadow evaluation.
    runtime.lock().await.heartbeat(wall_ns()).await?;
    if ticks % 4 == 0 {
        let discovery = public.discover_hype().await?;
        let mut guard = runtime.lock().await;
        guard.apply_discovery(discovery, wall_ns()).await?;
    }
    let ticker = runtime.lock().await.selected_ticker();
    if ticker != "unbound" && ws_stale {
        match public.rest_orderbook(&ticker).await {
            Ok(book) => {
                let mut guard = runtime.lock().await;
                guard.set_book_source("rest");
                guard.apply_book(ticker, book, wall_ns()).await?;
            }
            Err(error) if error.to_string().contains("429") => return Err(error),
            Err(error) => {
                tracing::debug!(%error, ticker, "selected book retry");
            }
        }
    }
    let mut did_balance = false;
    if refresh_balance {
        let mut guard = runtime.lock().await;
        if guard.snapshot().on {
            let _ = guard.refresh_live_account().await;
            did_balance = true;
        }
    }
    Ok(did_balance)
}
