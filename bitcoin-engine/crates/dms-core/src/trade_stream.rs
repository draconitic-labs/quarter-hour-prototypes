//! Raw-first public trade-tape capture.
//!
//! These lanes are evidence-only. They never mutate executable books or enter
//! strategy math until a chronological ablation explicitly promotes them.

use std::collections::{BTreeSet, VecDeque};
use std::io;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::DateTime;
use dms_domain::TimestampNs;
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket, connect};

use crate::adapters::ExactDecimal;
use crate::config::{PublicTradeAdapterConfig, PublicTradeProtocol};
use crate::recorder::{
    CriticalRecorder, JournalPayload, OversizedRawFrameRecord, RawFrameRecord, RecorderError,
    WireEncoding,
};
use crate::transport::{
    FrameProcessingGate, ReceiveClock, RunDisposition, SystemReceiveClock, TransportError,
};

const DEDUP_CAPACITY: usize = 32_768;
const READ_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReportedTradeSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradeSideSemantics {
    Taker,
    Maker,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicTradeFrame {
    pub source_id: String,
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub pair: String,
    pub trade_id: String,
    pub source_sequence: Option<u64>,
    pub source_time_ns: Option<i64>,
    pub price: ExactDecimal,
    pub quantity: ExactDecimal,
    pub reported_side: Option<ReportedTradeSide>,
    pub side_semantics: TradeSideSemantics,
    pub historical_snapshot: bool,
}

pub trait PublicTradeHandler {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_session_opened(
        &mut self,
        _source_id: &str,
        _connection_id: &str,
        _received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn on_transport_frame(
        &mut self,
        _source_id: &str,
        _connection_id: &str,
        _receive_sequence: u64,
        _received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn on_recovery_status(
        &mut self,
        _source_id: &str,
        _connection_id: &str,
        _complete: bool,
        _received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn on_trade(&mut self, frame: &PublicTradeFrame) -> Result<(), Self::Error>;
}

#[derive(Debug, Error)]
pub enum NoPublicTradeHandlerError {}

#[derive(Debug, Default)]
pub struct NoPublicTradeHandler;

impl PublicTradeHandler for NoPublicTradeHandler {
    type Error = NoPublicTradeHandlerError;

    fn on_trade(&mut self, _frame: &PublicTradeFrame) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum PublicTradeStreamError {
    #[error("public trade source identity is empty")]
    EmptyIdentity,
    #[error("public trade endpoint must be an absolute wss URL")]
    InsecureEndpoint,
    #[error("public trade transport configuration is invalid")]
    InvalidConfig,
    #[error("public trade subscription JSON failed: {0}")]
    SubscriptionJson(#[from] serde_json::Error),
    #[error("public trade WebSocket failed: {0}")]
    WebSocket(#[from] tungstenite::Error),
    #[error("critical public trade recording failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("public trade frame exceeds configured maximum: {actual} > {maximum} bytes")]
    FrameTooLarge { actual: usize, maximum: usize },
    #[error("public trade schema failed: {0}")]
    Schema(String),
    #[error("public trade handler failed: {0}")]
    Handler(String),
    #[error("public trade receive clock failed: {0}")]
    Clock(String),
    #[error("public trade REST recovery failed: {0}")]
    Rest(#[from] reqwest::Error),
    #[error("public trade REST recovery returned HTTP {0}")]
    RestStatus(reqwest::StatusCode),
    #[error(
        "Coinbase trade recovery remained incomplete: expected contiguous IDs {expected_first} through {expected_last}"
    )]
    CoinbaseRecoveryIncomplete {
        expected_first: u64,
        expected_last: u64,
    },
    #[error("public trade sequence gap: expected {expected}, got {actual}")]
    SequenceGap { expected: u64, actual: u64 },
}

pub struct PublicTradeSupervisor<R, H, C = SystemReceiveClock> {
    source_id: String,
    connection_id: String,
    config: PublicTradeAdapterConfig,
    recorder: R,
    handler: H,
    clock: C,
    receive_sequence: u64,
    session_number: u64,
    active_connection_id: String,
    processing_gate: Option<FrameProcessingGate>,
    seen_trade_ids: BTreeSet<String>,
    dedup_order: VecDeque<String>,
    last_source_sequence: Option<u64>,
    session_first_trade_pending: bool,
    recovery_client: Client,
    valid_frames_since_session_open: u32,
    recovery_complete: bool,
    recovery_started_at_ns: Option<i64>,
    last_coinbase_trade_id: Option<u64>,
    coinbase_baseline_established: bool,
    coinbase_observed_trade_ids: BTreeSet<u64>,
    last_transport_at_ns: Option<i64>,
}

impl<R, H> PublicTradeSupervisor<R, H, SystemReceiveClock>
where
    R: CriticalRecorder,
    H: PublicTradeHandler,
{
    pub fn from_config(
        source_id: String,
        connection_id: String,
        config: PublicTradeAdapterConfig,
        recorder: R,
        handler: H,
    ) -> Result<Self, PublicTradeStreamError> {
        Self::new(
            source_id,
            connection_id,
            config,
            recorder,
            handler,
            SystemReceiveClock,
        )
    }
}

impl<R, H, C> PublicTradeSupervisor<R, H, C>
where
    R: CriticalRecorder,
    H: PublicTradeHandler,
    C: ReceiveClock,
{
    pub fn new(
        source_id: String,
        connection_id: String,
        config: PublicTradeAdapterConfig,
        recorder: R,
        handler: H,
        clock: C,
    ) -> Result<Self, PublicTradeStreamError> {
        if source_id.trim().is_empty()
            || connection_id.trim().is_empty()
            || config.pair.trim().is_empty()
        {
            return Err(PublicTradeStreamError::EmptyIdentity);
        }
        if config.websocket.scheme() != "wss" || config.websocket.host_str().is_none() {
            return Err(PublicTradeStreamError::InsecureEndpoint);
        }
        if config.subscription_messages.is_empty()
            && !matches!(
                config.protocol,
                PublicTradeProtocol::Paxos | PublicTradeProtocol::BinanceUs
            )
        {
            return Err(PublicTradeStreamError::InvalidConfig);
        }
        if config.sequence_required != config.protocol.requires_contiguous_sequence() {
            return Err(PublicTradeStreamError::InvalidConfig);
        }
        let active_connection_id = connection_id.clone();
        let recovery_client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_nanos(config.maximum_transport_age_ns.get()))
            .build()?;
        Ok(Self {
            source_id,
            connection_id,
            config,
            recorder,
            handler,
            clock,
            receive_sequence: 0,
            session_number: 0,
            active_connection_id,
            processing_gate: None,
            seen_trade_ids: BTreeSet::new(),
            dedup_order: VecDeque::new(),
            last_source_sequence: None,
            session_first_trade_pending: true,
            recovery_client,
            valid_frames_since_session_open: 0,
            recovery_complete: false,
            recovery_started_at_ns: None,
            last_coinbase_trade_id: None,
            coinbase_baseline_established: false,
            coinbase_observed_trade_ids: BTreeSet::new(),
            last_transport_at_ns: None,
        })
    }

    #[must_use]
    pub fn with_processing_gate(mut self, gate: FrameProcessingGate) -> Self {
        self.processing_gate = Some(gate);
        self
    }

    pub fn run_once(
        &mut self,
        stop: &Arc<AtomicBool>,
    ) -> Result<RunDisposition, PublicTradeStreamError> {
        self.session_number = self.session_number.saturating_add(1);
        self.session_first_trade_pending = true;
        self.valid_frames_since_session_open = 0;
        self.recovery_complete = false;
        self.recovery_started_at_ns = None;
        self.last_source_sequence = None;
        self.active_connection_id = format!("{}#{}", self.connection_id, self.session_number);
        let (mut socket, _) = connect(self.config.websocket.as_str())?;
        set_read_timeout(&mut socket, READ_POLL_INTERVAL)?;
        for template in &self.config.subscription_messages {
            let subscription = materialize_subscription(self.config.protocol, template.clone())?;
            socket.send(Message::Text(serde_json::to_string(&subscription)?.into()))?;
        }
        self.notify_session_opened()?;
        while !stop.load(Ordering::Acquire) {
            let message = match socket.read() {
                Ok(message) => Some(message),
                Err(error) if is_read_poll_timeout(&error) => None,
                Err(error) => return Err(error.into()),
            };
            let Some(message) = message else {
                self.check_transport_staleness()?;
                continue;
            };
            match message {
                Message::Text(payload) => {
                    self.process_wire_frame(WireEncoding::TextUtf8, payload.as_bytes())?;
                    if let Some(response) =
                        heartbeat_response(self.config.protocol, payload.as_bytes())
                    {
                        socket.send(Message::Text(response.to_string().into()))?;
                    }
                }
                Message::Binary(payload) => {
                    self.process_wire_frame(WireEncoding::Binary, &payload)?;
                }
                Message::Ping(payload) => socket.send(Message::Pong(payload))?,
                Message::Close(_) => return Ok(RunDisposition::RemoteClosed),
                Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        socket.close(None)?;
        Ok(RunDisposition::Stopped)
    }

    fn notify_session_opened(&mut self) -> Result<(), PublicTradeStreamError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    PublicTradeStreamError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        let received_at = self
            .clock
            .now()
            .map_err(|error| PublicTradeStreamError::Clock(error.to_string()))?;
        self.last_transport_at_ns = Some(received_at.raw());
        self.recovery_started_at_ns = Some(received_at.raw());
        self.handler
            .on_session_opened(&self.source_id, &self.active_connection_id, received_at)
            .map_err(|error| PublicTradeStreamError::Handler(error.to_string()))?;
        self.notify_recovery_status(false, received_at)
    }

    fn notify_recovery_status(
        &mut self,
        complete: bool,
        received_at: TimestampNs,
    ) -> Result<(), PublicTradeStreamError> {
        if self.recovery_complete == complete && complete {
            return Ok(());
        }
        self.handler
            .on_recovery_status(
                &self.source_id,
                &self.active_connection_id,
                complete,
                received_at,
            )
            .map_err(|error| PublicTradeStreamError::Handler(error.to_string()))?;
        self.recovery_complete = complete;
        Ok(())
    }

    fn check_transport_staleness(&mut self) -> Result<(), PublicTradeStreamError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    PublicTradeStreamError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        self.check_transport_staleness_ordered()
    }

    fn check_transport_staleness_ordered(&mut self) -> Result<(), PublicTradeStreamError> {
        let Some(last_at_ns) = self.last_transport_at_ns else {
            return Ok(());
        };
        let received_at = self
            .clock
            .now()
            .map_err(|error| PublicTradeStreamError::Clock(error.to_string()))?;
        let age_ns = received_at.raw().saturating_sub(last_at_ns).max(0);
        if u64::try_from(age_ns)
            .map_or(true, |age| age > self.config.maximum_transport_age_ns.get())
        {
            self.valid_frames_since_session_open = 0;
            self.recovery_started_at_ns = Some(received_at.raw());
            if self.recovery_complete {
                self.notify_recovery_status(false, received_at)?;
            }
        }
        Ok(())
    }

    pub fn process_wire_frame(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    PublicTradeStreamError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        self.process_wire_frame_ordered(encoding, payload)
    }

    #[allow(clippy::too_many_lines)]
    fn process_wire_frame_ordered(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
        let received_at = self
            .clock
            .now()
            .map_err(|error| PublicTradeStreamError::Clock(error.to_string()))?;
        self.last_transport_at_ns = Some(received_at.raw());
        let receive_sequence = self.receive_sequence;
        let maximum = usize::try_from(self.config.maximum_frame_bytes.get())
            .expect("u32 frame limit fits usize");
        if payload.len() > maximum {
            self.recorder.append(
                received_at,
                JournalPayload::OversizedRawFrame(OversizedRawFrameRecord {
                    source_id: self.source_id.clone(),
                    connection_id: self.active_connection_id.clone(),
                    receive_sequence,
                    received_at,
                    wire_encoding: encoding,
                    payload_bytes: payload.len(),
                    payload_sha256: format!("{:x}", Sha256::digest(payload)),
                }),
            )?;
            self.receive_sequence = self.receive_sequence.saturating_add(1);
            return Err(PublicTradeStreamError::FrameTooLarge {
                actual: payload.len(),
                maximum,
            });
        }
        self.recorder.append(
            received_at,
            JournalPayload::RawFrame(RawFrameRecord {
                source_id: self.source_id.clone(),
                connection_id: self.active_connection_id.clone(),
                receive_sequence,
                received_at,
                wire_encoding: encoding,
                payload_base64: BASE64.encode(payload),
            }),
        )?;
        self.handler
            .on_transport_frame(
                &self.source_id,
                &self.active_connection_id,
                receive_sequence,
                received_at,
            )
            .map_err(|error| PublicTradeStreamError::Handler(error.to_string()))?;
        self.receive_sequence = self.receive_sequence.saturating_add(1);
        let mut frames = decode_public_trades(
            self.config.protocol,
            &self.source_id,
            &self.config.pair,
            &self.active_connection_id,
            receive_sequence,
            received_at,
            payload,
        )?;
        let coinbase_heartbeat = if self.config.protocol == PublicTradeProtocol::Coinbase {
            serde_json::from_slice::<Value>(payload)
                .ok()
                .and_then(|value| {
                    (value.get("type").and_then(Value::as_str) == Some("heartbeat"))
                        .then(|| optional_u64(value.get("last_trade_id")))
                        .flatten()
                })
        } else {
            None
        };
        if let Some(target_trade_id) = coinbase_heartbeat {
            frames.extend(self.recover_coinbase_trades(
                target_trade_id,
                receive_sequence,
                received_at,
            )?);
        }
        if self.config.protocol == PublicTradeProtocol::Coinbase
            && let Some(last_match_trade_id) = frames
                .iter()
                .filter(|frame| frame.historical_snapshot)
                .filter_map(|frame| frame.trade_id.parse::<u64>().ok())
                .max()
            && let Some(previous_trade_id) = self.last_coinbase_trade_id
            && last_match_trade_id > previous_trade_id.saturating_add(1)
        {
            frames.extend(self.recover_coinbase_trades(
                last_match_trade_id.saturating_sub(1),
                receive_sequence,
                received_at,
            )?);
        }
        if self.config.protocol == PublicTradeProtocol::Coinbase {
            frames.sort_by_key(|frame| frame.trade_id.parse::<u64>().unwrap_or(u64::MAX));
        }
        if self.config.sequence_required {
            frames.sort_by_key(|frame| frame.source_sequence);
        }
        if self.session_first_trade_pending && !frames.is_empty() {
            if self.config.initial_snapshot_is_historical
                && matches!(
                    self.config.protocol,
                    PublicTradeProtocol::Paxos | PublicTradeProtocol::LmaxDigital
                )
            {
                for frame in &mut frames {
                    frame.historical_snapshot = true;
                }
            }
            self.session_first_trade_pending = false;
        }
        let mut ids_in_frame = BTreeSet::new();
        frames.retain(|frame| {
            !self.seen_trade_ids.contains(&frame.trade_id)
                && ids_in_frame.insert(frame.trade_id.clone())
        });
        for frame in &frames {
            if self.config.sequence_required && frame.source_sequence.is_none() {
                return Err(PublicTradeStreamError::Schema(format!(
                    "{} requires a numeric source sequence/trade ID",
                    self.source_id
                )));
            }
            if let Some(sequence) = frame.source_sequence {
                if self.config.sequence_required
                    && !frame.historical_snapshot
                    && let Some(previous) = self.last_source_sequence
                {
                    let expected = previous.saturating_add(1);
                    if sequence != expected {
                        self.recorder.append(
                            received_at,
                            JournalPayload::HealthChange(serde_json::json!({
                                "source_id": self.source_id,
                                "connection_id": self.active_connection_id,
                                "source_receive_sequence": receive_sequence,
                                "status": "degraded",
                                "reason": "public_trade_sequence_gap",
                                "expected_source_sequence": expected,
                                "actual_source_sequence": sequence
                            })),
                        )?;
                        return Err(PublicTradeStreamError::SequenceGap {
                            expected,
                            actual: sequence,
                        });
                    }
                }
                self.last_source_sequence = Some(
                    self.last_source_sequence
                        .map_or(sequence, |previous| previous.max(sequence)),
                );
            }
            self.remember_trade_id(frame.trade_id.clone());
            if self.config.protocol == PublicTradeProtocol::Coinbase
                && let Ok(trade_id) = frame.trade_id.parse::<u64>()
            {
                if frame.historical_snapshot {
                    self.coinbase_baseline_established = true;
                    self.last_coinbase_trade_id = Some(
                        self.last_coinbase_trade_id
                            .map_or(trade_id, |previous| previous.max(trade_id)),
                    );
                } else if !frame.connection_id.ends_with(":coinbase-rest-recovery") {
                    self.coinbase_observed_trade_ids.insert(trade_id);
                }
            }
            self.handler
                .on_trade(frame)
                .map_err(|error| PublicTradeStreamError::Handler(error.to_string()))?;
        }
        self.valid_frames_since_session_open =
            self.valid_frames_since_session_open.saturating_add(1);
        let recovery_complete = if self.config.protocol == PublicTradeProtocol::Coinbase {
            coinbase_heartbeat.is_some()
                && self.coinbase_baseline_established
                && coinbase_heartbeat == self.last_coinbase_trade_id
        } else {
            self.valid_frames_since_session_open >= self.config.recovery_valid_frames.get()
                && self.recovery_started_at_ns.is_some_and(|started_at_ns| {
                    u64::try_from(received_at.raw().saturating_sub(started_at_ns))
                        .is_ok_and(|elapsed| elapsed >= self.config.maximum_transport_age_ns.get())
                })
        };
        if recovery_complete {
            self.notify_recovery_status(true, received_at)?;
        }
        Ok(frames)
    }

    fn recover_coinbase_trades(
        &mut self,
        target_trade_id: u64,
        receive_sequence: u64,
        received_at: TimestampNs,
    ) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
        let Some(previous_trade_id) = self.last_coinbase_trade_id else {
            // The documented first `matches` message (`last_match`) is the only
            // honest session baseline. A heartbeat may win the channel race,
            // but cannot self-certify history before that watermark arrives.
            return Ok(Vec::new());
        };
        if target_trade_id <= previous_trade_id {
            return Ok(Vec::new());
        }
        let expected_first = previous_trade_id.saturating_add(1);
        let missing_trade_ids = (expected_first..=target_trade_id)
            .filter(|trade_id| !self.coinbase_observed_trade_ids.contains(trade_id))
            .collect::<BTreeSet<_>>();
        if missing_trade_ids.is_empty() {
            self.last_coinbase_trade_id = Some(target_trade_id);
            self.coinbase_observed_trade_ids
                .retain(|trade_id| *trade_id > target_trade_id);
            return Ok(Vec::new());
        }
        let recovery_url = self
            .config
            .coinbase_recovery_rest_url
            .as_ref()
            .ok_or(PublicTradeStreamError::InvalidConfig)?
            .clone();
        let mut recovered_by_id = std::collections::BTreeMap::<u64, PublicTradeFrame>::new();
        let mut after: Option<u64> = None;
        loop {
            let mut page_url = recovery_url.clone();
            {
                let mut query = page_url.query_pairs_mut();
                query.append_pair("limit", "1000");
                if let Some(cursor) = after {
                    query.append_pair("after", &cursor.to_string());
                }
            }
            let response = self.recovery_client.get(page_url).send()?;
            let status = response.status();
            if !status.is_success() {
                return Err(PublicTradeStreamError::RestStatus(status));
            }
            let bytes = response.bytes()?;
            self.recorder.append(
                received_at,
                JournalPayload::RawFrame(RawFrameRecord {
                    source_id: self.source_id.clone(),
                    connection_id: format!("{}:coinbase-rest-recovery", self.active_connection_id),
                    receive_sequence,
                    received_at,
                    wire_encoding: WireEncoding::TextUtf8,
                    payload_base64: BASE64.encode(&bytes),
                }),
            )?;
            let page: Vec<Value> = serde_json::from_slice(&bytes)?;
            if page.is_empty() {
                break;
            }
            let mut minimum_id = u64::MAX;
            for trade in &page {
                let trade_id = trade
                    .get("trade_id")
                    .and_then(|value| optional_u64(Some(value)))
                    .ok_or_else(|| {
                        PublicTradeStreamError::Schema(
                            "coinbase recovery trade_id is missing".to_owned(),
                        )
                    })?;
                minimum_id = minimum_id.min(trade_id);
                if !missing_trade_ids.contains(&trade_id) {
                    continue;
                }
                let frame = base_frame(
                    &self.source_id,
                    &self.config.pair,
                    &format!("{}:coinbase-rest-recovery", self.active_connection_id),
                    receive_sequence,
                    received_at,
                    trade_id.to_string(),
                    None,
                    trade
                        .get("time")
                        .and_then(Value::as_str)
                        .map(parse_rfc3339_ns)
                        .transpose()?,
                    required(trade.get("price"), "coinbase recovery price")?,
                    required(trade.get("size"), "coinbase recovery size")?,
                    parse_side(trade.get("side")),
                    TradeSideSemantics::Maker,
                    false,
                )?;
                recovered_by_id.insert(trade_id, frame);
            }
            if minimum_id <= expected_first {
                break;
            }
            if after == Some(minimum_id) {
                break;
            }
            after = Some(minimum_id);
        }
        let complete = missing_trade_ids
            .iter()
            .all(|trade_id| recovered_by_id.contains_key(trade_id));
        if !complete {
            return Err(PublicTradeStreamError::CoinbaseRecoveryIncomplete {
                expected_first,
                expected_last: target_trade_id,
            });
        }
        self.last_coinbase_trade_id = Some(target_trade_id);
        self.coinbase_observed_trade_ids
            .retain(|trade_id| *trade_id > target_trade_id);
        Ok(recovered_by_id.into_values().collect())
    }

    fn remember_trade_id(&mut self, trade_id: String) {
        self.seen_trade_ids.insert(trade_id.clone());
        self.dedup_order.push_back(trade_id);
        if self.dedup_order.len() > DEDUP_CAPACITY
            && let Some(expired) = self.dedup_order.pop_front()
        {
            self.seen_trade_ids.remove(&expired);
        }
    }
}

fn set_read_timeout(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    timeout: Duration,
) -> Result<(), PublicTradeStreamError> {
    let result = match socket.get_mut() {
        MaybeTlsStream::Plain(stream) => stream.set_read_timeout(Some(timeout)),
        MaybeTlsStream::Rustls(stream) => stream.sock.set_read_timeout(Some(timeout)),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported public trade TLS stream",
        )),
    };
    result.map_err(|error| PublicTradeStreamError::WebSocket(tungstenite::Error::Io(error)))
}

fn is_read_poll_timeout(error: &tungstenite::Error) -> bool {
    matches!(
        error,
        tungstenite::Error::Io(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            )
    )
}

#[allow(clippy::too_many_arguments)]
pub fn decode_public_trades(
    protocol: PublicTradeProtocol,
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    raw: &[u8],
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    let value: Value = serde_json::from_slice(raw)?;
    match protocol {
        PublicTradeProtocol::Bitstamp => decode_bitstamp(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::Coinbase => decode_coinbase(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::Paxos => decode_paxos(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::Kraken => decode_kraken(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::Gemini => decode_gemini(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::Bullish => decode_bullish(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::CryptoCom => decode_crypto_com(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::LmaxDigital => decode_lmax(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        PublicTradeProtocol::BinanceUs => decode_binance_us(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn base_frame(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    trade_id: String,
    source_sequence: Option<u64>,
    source_time_ns: Option<i64>,
    price: &Value,
    quantity: &Value,
    reported_side: Option<ReportedTradeSide>,
    side_semantics: TradeSideSemantics,
    historical_snapshot: bool,
) -> Result<PublicTradeFrame, PublicTradeStreamError> {
    Ok(PublicTradeFrame {
        source_id: source_id.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        pair: pair.to_owned(),
        trade_id,
        source_sequence,
        source_time_ns,
        price: exact_decimal(price, "price")?,
        quantity: exact_decimal(quantity, "quantity")?,
        reported_side,
        side_semantics,
        historical_snapshot,
    })
}

fn decode_bitstamp(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    if value.get("event").and_then(Value::as_str) != Some("trade") {
        return Ok(Vec::new());
    }
    let data = required_object(value.get("data"), "bitstamp.data")?;
    Ok(vec![base_frame(
        source_id,
        pair,
        connection_id,
        receive_sequence,
        received_at,
        required_id(data.get("id"), "bitstamp.id")?,
        optional_u64(data.get("id")),
        data.get("microtimestamp")
            .and_then(value_i64)
            .and_then(|micros| micros.checked_mul(1_000))
            .or_else(|| {
                data.get("timestamp")
                    .and_then(value_i64)
                    .and_then(|v| v.checked_mul(1_000_000_000))
            }),
        required(data.get("price"), "bitstamp.price")?,
        required(data.get("amount"), "bitstamp.amount")?,
        match data.get("type").and_then(value_i64) {
            Some(0) => Some(ReportedTradeSide::Buy),
            Some(1) => Some(ReportedTradeSide::Sell),
            _ => None,
        },
        TradeSideSemantics::Taker,
        false,
    )?])
}

fn decode_coinbase(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    let message_type = value.get("type").and_then(Value::as_str);
    if !matches!(message_type, Some("match" | "last_match")) {
        return Ok(Vec::new());
    }
    require_pair(value.get("product_id"), pair, "coinbase.product_id")?;
    Ok(vec![base_frame(
        source_id,
        pair,
        connection_id,
        receive_sequence,
        received_at,
        required_id(value.get("trade_id"), "coinbase.trade_id")?,
        optional_u64(value.get("sequence")),
        value
            .get("time")
            .and_then(Value::as_str)
            .map(parse_rfc3339_ns)
            .transpose()?,
        required(value.get("price"), "coinbase.price")?,
        required(value.get("size"), "coinbase.size")?,
        parse_side(value.get("side")),
        TradeSideSemantics::Maker,
        message_type == Some("last_match"),
    )?])
}

fn decode_paxos(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    let Some(market) = value.get("market") else {
        return Ok(Vec::new());
    };
    require_pair(Some(market), pair, "paxos.market")?;
    let match_number = required_id(value.get("match_number"), "paxos.match_number")?;
    Ok(vec![base_frame(
        source_id,
        pair,
        connection_id,
        receive_sequence,
        received_at,
        match_number,
        optional_u64(value.get("match_number")),
        value
            .get("executed_at")
            .and_then(Value::as_str)
            .map(parse_rfc3339_ns)
            .transpose()?,
        required(value.get("price"), "paxos.price")?,
        required(value.get("amount"), "paxos.amount")?,
        parse_side(value.get("side")),
        TradeSideSemantics::Unknown,
        false,
    )?])
}

fn decode_kraken(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    if value.get("channel").and_then(Value::as_str) != Some("trade") {
        return Ok(Vec::new());
    }
    let historical = value.get("type").and_then(Value::as_str) == Some("snapshot");
    required_array(value.get("data"), "kraken.data")?
        .iter()
        .map(|trade| {
            require_pair(trade.get("symbol"), pair, "kraken.symbol")?;
            base_frame(
                source_id,
                pair,
                connection_id,
                receive_sequence,
                received_at,
                required_id(trade.get("trade_id"), "kraken.trade_id")?,
                optional_u64(trade.get("trade_id")),
                trade
                    .get("timestamp")
                    .and_then(Value::as_str)
                    .map(parse_rfc3339_ns)
                    .transpose()?,
                required(trade.get("price"), "kraken.price")?,
                required(trade.get("qty"), "kraken.qty")?,
                parse_side(trade.get("side")),
                TradeSideSemantics::Taker,
                historical,
            )
        })
        .collect()
}

fn decode_gemini(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    if value.get("s").is_none()
        || value.get("t").is_none()
        || value.get("p").is_none()
        || value.get("q").is_none()
    {
        return Ok(Vec::new());
    }
    let symbol = value.get("symbol").or_else(|| value.get("s"));
    require_pair(symbol, pair, "gemini.symbol")?;
    Ok(vec![base_frame(
        source_id,
        pair,
        connection_id,
        receive_sequence,
        received_at,
        required_id(
            value
                .get("eventId")
                .or_else(|| value.get("trade_id"))
                .or_else(|| value.get("t")),
            "gemini.trade_id",
        )?,
        optional_u64(
            value
                .get("eventId")
                .or_else(|| value.get("trade_id"))
                .or_else(|| value.get("t")),
        ),
        value
            .get("E")
            .or_else(|| value.get("timestamp"))
            .and_then(value_i64),
        required(
            value.get("price").or_else(|| value.get("p")),
            "gemini.price",
        )?,
        required(
            value.get("quantity").or_else(|| value.get("q")),
            "gemini.quantity",
        )?,
        value
            .get("m")
            .and_then(Value::as_bool)
            .map(|buyer_is_maker| {
                if buyer_is_maker {
                    ReportedTradeSide::Sell
                } else {
                    ReportedTradeSide::Buy
                }
            }),
        TradeSideSemantics::Taker,
        false,
    )?])
}

fn decode_bullish(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    // Current Bullish JSON-RPC subscription acknowledgements also contain a
    // `result` object, but it is control-plane metadata rather than trade data.
    // Only typed market-data messages carry the documented `data` payload.
    let root = value.get("data");
    let Some(root) = root else {
        return Ok(Vec::new());
    };
    let historical = value.get("type").and_then(Value::as_str) == Some("snapshot");
    let symbol = root.get("symbol");
    let trades_root = root.get("trades").unwrap_or(root);
    let trades = trades_root
        .as_array()
        .map_or_else(|| vec![trades_root], |values| values.iter().collect());
    trades
        .into_iter()
        .map(|trade| {
            require_pair(trade.get("symbol").or(symbol), pair, "bullish.symbol")?;
            let side_semantics = match trade.get("isTaker").and_then(Value::as_bool) {
                Some(true) => TradeSideSemantics::Taker,
                Some(false) => TradeSideSemantics::Maker,
                None => TradeSideSemantics::Unknown,
            };
            base_frame(
                source_id,
                pair,
                connection_id,
                receive_sequence,
                received_at,
                required_id(trade.get("tradeId"), "bullish.tradeId")?,
                optional_u64(trade.get("tradeId")),
                trade
                    .get("createdAtTimestamp")
                    .or_else(|| trade.get("timestamp"))
                    .and_then(value_i64)
                    .and_then(|millis| millis.checked_mul(1_000_000)),
                required(trade.get("price"), "bullish.price")?,
                required(trade.get("quantity"), "bullish.quantity")?,
                parse_side(trade.get("side")),
                side_semantics,
                historical,
            )
        })
        .collect()
}

fn decode_crypto_com(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    let Some(result) = value.get("result") else {
        return Ok(Vec::new());
    };
    if result.get("channel").and_then(Value::as_str) != Some("trade") {
        return Ok(Vec::new());
    }
    required_array(result.get("data"), "crypto_com.data")?
        .iter()
        .map(|trade| {
            require_pair(trade.get("i"), pair, "crypto_com.i")?;
            let time_ns = trade.get("tn").and_then(value_i64).or_else(|| {
                trade
                    .get("t")
                    .and_then(value_i64)
                    .and_then(|millis| millis.checked_mul(1_000_000))
            });
            base_frame(
                source_id,
                pair,
                connection_id,
                receive_sequence,
                received_at,
                required_id(trade.get("d"), "crypto_com.d")?,
                optional_u64(trade.get("d")),
                time_ns,
                required(trade.get("p"), "crypto_com.p")?,
                required(trade.get("q"), "crypto_com.q")?,
                parse_side(trade.get("s")),
                TradeSideSemantics::Taker,
                false,
            )
        })
        .collect()
}

fn decode_lmax(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    if !matches!(
        value
            .get("type")
            .or_else(|| value.get("channel"))
            .and_then(Value::as_str),
        Some("TICKER" | "ticker")
    ) {
        return Ok(Vec::new());
    }
    let data = value.get("data").unwrap_or(value);
    require_pair(
        data.get("instrument_id").or_else(|| data.get("instrument")),
        pair,
        "lmax.instrument",
    )?;
    let timestamp = match data.get("timestamp") {
        Some(Value::String(timestamp)) => parse_rfc3339_ns(timestamp)?,
        Some(timestamp) => normalize_epoch_ns(value_i64(timestamp).ok_or_else(|| {
            PublicTradeStreamError::Schema("lmax.timestamp is invalid".to_owned())
        })?)
        .ok_or_else(|| PublicTradeStreamError::Schema("lmax.timestamp overflows".to_owned()))?,
        None => {
            return Err(PublicTradeStreamError::Schema(
                "lmax.timestamp is missing".to_owned(),
            ));
        }
    };
    Ok(vec![base_frame(
        source_id,
        pair,
        connection_id,
        receive_sequence,
        received_at,
        required_id(
            data.get("trade_id")
                .or_else(|| data.get("tradeId"))
                .or_else(|| data.get("timestamp")),
            "lmax.trade_id",
        )?,
        optional_u64(data.get("trade_id").or_else(|| data.get("tradeId"))),
        Some(timestamp),
        required(
            data.get("last_price")
                .or_else(|| data.get("lastPrice"))
                .or_else(|| data.get("price")),
            "lmax.last_price",
        )?,
        required(
            data.get("last_quantity")
                .or_else(|| data.get("lastQuantity"))
                .or_else(|| data.get("quantity")),
            "lmax.last_quantity",
        )?,
        parse_side(data.get("last_direction").or_else(|| data.get("side"))),
        TradeSideSemantics::Unknown,
        false,
    )?])
}

fn decode_binance_us(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Vec<PublicTradeFrame>, PublicTradeStreamError> {
    if !matches!(
        value.get("e").and_then(Value::as_str),
        Some("trade" | "aggTrade")
    ) {
        return Ok(Vec::new());
    }
    require_pair(value.get("s"), pair, "binance_us.s")?;
    let maker_is_buyer = value.get("m").and_then(Value::as_bool);
    Ok(vec![base_frame(
        source_id,
        pair,
        connection_id,
        receive_sequence,
        received_at,
        required_id(
            value.get("t").or_else(|| value.get("a")),
            "binance_us.trade_id",
        )?,
        optional_u64(value.get("t").or_else(|| value.get("a"))),
        value
            .get("T")
            .and_then(value_i64)
            .and_then(|millis| millis.checked_mul(1_000_000)),
        required(value.get("p"), "binance_us.p")?,
        required(value.get("q"), "binance_us.q")?,
        maker_is_buyer.map(|maker_buy| {
            if maker_buy {
                ReportedTradeSide::Sell
            } else {
                ReportedTradeSide::Buy
            }
        }),
        TradeSideSemantics::Taker,
        false,
    )?])
}

fn exact_decimal(value: &Value, field: &str) -> Result<ExactDecimal, PublicTradeStreamError> {
    let text = value
        .as_str()
        .map_or_else(|| value.to_string(), ToOwned::to_owned);
    ExactDecimal::parse(&text)
        .map_err(|error| PublicTradeStreamError::Schema(format!("{field}: {error}")))
}

fn parse_rfc3339_ns(value: &str) -> Result<i64, PublicTradeStreamError> {
    DateTime::parse_from_rfc3339(value)
        .map_err(|error| PublicTradeStreamError::Schema(error.to_string()))?
        .timestamp_nanos_opt()
        .ok_or_else(|| PublicTradeStreamError::Schema("timestamp overflows nanoseconds".to_owned()))
}

fn normalize_epoch_ns(value: i64) -> Option<i64> {
    if value >= 1_000_000_000_000_000_000 {
        Some(value)
    } else if value >= 1_000_000_000_000_000 {
        value.checked_mul(1_000)
    } else if value >= 1_000_000_000_000 {
        value.checked_mul(1_000_000)
    } else {
        value.checked_mul(1_000_000_000)
    }
}

fn required<'a>(
    value: Option<&'a Value>,
    field: &str,
) -> Result<&'a Value, PublicTradeStreamError> {
    value.ok_or_else(|| PublicTradeStreamError::Schema(format!("{field} is missing")))
}

fn required_object<'a>(
    value: Option<&'a Value>,
    field: &str,
) -> Result<&'a Value, PublicTradeStreamError> {
    let value = required(value, field)?;
    value
        .is_object()
        .then_some(value)
        .ok_or_else(|| PublicTradeStreamError::Schema(format!("{field} is not an object")))
}

fn required_array<'a>(
    value: Option<&'a Value>,
    field: &str,
) -> Result<&'a [Value], PublicTradeStreamError> {
    required(value, field)?
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| PublicTradeStreamError::Schema(format!("{field} is not an array")))
}

fn required_id(value: Option<&Value>, field: &str) -> Result<String, PublicTradeStreamError> {
    let value = required(value, field)?;
    if let Some(text) = value.as_str() {
        if !text.trim().is_empty() {
            return Ok(text.to_owned());
        }
    } else if value.is_number() {
        return Ok(value.to_string());
    }
    Err(PublicTradeStreamError::Schema(format!(
        "{field} is not a nonempty string or number"
    )))
}

fn optional_u64(value: Option<&Value>) -> Option<u64> {
    value.and_then(|value| {
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    })
}

fn value_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|raw| i64::try_from(raw).ok()))
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn parse_side(value: Option<&Value>) -> Option<ReportedTradeSide> {
    match value
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("buy" | "b" | "bid") => Some(ReportedTradeSide::Buy),
        Some("sell" | "s" | "ask") => Some(ReportedTradeSide::Sell),
        _ => None,
    }
}

fn require_pair(
    value: Option<&Value>,
    expected: &str,
    field: &str,
) -> Result<(), PublicTradeStreamError> {
    let actual = required(value, field)?
        .as_str()
        .ok_or_else(|| PublicTradeStreamError::Schema(format!("{field} is not a string")))?;
    if actual.eq_ignore_ascii_case(expected) {
        Ok(())
    } else {
        Err(PublicTradeStreamError::Schema(format!(
            "{field} expected {expected}, got {actual}"
        )))
    }
}

fn materialize_subscription(
    protocol: PublicTradeProtocol,
    mut template: Value,
) -> Result<Value, PublicTradeStreamError> {
    if protocol == PublicTradeProtocol::CryptoCom {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| PublicTradeStreamError::Clock(error.to_string()))?
            .as_millis();
        template["nonce"] = Value::from(
            u64::try_from(millis)
                .map_err(|_| PublicTradeStreamError::Clock("millisecond overflow".to_owned()))?,
        );
    }
    Ok(template)
}

fn heartbeat_response(protocol: PublicTradeProtocol, payload: &[u8]) -> Option<Value> {
    let value: Value = serde_json::from_slice(payload).ok()?;
    (protocol == PublicTradeProtocol::CryptoCom
        && value.get("method").and_then(Value::as_str) == Some("public/heartbeat"))
    .then(|| {
        serde_json::json!({
            "id": value.get("id").cloned().unwrap_or(Value::from(-1)),
            "method": "public/respond-heartbeat"
        })
    })
}

impl From<TransportError> for PublicTradeStreamError {
    fn from(value: TransportError) -> Self {
        Self::Clock(value.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::num::{NonZeroU32, NonZeroU64};
    use std::sync::Mutex;

    use crate::recorder::JournalEnvelope;

    use super::*;

    #[derive(Default)]
    struct MemoryRecorder(Vec<JournalPayload>);

    impl CriticalRecorder for MemoryRecorder {
        fn append(
            &mut self,
            recorded_at: TimestampNs,
            payload: JournalPayload,
        ) -> Result<JournalEnvelope, RecorderError> {
            self.0.push(payload.clone());
            Ok(JournalEnvelope {
                journal_sequence: self.0.len() as u64 - 1,
                recorded_at,
                previous_hash: String::new(),
                payload_hash: String::new(),
                payload,
            })
        }
    }

    struct FixedClock(Mutex<VecDeque<TimestampNs>>);

    impl ReceiveClock for FixedClock {
        fn now(&self) -> Result<TimestampNs, TransportError> {
            let mut times = self
                .0
                .lock()
                .map_err(|_| TransportError::Clock("test clock was poisoned".to_owned()))?;
            if times.len() > 1 {
                return times
                    .pop_front()
                    .ok_or_else(|| TransportError::Clock("empty clock".to_owned()));
            }
            times
                .front()
                .copied()
                .ok_or_else(|| TransportError::Clock("empty clock".to_owned()))
        }
    }

    fn decode(protocol: PublicTradeProtocol, pair: &str, raw: &[u8]) -> PublicTradeFrame {
        decode_public_trades(
            protocol,
            "source",
            pair,
            "connection",
            7,
            TimestampNs::new(10).unwrap(),
            raw,
        )
        .unwrap()
        .remove(0)
    }

    #[test]
    fn documented_trade_shapes_preserve_exact_decimals_and_side_semantics() {
        let coinbase = decode(
            PublicTradeProtocol::Coinbase,
            "BTC-USD",
            br#"{"type":"match","trade_id":10,"sequence":20,"time":"2026-07-30T12:00:00.123456Z","product_id":"BTC-USD","price":"117001.12000000","size":"0.00001234","side":"sell"}"#,
        );
        assert_eq!(coinbase.price.mantissa, 11_700_112_000_000);
        assert_eq!(coinbase.price.scale, 8);
        assert_eq!(coinbase.quantity.mantissa, 1_234);
        assert_eq!(coinbase.quantity.scale, 8);
        assert_eq!(coinbase.side_semantics, TradeSideSemantics::Maker);

        let crypto = decode(
            PublicTradeProtocol::CryptoCom,
            "BTC_USD",
            br#"{"result":{"channel":"trade","data":[{"s":"SELL","p":"117000.10","q":"0.01","tn":"1785412800123456789","d":"99","i":"BTC_USD"}]}}"#,
        );
        assert_eq!(crypto.source_time_ns, Some(1_785_412_800_123_456_789));
        assert_eq!(crypto.reported_side, Some(ReportedTradeSide::Sell));

        let binance = decode(
            PublicTradeProtocol::BinanceUs,
            "BTCUSDT",
            br#"{"e":"trade","E":1785412800000,"s":"BTCUSDT","t":123,"p":"117000.10","q":"0.002","T":1785412800001,"m":true}"#,
        );
        assert_eq!(binance.reported_side, Some(ReportedTradeSide::Sell));
        assert_eq!(binance.side_semantics, TradeSideSemantics::Taker);

        let bitstamp = decode(
            PublicTradeProtocol::Bitstamp,
            "BTCUSD",
            br#"{"event":"trade","channel":"live_trades_btcusd","data":{"id":42,"microtimestamp":"1785412800123456","price":"117000.1","amount":"0.01","type":0}}"#,
        );
        assert_eq!(bitstamp.source_time_ns, Some(1_785_412_800_123_456_000));

        let gemini = decode(
            PublicTradeProtocol::Gemini,
            "BTCUSD",
            br#"{"E":1785412800123456789,"s":"BTCUSD","t":88,"p":"117000.1","q":"0.01","m":true}"#,
        );
        assert_eq!(gemini.source_time_ns, Some(1_785_412_800_123_456_789));
        assert_eq!(gemini.reported_side, Some(ReportedTradeSide::Sell));

        let bullish = decode(
            PublicTradeProtocol::Bullish,
            "BTCUSD",
            br#"{"type":"snapshot","data":{"symbol":"BTCUSD","trades":[{"tradeId":"77","price":"117000.1","quantity":"0.01","side":"BUY","isTaker":true,"createdAtTimestamp":1785412800123}]}}"#,
        );
        assert!(bullish.historical_snapshot);
        assert_eq!(bullish.side_semantics, TradeSideSemantics::Taker);

        let lmax = decode(
            PublicTradeProtocol::LmaxDigital,
            "btc-usd",
            br#"{"type":"TICKER","data":{"instrument_id":"btc-usd","timestamp":"2026-07-30T12:00:00.123456789Z","trade_id":"9","last_price":"117000.1","last_quantity":"0.01"}}"#,
        );
        assert_eq!(lmax.source_time_ns, Some(1_785_412_800_123_456_789));
    }

    #[test]
    fn reconnect_overlap_is_deduplicated_after_raw_recording() {
        #[derive(Default)]
        struct CountingHandler(usize);

        impl PublicTradeHandler for CountingHandler {
            type Error = NoPublicTradeHandlerError;

            fn on_trade(&mut self, _frame: &PublicTradeFrame) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
        }

        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::BinanceUs,
            websocket: url::Url::parse("wss://example.invalid/btcusdt@trade").unwrap(),
            subscription_messages: Vec::new(),
            pair: "BTCUSDT".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1).unwrap(),
            sequence_required: true,
            initial_snapshot_is_historical: false,
            coinbase_recovery_rest_url: None,
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "binance-us".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            CountingHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([TimestampNs::new(10).unwrap()]))),
        )
        .unwrap();
        let raw = br#"{"e":"trade","s":"BTCUSDT","t":123,"p":"117000.10","q":"0.002","T":1785412800001,"m":true}"#;
        assert_eq!(
            supervisor
                .process_wire_frame(WireEncoding::TextUtf8, raw)
                .unwrap()
                .len(),
            1
        );
        assert!(
            supervisor
                .process_wire_frame(WireEncoding::TextUtf8, raw)
                .unwrap()
                .is_empty()
        );
        assert_eq!(supervisor.recorder.0.len(), 2);
        assert_eq!(supervisor.handler.0, 1);
    }

    #[test]
    fn configured_first_message_snapshot_is_labeled_before_dedup() {
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::Paxos,
            websocket: url::Url::parse("wss://example.invalid/executiondata/BTCUSD").unwrap(),
            subscription_messages: Vec::new(),
            pair: "BTCUSD".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1_000_000_000).unwrap(),
            sequence_required: false,
            initial_snapshot_is_historical: true,
            coinbase_recovery_rest_url: None,
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "paxos".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            NoPublicTradeHandler,
            FixedClock(Mutex::new(VecDeque::from([TimestampNs::new(10).unwrap()]))),
        )
        .unwrap();
        let frames = supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"market":"BTCUSD","price":"117000.1","amount":"0.01","executed_at":"2026-07-30T12:00:00Z","match_number":9}"#,
            )
            .unwrap();
        assert!(frames[0].historical_snapshot);
    }

    #[derive(Default)]
    struct RecoveryHandler {
        statuses: Vec<bool>,
        trades: Vec<PublicTradeFrame>,
    }

    impl PublicTradeHandler for RecoveryHandler {
        type Error = NoPublicTradeHandlerError;

        fn on_recovery_status(
            &mut self,
            _source_id: &str,
            _connection_id: &str,
            complete: bool,
            _received_at: TimestampNs,
        ) -> Result<(), Self::Error> {
            self.statuses.push(complete);
            Ok(())
        }

        fn on_trade(&mut self, frame: &PublicTradeFrame) -> Result<(), Self::Error> {
            self.trades.push(frame.clone());
            Ok(())
        }
    }

    struct GateCheckingHandler {
        gate: FrameProcessingGate,
        status_observed_under_gate: bool,
    }

    impl PublicTradeHandler for GateCheckingHandler {
        type Error = NoPublicTradeHandlerError;

        fn on_trade(&mut self, _frame: &PublicTradeFrame) -> Result<(), Self::Error> {
            Ok(())
        }

        fn on_recovery_status(
            &mut self,
            _source_id: &str,
            _connection_id: &str,
            _complete: bool,
            _received_at: TimestampNs,
        ) -> Result<(), Self::Error> {
            self.status_observed_under_gate = self.gate.try_lock().is_err();
            Ok(())
        }
    }

    #[test]
    fn stale_recovery_status_is_delivered_under_the_global_processing_gate() {
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::BinanceUs,
            websocket: url::Url::parse("wss://example.invalid/btcusdt@trade").unwrap(),
            subscription_messages: Vec::new(),
            pair: "BTCUSDT".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1).unwrap(),
            sequence_required: true,
            initial_snapshot_is_historical: false,
            coinbase_recovery_rest_url: None,
        };
        let gate = crate::transport::frame_processing_gate();
        let mut supervisor = PublicTradeSupervisor::new(
            "binance-us".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            GateCheckingHandler {
                gate: Arc::clone(&gate),
                status_observed_under_gate: false,
            },
            FixedClock(Mutex::new(VecDeque::from([TimestampNs::new(10).unwrap()]))),
        )
        .unwrap()
        .with_processing_gate(gate);
        supervisor.last_transport_at_ns = Some(1);
        supervisor.recovery_complete = true;

        supervisor.check_transport_staleness().unwrap();

        assert!(supervisor.handler.status_observed_under_gate);
        assert!(!supervisor.recovery_complete);
    }

    #[test]
    fn recovery_status_requires_the_configured_number_of_valid_frames() {
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::BinanceUs,
            websocket: url::Url::parse("wss://example.invalid/btcusdt@trade").unwrap(),
            subscription_messages: Vec::new(),
            pair: "BTCUSDT".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(2).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1).unwrap(),
            sequence_required: true,
            initial_snapshot_is_historical: false,
            coinbase_recovery_rest_url: None,
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "binance-us".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            RecoveryHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([
                TimestampNs::new(1).unwrap(),
                TimestampNs::new(2).unwrap(),
                TimestampNs::new(3).unwrap(),
            ]))),
        )
        .unwrap();
        supervisor.notify_session_opened().unwrap();
        let raw_one = br#"{"e":"trade","s":"BTCUSDT","t":1,"p":"117000.10","q":"0.002","T":1785412800001,"m":true}"#;
        let raw_two = br#"{"e":"trade","s":"BTCUSDT","t":2,"p":"117000.20","q":"0.003","T":1785412800002,"m":false}"#;
        supervisor
            .process_wire_frame(WireEncoding::TextUtf8, raw_one)
            .unwrap();
        assert_eq!(supervisor.handler.statuses, vec![false]);
        supervisor
            .process_wire_frame(WireEncoding::TextUtf8, raw_two)
            .unwrap();
        assert_eq!(supervisor.handler.statuses, vec![false, true]);
    }

    #[test]
    fn nonsequential_protocol_accepts_realistic_batched_trade_id_gaps() {
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::CryptoCom,
            websocket: url::Url::parse("wss://example.invalid/exchange/v1/market").unwrap(),
            subscription_messages: vec![serde_json::json!({
                "id": 2,
                "method": "subscribe",
                "params": {"channels": ["trade.BTC_USD"]}
            })],
            pair: "BTC_USD".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1).unwrap(),
            sequence_required: false,
            initial_snapshot_is_historical: false,
            coinbase_recovery_rest_url: None,
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "crypto-com".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            RecoveryHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([
                TimestampNs::new(1).unwrap(),
                TimestampNs::new(2).unwrap(),
            ]))),
        )
        .unwrap();
        supervisor.notify_session_opened().unwrap();
        let frames = supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"result":{"channel":"trade","data":[{"s":"BUY","p":"117000.10","q":"0.01","tn":"1785412800123456789","d":"99","i":"BTC_USD"},{"s":"SELL","p":"117000.20","q":"0.02","tn":"1785412800123456790","d":"140","i":"BTC_USD"}]}}"#,
            )
            .unwrap();
        assert_eq!(
            frames
                .iter()
                .map(|frame| frame.trade_id.as_str())
                .collect::<Vec<_>>(),
            vec!["99", "140"]
        );
        assert_eq!(supervisor.handler.statuses, vec![false, true]);
    }

    #[test]
    fn bullish_snapshot_establishes_then_updates_a_checked_trade_id_frontier() {
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::Bullish,
            websocket: url::Url::parse("wss://example.invalid/trades").unwrap(),
            subscription_messages: vec![serde_json::json!({"method": "subscribe"})],
            pair: "BTCUSD".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1_000_000_000).unwrap(),
            sequence_required: true,
            initial_snapshot_is_historical: true,
            coinbase_recovery_rest_url: None,
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "bullish".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            RecoveryHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([
                TimestampNs::new(1).unwrap(),
                TimestampNs::new(2).unwrap(),
                TimestampNs::new(3).unwrap(),
                TimestampNs::new(4).unwrap(),
                TimestampNs::new(5).unwrap(),
            ]))),
        )
        .unwrap();
        assert!(
            supervisor
                .process_wire_frame(
                    WireEncoding::TextUtf8,
                    br#"{"id":"dms","jsonrpc":"2.0","result":{"responseCodeName":"OK","responseCode":"200","message":"Successfully subscribed (anonymousTrades BTCUSD)"}}"#,
                )
                .expect("Bullish subscription acknowledgement")
                .is_empty()
        );
        let snapshot = br#"{"type":"snapshot","data":{"symbol":"BTCUSD","trades":[{"tradeId":"101","isTaker":true,"price":"100","quantity":"1","side":"BUY","createdAtTimestamp":"1"},{"tradeId":"100","isTaker":true,"price":"99","quantity":"1","side":"SELL","createdAtTimestamp":"1"}]}}"#;
        let frames = supervisor
            .process_wire_frame(WireEncoding::TextUtf8, snapshot)
            .unwrap();
        assert_eq!(
            frames
                .iter()
                .map(|frame| frame.source_sequence)
                .collect::<Vec<_>>(),
            vec![Some(100), Some(101)]
        );
        assert!(frames.iter().all(|frame| frame.historical_snapshot));
        let update = br#"{"type":"update","data":{"symbol":"BTCUSD","trades":[{"tradeId":"102","isTaker":true,"price":"101","quantity":"1","side":"BUY","createdAtTimestamp":"2"}]}}"#;
        supervisor
            .process_wire_frame(WireEncoding::TextUtf8, update)
            .expect("contiguous Bullish update");
        assert_eq!(supervisor.last_source_sequence, Some(102));
        let malformed = br#"{"type":"update","data":{"symbol":"BTCUSD","trades":[{"tradeId":"not-numeric","isTaker":true,"price":"101","quantity":"1","side":"BUY","createdAtTimestamp":"3"}]}}"#;
        assert!(matches!(
            supervisor.process_wire_frame(WireEncoding::TextUtf8, malformed),
            Err(PublicTradeStreamError::Schema(_))
        ));
        supervisor.session_first_trade_pending = true;
        let update_first_after_reconnect = br#"{"type":"update","data":{"symbol":"BTCUSD","trades":[{"tradeId":"104","isTaker":true,"price":"102","quantity":"1","side":"BUY","createdAtTimestamp":"4"}]}}"#;
        assert!(matches!(
            supervisor.process_wire_frame(WireEncoding::TextUtf8, update_first_after_reconnect),
            Err(PublicTradeStreamError::SequenceGap {
                expected: 103,
                actual: 104
            })
        ));
    }

    #[test]
    fn coinbase_heartbeat_before_last_match_does_not_self_certify_or_mislabel_a_match() {
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::Coinbase,
            websocket: url::Url::parse("wss://example.invalid/trades").unwrap(),
            subscription_messages: vec![serde_json::json!({
                "type": "subscribe",
                "channels": ["matches", "heartbeat"]
            })],
            pair: "BTC-USD".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1_000_000_000).unwrap(),
            sequence_required: false,
            initial_snapshot_is_historical: true,
            coinbase_recovery_rest_url: Some(
                url::Url::parse("http://127.0.0.1/products/BTC-USD/trades").unwrap(),
            ),
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "coinbase".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            RecoveryHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([
                TimestampNs::new(1).unwrap(),
                TimestampNs::new(2).unwrap(),
                TimestampNs::new(3).unwrap(),
            ]))),
        )
        .unwrap();
        supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"heartbeat","sequence":1,"last_trade_id":10,"product_id":"BTC-USD","time":"2026-01-01T00:00:00Z"}"#,
            )
            .unwrap();
        let frames = supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"match","trade_id":11,"sequence":2,"product_id":"BTC-USD","size":"0.1","price":"100","side":"sell","time":"2026-01-01T00:00:01Z"}"#,
            )
            .unwrap();
        assert_eq!(frames.len(), 1);
        assert!(!frames[0].historical_snapshot);
        assert!(supervisor.handler.statuses.is_empty());
        assert!(!supervisor.coinbase_baseline_established);
    }

    #[test]
    fn coinbase_heartbeat_recovers_every_missing_trade_id_from_recorded_rest() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 2048];
            let read = stream.read(&mut request).unwrap();
            let request = String::from_utf8_lossy(&request[..read]);
            assert!(request.contains("GET /products/BTC-USD/trades?limit=1000 "));
            let body = r#"[{"trade_id":12,"price":"102","size":"0.2","side":"sell","time":"2026-01-01T00:00:02Z"},{"trade_id":11,"price":"101","size":"0.1","side":"buy","time":"2026-01-01T00:00:01Z"}]"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::Coinbase,
            websocket: url::Url::parse("wss://example.invalid/trades").unwrap(),
            subscription_messages: vec![serde_json::json!({
                "type": "subscribe",
                "channels": ["matches", "heartbeat"]
            })],
            pair: "BTC-USD".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1_000_000_000).unwrap(),
            sequence_required: false,
            initial_snapshot_is_historical: true,
            coinbase_recovery_rest_url: Some(
                url::Url::parse(&format!("http://{address}/products/BTC-USD/trades")).unwrap(),
            ),
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "coinbase".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            RecoveryHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([
                TimestampNs::new(1).unwrap(),
                TimestampNs::new(2).unwrap(),
            ]))),
        )
        .unwrap();
        supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"last_match","trade_id":10,"sequence":1,"product_id":"BTC-USD","size":"0.1","price":"100","side":"sell","time":"2026-01-01T00:00:00Z"}"#,
            )
            .unwrap();
        supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"match","trade_id":12,"sequence":2,"product_id":"BTC-USD","size":"0.2","price":"102","side":"sell","time":"2026-01-01T00:00:02Z"}"#,
            )
            .unwrap();
        let recovered = supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"heartbeat","sequence":3,"last_trade_id":12,"product_id":"BTC-USD","time":"2026-01-01T00:00:02Z"}"#,
            )
            .unwrap();
        server.join().unwrap();
        assert_eq!(
            recovered
                .iter()
                .map(|frame| frame.trade_id.as_str())
                .collect::<Vec<_>>(),
            vec!["11"]
        );
        assert!(recovered.iter().all(|frame| !frame.historical_snapshot));
        assert_eq!(supervisor.recorder.0.len(), 4);
        assert_eq!(supervisor.handler.statuses, vec![true]);
    }

    #[test]
    fn coinbase_reconnect_last_match_recovers_the_open_watermark_interval() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 2048];
            let read = stream.read(&mut request).unwrap();
            let request = String::from_utf8_lossy(&request[..read]);
            assert!(request.contains("GET /products/BTC-USD/trades?limit=1000 "));
            let body = r#"[{"trade_id":12,"price":"102","size":"0.2","side":"sell","time":"2026-01-01T00:00:02Z"},{"trade_id":11,"price":"101","size":"0.1","side":"buy","time":"2026-01-01T00:00:01Z"}]"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let config = PublicTradeAdapterConfig {
            protocol: PublicTradeProtocol::Coinbase,
            websocket: url::Url::parse("wss://example.invalid/trades").unwrap(),
            subscription_messages: vec![serde_json::json!({
                "type": "subscribe",
                "channels": ["matches", "heartbeat"]
            })],
            pair: "BTC-USD".to_owned(),
            maximum_frame_bytes: NonZeroU32::new(4096).unwrap(),
            reconnect_backoff_ns: NonZeroU64::new(1).unwrap(),
            recovery_valid_frames: NonZeroU32::new(1).unwrap(),
            maximum_transport_age_ns: NonZeroU64::new(1_000_000_000).unwrap(),
            sequence_required: false,
            initial_snapshot_is_historical: true,
            coinbase_recovery_rest_url: Some(
                url::Url::parse(&format!("http://{address}/products/BTC-USD/trades")).unwrap(),
            ),
        };
        let mut supervisor = PublicTradeSupervisor::new(
            "coinbase".to_owned(),
            "trades".to_owned(),
            config,
            MemoryRecorder::default(),
            RecoveryHandler::default(),
            FixedClock(Mutex::new(VecDeque::from([
                TimestampNs::new(1).unwrap(),
                TimestampNs::new(2).unwrap(),
            ]))),
        )
        .unwrap();
        supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"last_match","trade_id":10,"sequence":1,"product_id":"BTC-USD","size":"0.1","price":"100","side":"sell","time":"2026-01-01T00:00:00Z"}"#,
            )
            .unwrap();
        let reconnect = supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"last_match","trade_id":13,"sequence":2,"product_id":"BTC-USD","size":"0.3","price":"103","side":"buy","time":"2026-01-01T00:00:03Z"}"#,
            )
            .unwrap();
        server.join().unwrap();
        assert_eq!(
            reconnect
                .iter()
                .map(|frame| frame.trade_id.as_str())
                .collect::<Vec<_>>(),
            vec!["11", "12", "13"]
        );
        assert_eq!(supervisor.last_coinbase_trade_id, Some(13));
        assert!(reconnect[2].historical_snapshot);
        assert!(
            reconnect[..2]
                .iter()
                .all(|frame| !frame.historical_snapshot)
        );
    }
}
