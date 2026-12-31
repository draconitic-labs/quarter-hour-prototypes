//! Raw-first, independently supervised public WebSocket transport.
//!
//! Construction is inert. A caller must explicitly invoke [`SourceSupervisor::run_once`],
//! which is reserved for the live service after lifecycle entitlement. Each text or binary
//! frame is durably recorded byte-for-byte before decoding or book mutation.

use std::io;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use dms_domain::{LaneHealth, LaneKind, TimestampNs};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket, connect};
use url::Url;

use crate::adapters::{
    AdapterError, ConstituentBook, ConstituentBookFrame, LaneHealthTracker, VenueProtocol,
    decode_constituent_frame,
};
use crate::config::{BookUpdateMode, VenueAdapterConfig};
use crate::recorder::{
    CriticalRecorder, JournalPayload, OversizedRawFrameRecord, RawFrameRecord, RecorderError,
    WireEncoding,
};

const READ_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceIdentity {
    pub source_id: String,
    pub connection_id: String,
    pub protocol: VenueProtocol,
    pub pair: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunDisposition {
    Stopped,
    RemoteClosed,
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("source identity field {0} must not be empty")]
    EmptyIdentity(&'static str),
    #[error("source endpoint must be an absolute wss URL")]
    InsecureEndpoint,
    #[error("source transport configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("source subscription JSON failed: {0}")]
    SubscriptionJson(#[from] serde_json::Error),
    #[error("websocket transport failed: {0}")]
    WebSocket(#[from] tungstenite::Error),
    #[error("critical raw-frame recording failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("source frame exceeds configured maximum: {actual} > {maximum} bytes")]
    FrameTooLarge { actual: usize, maximum: usize },
    #[error("source frame decode or book validation failed: {0}")]
    Adapter(#[from] AdapterError),
    #[error("normalized frame handler failed: {0}")]
    Handler(String),
    #[error("receive clock failed: {0}")]
    Clock(String),
}

pub trait ReceiveClock: Send + Sync {
    fn now(&self) -> Result<TimestampNs, TransportError>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemReceiveClock;

impl ReceiveClock for SystemReceiveClock {
    fn now(&self) -> Result<TimestampNs, TransportError> {
        let elapsed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| TransportError::Clock(error.to_string()))?;
        let nanoseconds = i64::try_from(elapsed.as_nanos())
            .map_err(|_| TransportError::Clock("wall-clock nanoseconds overflow i64".to_owned()))?;
        TimestampNs::new(nanoseconds).map_err(|error| TransportError::Clock(error.to_string()))
    }
}

/// One process-wide gate shared by every decision-relevant transport.
///
/// A WebSocket thread holds this gate from the instant it assigns receive time
/// through raw journaling, decoding, and normalized handler delivery. That
/// makes the application receive order observable and prevents a later,
/// faster-to-decode frame from overtaking an earlier frame at the assembler.
pub type FrameProcessingGate = Arc<Mutex<()>>;

#[must_use]
pub fn frame_processing_gate() -> FrameProcessingGate {
    Arc::new(Mutex::new(()))
}

pub trait NormalizedFrameHandler {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_frame(
        &mut self,
        frame: &ConstituentBookFrame,
        health: &LaneHealth,
    ) -> Result<(), Self::Error>;
}

#[derive(Debug, Error)]
pub enum NoFrameHandlerError {}

#[derive(Debug, Default)]
pub struct NoFrameHandler;

impl NormalizedFrameHandler for NoFrameHandler {
    type Error = NoFrameHandlerError;

    fn on_frame(
        &mut self,
        _frame: &ConstituentBookFrame,
        _health: &LaneHealth,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub struct SourceSupervisor<R, H, C = SystemReceiveClock> {
    identity: SourceIdentity,
    endpoint: Url,
    subscriptions: Vec<serde_json::Value>,
    sequence_required: bool,
    checksum_required: bool,
    update_mode: BookUpdateMode,
    maximum_frame_bytes: usize,
    recorder: R,
    handler: H,
    clock: C,
    receive_sequence: u64,
    session_number: u64,
    active_connection_id: String,
    book: ConstituentBook,
    health: LaneHealthTracker,
    processing_gate: Option<FrameProcessingGate>,
}

impl<R, H> SourceSupervisor<R, H, SystemReceiveClock>
where
    R: CriticalRecorder,
    H: NormalizedFrameHandler,
{
    pub fn from_config(
        identity: SourceIdentity,
        config: &VenueAdapterConfig,
        recorder: R,
        handler: H,
        now: TimestampNs,
    ) -> Result<Self, TransportError> {
        Self::new(
            identity,
            config.websocket.clone(),
            config.subscription_messages.clone(),
            config.sequence_required,
            config.checksum_required,
            config.update_mode,
            usize::try_from(config.maximum_frame_bytes.get())
                .expect("u32 frame limit always fits usize"),
            u64::from(config.recovery_valid_frames.get()),
            recorder,
            handler,
            SystemReceiveClock,
            now,
        )
    }
}

impl<R, H, C> SourceSupervisor<R, H, C>
where
    R: CriticalRecorder,
    H: NormalizedFrameHandler,
    C: ReceiveClock,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        identity: SourceIdentity,
        endpoint: Url,
        subscriptions: Vec<serde_json::Value>,
        sequence_required: bool,
        checksum_required: bool,
        update_mode: BookUpdateMode,
        maximum_frame_bytes: usize,
        recovery_valid_frames: u64,
        recorder: R,
        handler: H,
        clock: C,
        now: TimestampNs,
    ) -> Result<Self, TransportError> {
        validate_identity(&identity)?;
        if endpoint.scheme() != "wss" || endpoint.host_str().is_none() {
            return Err(TransportError::InsecureEndpoint);
        }
        if (subscriptions.is_empty() && identity.protocol != VenueProtocol::Paxos)
            || maximum_frame_bytes == 0
        {
            return Err(TransportError::InvalidConfig(
                "subscriptions (except path-subscribed Paxos) and maximum frame bytes must be nonzero",
            ));
        }
        let active_connection_id = identity.connection_id.clone();
        Ok(Self {
            book: ConstituentBook::new(identity.protocol, identity.pair.clone()),
            health: LaneHealthTracker::new(
                LaneKind::ConstituentVenue,
                identity.source_id.clone(),
                recovery_valid_frames,
                now,
            ),
            identity,
            endpoint,
            subscriptions,
            sequence_required,
            checksum_required,
            update_mode,
            maximum_frame_bytes,
            recorder,
            handler,
            clock,
            receive_sequence: 0,
            session_number: 0,
            active_connection_id,
            processing_gate: None,
        })
    }

    #[must_use]
    pub fn with_processing_gate(mut self, gate: FrameProcessingGate) -> Self {
        self.processing_gate = Some(gate);
        self
    }

    /// Opens one upstream session and consumes it until stop or remote close.
    ///
    /// Reconnection timing belongs to the service supervisor so each source keeps an
    /// independent failure/recovery loop and connection-local sequence space.
    pub fn run_once(&mut self, stop: &Arc<AtomicBool>) -> Result<RunDisposition, TransportError> {
        self.session_number = self.session_number.saturating_add(1);
        self.active_connection_id =
            format!("{}#{}", self.identity.connection_id, self.session_number);
        self.book.invalidate_for_reconnect();
        let (mut socket, _) = connect(self.endpoint.as_str())?;
        set_read_timeout(&mut socket, READ_POLL_INTERVAL)?;
        for subscription in &self.subscriptions {
            let subscription =
                materialize_subscription(self.identity.protocol, subscription.clone())?;
            socket.send(Message::Text(serde_json::to_string(&subscription)?.into()))?;
        }
        while !stop.load(Ordering::Acquire) {
            let message = match socket.read() {
                Ok(message) => Some(message),
                Err(error) if is_read_poll_timeout(&error) => None,
                Err(error) => return Err(error.into()),
            };
            let Some(message) = message else {
                continue;
            };
            match message {
                Message::Text(payload) => {
                    self.process_wire_frame(WireEncoding::TextUtf8, payload.as_bytes())?;
                    match constituent_control_action(self.identity.protocol, payload.as_bytes()) {
                        Some(ConstituentControlAction::Send(response)) => {
                            socket.send(Message::Text(response.to_string().into()))?;
                        }
                        Some(ConstituentControlAction::Reconnect) => {
                            return Ok(RunDisposition::RemoteClosed);
                        }
                        None => {}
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

    pub fn process_wire_frame(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<Option<ConstituentBookFrame>, TransportError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    TransportError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        self.process_wire_frame_ordered(encoding, payload)
    }

    /// Fail the connection-local recovery gate after any transport termination.
    ///
    /// Service supervisors call this immediately when `run_once` returns for a
    /// reason other than the process-wide stop. The next snapshot therefore
    /// rebuilds the book but cannot publish as Healthy until the configured
    /// consecutive-frame recovery count is satisfied again.
    pub fn observe_transport_failure(&mut self, at: TimestampNs, reason: impl Into<String>) {
        self.book.invalidate_for_reconnect();
        self.health.observe_failure(at, reason);
    }

    #[allow(clippy::too_many_lines)]
    fn process_wire_frame_ordered(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<Option<ConstituentBookFrame>, TransportError> {
        let received_at = self.clock.now()?;
        let receive_sequence = self.receive_sequence;
        if payload.len() > self.maximum_frame_bytes {
            self.recorder.append(
                received_at,
                JournalPayload::OversizedRawFrame(OversizedRawFrameRecord {
                    source_id: self.identity.source_id.clone(),
                    connection_id: self.active_connection_id.clone(),
                    receive_sequence,
                    received_at,
                    wire_encoding: encoding,
                    payload_bytes: payload.len(),
                    payload_sha256: format!("{:x}", Sha256::digest(payload)),
                }),
            )?;
            self.receive_sequence = self.receive_sequence.saturating_add(1);
            self.health.observe_failure(
                received_at,
                format!(
                    "frame size {} exceeded {}",
                    payload.len(),
                    self.maximum_frame_bytes
                ),
            );
            return Err(TransportError::FrameTooLarge {
                actual: payload.len(),
                maximum: self.maximum_frame_bytes,
            });
        }
        self.recorder.append(
            received_at,
            JournalPayload::RawFrame(RawFrameRecord {
                source_id: self.identity.source_id.clone(),
                connection_id: self.active_connection_id.clone(),
                receive_sequence,
                received_at,
                wire_encoding: encoding,
                payload_base64: BASE64.encode(payload),
            }),
        )?;
        self.receive_sequence = self.receive_sequence.saturating_add(1);
        let decoded = decode_constituent_frame(
            self.identity.protocol,
            &self.identity.source_id,
            &self.identity.pair,
            &self.active_connection_id,
            receive_sequence,
            received_at,
            payload,
        );
        let mut frame = match decoded {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(None),
            Err(error) => {
                self.health.observe_failure(received_at, error.to_string());
                self.recorder.append(
                    received_at,
                    JournalPayload::HealthChange(serde_json::json!({
                        "source_id": self.identity.source_id,
                        "connection_id": self.active_connection_id,
                        "source_receive_sequence": receive_sequence,
                        "status": "degraded",
                        "reason": error.to_string()
                    })),
                )?;
                return Err(error.into());
            }
        };
        if self.update_mode == BookUpdateMode::SnapshotEachMessage {
            frame.snapshot = true;
        }
        if self.checksum_required && frame.checksum.is_none() {
            let error = AdapterError::Missing("source checksum");
            self.health.observe_failure(received_at, error.to_string());
            self.recorder.append(
                received_at,
                JournalPayload::HealthChange(serde_json::json!({
                    "source_id": self.identity.source_id,
                    "connection_id": self.active_connection_id,
                    "source_receive_sequence": receive_sequence,
                    "status": "degraded",
                    "reason": error.to_string()
                })),
            )?;
            return Err(error.into());
        }
        if let Err(error) = self.book.apply(&frame, self.sequence_required) {
            self.health.observe_failure(received_at, error.to_string());
            self.recorder.append(
                received_at,
                JournalPayload::HealthChange(serde_json::json!({
                    "source_id": self.identity.source_id,
                    "connection_id": self.active_connection_id,
                    "source_receive_sequence": receive_sequence,
                    "status": "degraded",
                    "reason": error.to_string()
                })),
            )?;
            return Err(error.into());
        }
        self.health.observe_success(received_at, 0.0);
        let health = self.health.snapshot(received_at);
        if let Err(error) = self.handler.on_frame(&frame, &health) {
            self.health.observe_failure(received_at, error.to_string());
            return Err(TransportError::Handler(error.to_string()));
        }
        Ok(Some(frame))
    }

    #[must_use]
    pub fn lane_health(&self, now: TimestampNs) -> LaneHealth {
        self.health.snapshot(now)
    }

    #[must_use]
    pub fn book(&self) -> &ConstituentBook {
        &self.book
    }
}

fn set_read_timeout(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    timeout: Duration,
) -> Result<(), TransportError> {
    let result = match socket.get_mut() {
        MaybeTlsStream::Plain(stream) => stream.set_read_timeout(Some(timeout)),
        MaybeTlsStream::Rustls(stream) => stream.sock.set_read_timeout(Some(timeout)),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported transport TLS stream",
        )),
    };
    result.map_err(|error| TransportError::WebSocket(tungstenite::Error::Io(error)))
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

enum ConstituentControlAction {
    Send(serde_json::Value),
    Reconnect,
}

fn materialize_subscription(
    protocol: VenueProtocol,
    mut template: serde_json::Value,
) -> Result<serde_json::Value, TransportError> {
    if protocol == VenueProtocol::CryptoCom {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| TransportError::Clock(error.to_string()))?;
        let millis = u64::try_from(elapsed.as_millis()).map_err(|_| {
            TransportError::Clock("wall-clock milliseconds overflow u64".to_owned())
        })?;
        template["nonce"] = serde_json::Value::from(millis);
    }
    Ok(template)
}

fn constituent_control_action(
    protocol: VenueProtocol,
    payload: &[u8],
) -> Option<ConstituentControlAction> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    match protocol {
        VenueProtocol::CryptoCom
            if value.get("method").and_then(serde_json::Value::as_str)
                == Some("public/heartbeat") =>
        {
            Some(ConstituentControlAction::Send(serde_json::json!({
                "id": value.get("id").cloned().unwrap_or(serde_json::Value::from(-1)),
                "method": "public/respond-heartbeat"
            })))
        }
        VenueProtocol::Bitstamp
            if value.get("event").and_then(serde_json::Value::as_str)
                == Some("bts:request_reconnect") =>
        {
            Some(ConstituentControlAction::Reconnect)
        }
        _ => None,
    }
}

fn validate_identity(identity: &SourceIdentity) -> Result<(), TransportError> {
    for (name, value) in [
        ("source_id", identity.source_id.as_str()),
        ("connection_id", identity.connection_id.as_str()),
        ("pair", identity.pair.as_str()),
    ] {
        if value.trim().is_empty() {
            return Err(TransportError::EmptyIdentity(name));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use crate::recorder::JournalEnvelope;

    use super::*;

    #[derive(Debug)]
    struct FixedClock {
        values: VecDeque<TimestampNs>,
    }

    impl ReceiveClock for FixedClock {
        fn now(&self) -> Result<TimestampNs, TransportError> {
            self.values
                .front()
                .copied()
                .ok_or_else(|| TransportError::Clock("fixed clock exhausted".to_owned()))
        }
    }

    #[derive(Debug, Default)]
    struct MemoryRecorder {
        records: Vec<JournalPayload>,
    }

    impl CriticalRecorder for MemoryRecorder {
        fn append(
            &mut self,
            recorded_at: TimestampNs,
            payload: JournalPayload,
        ) -> Result<JournalEnvelope, RecorderError> {
            self.records.push(payload.clone());
            Ok(JournalEnvelope {
                journal_sequence: self.records.len() as u64 - 1,
                recorded_at,
                previous_hash: String::new(),
                payload_hash: String::new(),
                payload,
            })
        }
    }

    fn supervisor() -> SourceSupervisor<MemoryRecorder, NoFrameHandler, FixedClock> {
        SourceSupervisor::new(
            SourceIdentity {
                source_id: "coinbase".to_owned(),
                connection_id: "primary".to_owned(),
                protocol: VenueProtocol::Coinbase,
                pair: "BTC-USD".to_owned(),
            },
            Url::parse("wss://example.invalid/feed").unwrap(),
            vec![serde_json::json!({"type": "subscribe"})],
            false,
            false,
            BookUpdateMode::SnapshotThenDelta,
            4_096,
            1,
            MemoryRecorder::default(),
            NoFrameHandler,
            FixedClock {
                values: VecDeque::from([TimestampNs::new(10).unwrap()]),
            },
            TimestampNs::new(1).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn raw_bytes_are_recorded_before_normalization() {
        let mut supervisor = supervisor();
        let raw = br#"{"type":"snapshot","bids":[["100.1","2"]],"asks":[["100.2","3"]]}"#;
        let frame = supervisor
            .process_wire_frame(WireEncoding::TextUtf8, raw)
            .unwrap()
            .unwrap();
        assert!(frame.snapshot);
        let JournalPayload::RawFrame(record) = &supervisor.recorder.records[0] else {
            panic!("first record must be a raw frame");
        };
        assert_eq!(BASE64.decode(&record.payload_base64).unwrap(), raw);
    }

    #[test]
    fn invalid_frame_is_still_preserved_and_excludes_only_its_lane() {
        let mut supervisor = supervisor();
        let raw = br#"{"type":"snapshot","bids":[],"asks":[]}"#;
        assert!(
            supervisor
                .process_wire_frame(WireEncoding::TextUtf8, raw)
                .is_err()
        );
        assert_eq!(supervisor.recorder.records.len(), 2);
        assert!(matches!(
            supervisor.recorder.records[0],
            JournalPayload::RawFrame(_)
        ));
        assert!(matches!(
            supervisor.recorder.records[1],
            JournalPayload::HealthChange(_)
        ));
        assert_eq!(
            supervisor.lane_health(TimestampNs::new(10).unwrap()).status,
            dms_domain::HealthStatus::Excluded
        );
    }

    #[test]
    fn oversized_frame_records_bounded_identity_before_rejection() {
        let mut supervisor = supervisor();
        supervisor.maximum_frame_bytes = 3;
        let raw = b"four";
        let error = supervisor
            .process_wire_frame(WireEncoding::Binary, raw)
            .unwrap_err();
        assert!(matches!(
            error,
            TransportError::FrameTooLarge {
                actual: 4,
                maximum: 3
            }
        ));
        let JournalPayload::OversizedRawFrame(record) = &supervisor.recorder.records[0] else {
            panic!("first record must preserve oversized-frame identity");
        };
        assert_eq!(record.payload_bytes, raw.len());
        assert_eq!(record.payload_sha256, format!("{:x}", Sha256::digest(raw)));
        assert_eq!(supervisor.receive_sequence, 1);
    }

    #[test]
    fn handler_ingests_recovery_frames_and_marks_health_transition() {
        #[derive(Clone, Default)]
        struct CountingHandler(Arc<std::sync::Mutex<Vec<(bool, dms_domain::HealthStatus)>>>);

        impl NormalizedFrameHandler for CountingHandler {
            type Error = NoFrameHandlerError;

            fn on_frame(
                &mut self,
                frame: &ConstituentBookFrame,
                health: &LaneHealth,
            ) -> Result<(), Self::Error> {
                self.0.lock().unwrap().push((frame.snapshot, health.status));
                Ok(())
            }
        }

        let count = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut supervisor = SourceSupervisor::new(
            SourceIdentity {
                source_id: "coinbase".to_owned(),
                connection_id: "primary".to_owned(),
                protocol: VenueProtocol::Coinbase,
                pair: "BTC-USD".to_owned(),
            },
            Url::parse("wss://example.invalid/feed").unwrap(),
            vec![serde_json::json!({"type": "subscribe"})],
            false,
            false,
            BookUpdateMode::SnapshotThenDelta,
            4_096,
            3,
            MemoryRecorder::default(),
            CountingHandler(Arc::clone(&count)),
            FixedClock {
                values: VecDeque::from([
                    TimestampNs::new(10).unwrap(),
                    TimestampNs::new(11).unwrap(),
                    TimestampNs::new(12).unwrap(),
                    TimestampNs::new(14).unwrap(),
                ]),
            },
            TimestampNs::new(1).unwrap(),
        )
        .unwrap();
        let frames = [
            r#"{"type":"snapshot","sequence":0,"product_id":"BTC-USD","bids":[["100.1","2"]],"asks":[["100.2","3"]]}"#,
            r#"{"type":"l2update","sequence":1,"product_id":"BTC-USD","changes":[["buy","100.1","2.1"]]}"#,
            r#"{"type":"l2update","sequence":2,"product_id":"BTC-USD","changes":[["sell","100.2","3.1"]]}"#,
        ];
        for raw in frames {
            supervisor
                .process_wire_frame(WireEncoding::TextUtf8, raw.as_bytes())
                .unwrap();
        }
        assert_eq!(
            *count.lock().unwrap(),
            vec![
                (true, dms_domain::HealthStatus::Recovering),
                (false, dms_domain::HealthStatus::Recovering),
                (false, dms_domain::HealthStatus::Healthy)
            ]
        );
        assert_eq!(
            supervisor.lane_health(TimestampNs::new(12).unwrap()).status,
            dms_domain::HealthStatus::Healthy
        );
        supervisor
            .observe_transport_failure(TimestampNs::new(13).unwrap(), "remote WebSocket closed");
        assert_eq!(
            supervisor.lane_health(TimestampNs::new(13).unwrap()).status,
            dms_domain::HealthStatus::Excluded
        );
        supervisor
            .process_wire_frame(
                WireEncoding::TextUtf8,
                br#"{"type":"snapshot","sequence":10,"product_id":"BTC-USD","bids":[["100.1","2"]],"asks":[["100.2","3"]]}"#,
            )
            .unwrap();
        assert_eq!(
            count.lock().unwrap().last(),
            Some(&(true, dms_domain::HealthStatus::Recovering))
        );
    }

    #[test]
    fn crypto_com_heartbeat_response_preserves_request_identity() {
        let Some(ConstituentControlAction::Send(response)) = constituent_control_action(
            VenueProtocol::CryptoCom,
            br#"{"id":42,"method":"public/heartbeat","code":0}"#,
        ) else {
            panic!("heartbeat response");
        };
        assert_eq!(response["id"], 42);
        assert_eq!(response["method"], "public/respond-heartbeat");
    }

    #[test]
    fn crypto_com_subscription_nonce_is_generated_at_connection_time() {
        let template = serde_json::json!({
            "id": 1,
            "method": "subscribe",
            "params": {"channels": ["book.BTC_USD.10"]},
            "nonce": 0
        });
        let materialized =
            materialize_subscription(VenueProtocol::CryptoCom, template.clone()).unwrap();
        assert_ne!(materialized["nonce"], template["nonce"]);
        assert!(
            materialized["nonce"]
                .as_u64()
                .is_some_and(|nonce| nonce > 0)
        );

        let unchanged = materialize_subscription(VenueProtocol::Gemini, template.clone()).unwrap();
        assert_eq!(unchanged, template);
    }

    #[test]
    fn paxos_path_subscription_requires_no_application_message() {
        let supervisor = SourceSupervisor::new(
            SourceIdentity {
                source_id: "paxos-itbit".to_owned(),
                connection_id: "primary".to_owned(),
                protocol: VenueProtocol::Paxos,
                pair: "BTCUSD".to_owned(),
            },
            Url::parse("wss://ws.paxos.com/marketdata/BTCUSD").unwrap(),
            Vec::new(),
            false,
            false,
            BookUpdateMode::SnapshotThenDelta,
            4_096,
            1,
            MemoryRecorder::default(),
            NoFrameHandler,
            FixedClock {
                values: VecDeque::from([TimestampNs::new(10).unwrap()]),
            },
            TimestampNs::new(1).unwrap(),
        );
        assert!(supervisor.is_ok());
    }
}
