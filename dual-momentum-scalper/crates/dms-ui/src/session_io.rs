//! Typed replay/shadow session input/output validation for the operator drawer.
//!
//! This module validates ordinary desktop paths and identity fields only.
//! It does **not** execute replay or shadow service orchestration. The service wires
//! the validated request to the service session API after branch integration.

use std::path::{Path, PathBuf};

use dms_domain::EngineMode;
use serde::{Deserialize, Serialize};

use crate::artifact::ArtifactReadinessPane;

/// Exact Tauri request boundary for the service session attach:
/// - `start_replay_session`
/// - `start_shadow_session`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionIoRequest {
    pub mode: EngineMode,
    pub runtime_config_path: PathBuf,
    pub math_config_path: PathBuf,
    /// Absolute path to the recorded input journal/recording (replay) or
    /// observation source descriptor (shadow local attach).
    pub input_path: PathBuf,
    /// New append-only critical journal. Existing non-empty data is refused.
    pub journal_path: PathBuf,
    /// New line-delimited decision artifact. Existing files are refused.
    pub decisions_path: PathBuf,
    pub market_ticker: String,
    pub series_ticker: String,
    pub market_end_epoch_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionIoFieldError {
    pub field: String,
    pub code: String,
    pub message: String,
}

/// Result of local validation. `accepted` never implies a running session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionIoValidation {
    pub accepted: bool,
    pub code: String,
    pub message: String,
    pub recovery_condition: String,
    pub field_errors: Vec<SessionIoFieldError>,
    /// Echo of the request when accepted; omitted/None when rejected at parse level.
    pub request: Option<SessionIoRequest>,
    /// Service-integration seam: always false in this branch.
    pub service_attached: bool,
    pub service_boundary: String,
}

impl SessionIoValidation {
    fn rejected(
        code: impl Into<String>,
        message: impl Into<String>,
        recovery: impl Into<String>,
        field_errors: Vec<SessionIoFieldError>,
    ) -> Self {
        Self {
            accepted: false,
            code: code.into(),
            message: message.into(),
            recovery_condition: recovery.into(),
            field_errors,
            request: None,
            service_attached: false,
            service_boundary: SERVICE_BOUNDARY_NOTE.to_owned(),
        }
    }

    fn accepted_local(request: SessionIoRequest) -> Self {
        Self {
            accepted: true,
            code: "SESSION_IO_VALID".to_owned(),
            message: "Replay/shadow input/output request is locally valid; no worker starts until the explicit RUN command.".to_owned(),
            recovery_condition: "Run the mode-specific service session, or edit and validate the paths again.".to_owned(),
            field_errors: Vec::new(),
            request: Some(request),
            service_attached: false,
            service_boundary: SERVICE_BOUNDARY_NOTE.to_owned(),
        }
    }

    /// Mark a locally accepted request as attached only after the service
    /// worker has actually been stored by the Rust desktop state.
    pub fn mark_service_attached(&mut self) {
        if self.accepted {
            self.service_attached = true;
            "SESSION_STARTED".clone_into(&mut self.code);
            "Replay/shadow service session started on the production coordinator path."
                .clone_into(&mut self.message);
            "Poll desktop_session until it reaches a terminal phase; STOP is bounded and never grants exchange authority."
                .clone_into(&mut self.recovery_condition);
        }
    }
}

pub const SERVICE_BOUNDARY_NOTE: &str = "\
Tauri validates with validate_session_io / prepare_session_request, then \
start_replay_session(SessionIoRequest) or start_shadow_session(SessionIoRequest) invokes the \
same dms-service coordinator path used by CLI. Non-live sessions publish status and never gain \
credential, feed, writer-lease, ARM/START, or exchange-write authority.";

/// Validate a replay/shadow session I/O request without executing the service.
pub fn validate_session_io(
    request: &SessionIoRequest,
    _artifact: Option<&ArtifactReadinessPane>,
) -> SessionIoValidation {
    let mut field_errors = Vec::new();

    match request.mode {
        EngineMode::Live => {
            return SessionIoValidation::rejected(
                "SESSION_MODE_INVALID",
                "Live mode must use CONNECT / PREFLIGHT and the live supervisor, not the replay/shadow I/O form.",
                "Select mode=replay or mode=shadow for this form, or use live CONNECT for exchange authority.",
                vec![SessionIoFieldError {
                    field: "mode".to_owned(),
                    code: "SESSION_MODE_INVALID".to_owned(),
                    message: "expected replay or shadow".to_owned(),
                }],
            );
        }
        EngineMode::Replay | EngineMode::Shadow => {}
    }

    push_abs_path(
        &mut field_errors,
        "runtime_config_path",
        &request.runtime_config_path,
        true,
    );
    push_abs_path(
        &mut field_errors,
        "math_config_path",
        &request.math_config_path,
        true,
    );
    push_abs_path(&mut field_errors, "input_path", &request.input_path, true);
    push_abs_path(
        &mut field_errors,
        "journal_path",
        &request.journal_path,
        false,
    );
    push_abs_path(
        &mut field_errors,
        "decisions_path",
        &request.decisions_path,
        false,
    );

    if request.market_ticker.trim().is_empty() {
        field_errors.push(SessionIoFieldError {
            field: "market_ticker".to_owned(),
            code: "SESSION_MARKET_REQUIRED".to_owned(),
            message: "market_ticker must not be empty".to_owned(),
        });
    }
    if request.series_ticker.trim().is_empty() {
        field_errors.push(SessionIoFieldError {
            field: "series_ticker".to_owned(),
            code: "SESSION_SERIES_REQUIRED".to_owned(),
            message: "series_ticker must not be empty".to_owned(),
        });
    }
    if request.market_end_epoch_ms <= 0 {
        field_errors.push(SessionIoFieldError {
            field: "market_end_epoch_ms".to_owned(),
            code: "SESSION_MARKET_END_INVALID".to_owned(),
            message: "market_end_epoch_ms must be a positive epoch millisecond".to_owned(),
        });
    }

    if request.input_path == request.journal_path
        || request.input_path == request.decisions_path
        || request.journal_path == request.decisions_path
    {
        field_errors.push(SessionIoFieldError {
            field: "journal_path/decisions_path".to_owned(),
            code: "SESSION_IO_PATH_COLLISION".to_owned(),
            message: "input, journal, and decision paths must all differ".to_owned(),
        });
    }

    if !field_errors.is_empty() {
        let code = field_errors[0].code.clone();
        return SessionIoValidation::rejected(
            code,
            "Replay/shadow session I/O request failed local validation.",
            "Correct the listed field errors. No service session was started.",
            field_errors,
        );
    }

    SessionIoValidation::accepted_local(request.clone())
}

/// Prepare a session request: validation succeeds but no worker starts until the
/// explicit mode-specific start command is invoked.
pub fn prepare_session_request(
    request: &SessionIoRequest,
    artifact: Option<&ArtifactReadinessPane>,
) -> SessionIoValidation {
    let mut validation = validate_session_io(request, artifact);
    if validation.accepted {
        "SESSION_PREPARED".clone_into(&mut validation.code);
        "Request is locally valid and ready for the explicit RUN REPLAY / RUN SHADOW command."
            .clone_into(&mut validation.message);
        "Start the mode-specific service session; no exchange authority will be granted."
            .clone_into(&mut validation.recovery_condition);
    }
    validation
}

fn push_abs_path(
    errors: &mut Vec<SessionIoFieldError>,
    field: &str,
    path: &Path,
    must_exist: bool,
) {
    if path.as_os_str().is_empty() {
        errors.push(SessionIoFieldError {
            field: field.to_owned(),
            code: format!("SESSION_{}_EMPTY", field.to_ascii_uppercase()),
            message: format!("{field} must not be empty"),
        });
        return;
    }
    if !path.is_absolute() {
        errors.push(SessionIoFieldError {
            field: field.to_owned(),
            code: format!("SESSION_{}_NOT_ABSOLUTE", field.to_ascii_uppercase()),
            message: format!("{field} must be an absolute local path"),
        });
        return;
    }
    if must_exist && !path.exists() {
        errors.push(SessionIoFieldError {
            field: field.to_owned(),
            code: format!("SESSION_{}_NOT_FOUND", field.to_ascii_uppercase()),
            message: format!("{field} does not exist: {}", path.display()),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_mode_is_rejected_for_session_io_form() {
        let request = SessionIoRequest {
            mode: EngineMode::Live,
            runtime_config_path: PathBuf::from("C:\\cfg\\runtime.json"),
            math_config_path: PathBuf::from("C:\\cfg\\math.json"),
            input_path: PathBuf::from("C:\\data\\in.jsonl"),
            journal_path: PathBuf::from("C:\\data\\journal"),
            decisions_path: PathBuf::from("C:\\data\\decisions.jsonl"),
            market_ticker: "KXBTC".to_owned(),
            series_ticker: "KXBTC".to_owned(),
            market_end_epoch_ms: 1,
        };
        let result = validate_session_io(&request, None);
        assert!(!result.accepted);
        assert_eq!(result.code, "SESSION_MODE_INVALID");
        assert!(!result.service_attached);
    }

    #[test]
    fn relative_paths_and_missing_input_are_specific() {
        let request = SessionIoRequest {
            mode: EngineMode::Replay,
            runtime_config_path: PathBuf::from("relative/runtime.json"),
            math_config_path: PathBuf::from("relative/math.json"),
            input_path: PathBuf::from("relative/in.jsonl"),
            journal_path: PathBuf::from("relative/journal"),
            decisions_path: PathBuf::from("relative/decisions.jsonl"),
            market_ticker: "KXBTC".to_owned(),
            series_ticker: "KXBTC".to_owned(),
            market_end_epoch_ms: 1,
        };
        let result = validate_session_io(&request, None);
        assert!(!result.accepted);
        assert!(
            result
                .field_errors
                .iter()
                .any(|e| e.code.contains("NOT_ABSOLUTE"))
        );
    }

    #[test]
    fn prepare_never_attaches_service() {
        // Even a structurally plausible request remains non-attached.
        let existing = std::env::current_exe().expect("test executable");
        let output_root = std::env::temp_dir();
        let request = SessionIoRequest {
            mode: EngineMode::Shadow,
            runtime_config_path: existing.clone(),
            math_config_path: existing.clone(),
            input_path: existing,
            journal_path: output_root.join("dms-ui-session-journal"),
            decisions_path: output_root.join("dms-ui-session-decisions.jsonl"),
            market_ticker: "KXBTC".to_owned(),
            series_ticker: "KXBTC".to_owned(),
            market_end_epoch_ms: 1_700_000_000_000,
        };
        let result = prepare_session_request(&request, None);
        assert!(!result.service_attached);
        assert!(result.accepted);
        assert_eq!(result.code, "SESSION_PREPARED");
    }
}
