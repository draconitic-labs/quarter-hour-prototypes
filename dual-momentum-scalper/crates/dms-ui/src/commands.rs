//! Bounded operator commands accepted by the desktop shell.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Stable IPC command names exposed to the webview.
pub const BOUNDED_COMMANDS: &[&str] = &[
    "get_snapshot",
    "save_operator_profile",
    "connect",
    "inspect_math_artifact",
    "validate_session_io",
    "prepare_session_request",
    "start_replay_session",
    "start_shadow_session",
    "arm",
    "start",
    "stop",
    "engage_kill",
    "request_recovery",
    "export_evidence",
    "set_accent_color",
    "quit_app",
];

/// Exact kill confirmation string required by the presentation shell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KillConfirmation;

impl KillConfirmation {
    pub const EXPECTED: &'static str = "ENGAGE KILL";
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum BoundedCommand {
    Arm { acknowledgement: String },
    Start { acknowledgement: String },
    Stop,
    EngageKill { confirmation: String },
    RequestRecovery { code: String },
    ExportEvidence,
    SetAccentColor { accent: String },
    QuitApp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub accepted: bool,
    pub code: String,
    pub message: String,
    pub measured_value: Option<String>,
    pub threshold_or_margin: Option<String>,
    pub recovery_condition: String,
}

impl CommandResult {
    pub fn accepted(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            accepted: true,
            code: code.into(),
            message: message.into(),
            measured_value: None,
            threshold_or_margin: None,
            recovery_condition: "none".into(),
        }
    }

    pub fn declined(
        code: impl Into<String>,
        message: impl Into<String>,
        recovery_condition: impl Into<String>,
    ) -> Self {
        Self {
            accepted: false,
            code: code.into(),
            message: message.into(),
            measured_value: None,
            threshold_or_margin: None,
            recovery_condition: recovery_condition.into(),
        }
    }

    #[must_use]
    pub fn with_measurement(
        mut self,
        measured: impl Into<String>,
        threshold: impl Into<String>,
    ) -> Self {
        self.measured_value = Some(measured.into());
        self.threshold_or_margin = Some(threshold.into());
        self
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CommandError {
    #[error("unknown command: {0}")]
    Unknown(String),
    #[error("command rejected: {0}")]
    Rejected(String),
}

impl BoundedCommand {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Arm { .. } => "arm",
            Self::Start { .. } => "start",
            Self::Stop => "stop",
            Self::EngageKill { .. } => "engage_kill",
            Self::RequestRecovery { .. } => "request_recovery",
            Self::ExportEvidence => "export_evidence",
            Self::SetAccentColor { .. } => "set_accent_color",
            Self::QuitApp => "quit_app",
        }
    }
}
