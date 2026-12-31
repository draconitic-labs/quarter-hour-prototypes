//! Local desktop shell state. Never loads credentials or opens network paths.

use crate::commands::{BoundedCommand, CommandResult, KillConfirmation};
use crate::snapshot::{OperatorEventPane, UiSnapshot};
use crate::theme::Theme;

/// In-process presentation shell for the Tauri desktop.
///
/// Lifecycle remains Dormant for live writes. Arm/start decline honestly until
/// The service attaches coordinator prerequisites and a live gateway.
#[derive(Debug)]
pub struct DesktopShell {
    theme: Theme,
    kill_engaged: bool,
    events: Vec<OperatorEventPane>,
    event_seq: u64,
    quit_requested: bool,
    authoritative_snapshot: Option<UiSnapshot>,
}

impl DesktopShell {
    pub fn new_dormant() -> Self {
        Self {
            theme: Theme::default_instrument(),
            kill_engaged: false,
            events: Vec::new(),
            event_seq: 0,
            quit_requested: false,
            authoritative_snapshot: None,
        }
    }

    pub fn snapshot(&self) -> UiSnapshot {
        self.authoritative_snapshot.clone().map_or_else(
            || UiSnapshot::dormant(&self.theme, &self.events, self.kill_engaged),
            |mut snapshot| {
                snapshot.events.clone_from(&self.events);
                // The operator-selected accent is presentation authority in every
                // mode; an authoritative projection supplies facts, not chrome.
                snapshot.theme = self.theme.to_css();
                if self.kill_engaged {
                    "ENGAGED".clone_into(&mut snapshot.lifecycle.kill_state);
                    snapshot.lifecycle.can_kill = false;
                    snapshot.entitlement.live_write_entitled = false;
                    "DENIED".clone_into(&mut snapshot.entitlement.live_write_label);
                }
                snapshot
            },
        )
    }

    /// Publishes a coordinator-authored immutable projection.
    ///
    /// The shell remains a consumer: this does not create a gateway, load credentials,
    /// or grant command authority.
    pub fn publish_authoritative_snapshot(&mut self, snapshot: UiSnapshot) {
        self.authoritative_snapshot = Some(snapshot);
    }

    pub fn clear_authoritative_snapshot(&mut self) {
        self.authoritative_snapshot = None;
    }

    pub fn theme(&self) -> &Theme {
        &self.theme
    }

    pub fn quit_requested(&self) -> bool {
        self.quit_requested
    }

    pub fn apply(&mut self, command: BoundedCommand) -> CommandResult {
        let name = command.name();
        let result = match command {
            BoundedCommand::Arm { acknowledgement } => Self::arm(&acknowledgement),
            BoundedCommand::Start { acknowledgement } => self.start(&acknowledgement),
            BoundedCommand::Stop => Self::stop(),
            BoundedCommand::EngageKill { confirmation } => self.engage_kill(&confirmation),
            BoundedCommand::RequestRecovery { code } => Self::request_recovery(&code),
            BoundedCommand::ExportEvidence => Self::export_evidence(),
            BoundedCommand::SetAccentColor { accent } => self.set_accent_color(&accent),
            BoundedCommand::QuitApp => self.quit_app(),
        };
        self.push_event(name, &result);
        result
    }

    fn arm(acknowledgement: &str) -> CommandResult {
        let trimmed = acknowledgement.trim();
        if trimmed.is_empty() {
            return CommandResult::declined(
                "ACK_EMPTY",
                "Arm acknowledgement must be non-empty when prerequisites exist.",
                "Provide the exact coordinator arm acknowledgement after prerequisites pass.",
            );
        }
        CommandResult::declined(
            "PREREQUISITES_NOT_READY",
            "Desktop shell is Dormant without coordinator-attached prerequisites.",
            "The service must attach lifecycle prerequisites before arm is valid.",
        )
        .with_measurement("prerequisites=NOT_CHECKED", "required=READY")
    }

    fn start(&self, acknowledgement: &str) -> CommandResult {
        let trimmed = acknowledgement.trim();
        if trimmed.is_empty() {
            return CommandResult::declined(
                "ACK_EMPTY",
                "Start acknowledgement must be non-empty when Armed.",
                "Arm first with a valid acknowledgement after prerequisites.",
            );
        }
        if self.kill_engaged {
            return CommandResult::declined(
                "KILL_ENGAGED",
                "Kill is engaged; live start is blocked.",
                "Clear kill via operator runbook after intentional engagement.",
            )
            .with_measurement("kill=ENGAGED", "required=CLEAR");
        }
        CommandResult::declined(
            "NOT_ARMED",
            "Start rejected: lifecycle is Dormant and no live gateway is attached.",
            "Attach gateway, reach Armed, then start under operator supervision.",
        )
        .with_measurement("lifecycle=DORMANT", "required=ARMED")
    }

    fn stop() -> CommandResult {
        CommandResult::accepted(
            "STOP_ACKNOWLEDGED_DORMANT",
            "Stop acknowledged. Shell remains Dormant; no live driver was running.",
        )
    }

    fn engage_kill(&mut self, confirmation: &str) -> CommandResult {
        if confirmation.trim() != KillConfirmation::EXPECTED {
            return CommandResult::declined(
                "KILL_CONFIRMATION_MISMATCH",
                "Type exactly ENGAGE KILL to confirm.",
                "Re-enter the exact confirmation string.",
            )
            .with_measurement(confirmation.trim(), KillConfirmation::EXPECTED);
        }
        self.kill_engaged = true;
        CommandResult::accepted(
            "KILL_ENGAGED",
            "Kill engaged in local presentation state. No gateway cancel fan-out is attached.",
        )
    }

    fn request_recovery(code: &str) -> CommandResult {
        if code.trim().is_empty() {
            return CommandResult::declined(
                "RECOVERY_CODE_EMPTY",
                "Recovery code must identify the decline or fault.",
                "Supply the reason code to recover.",
            );
        }
        CommandResult::declined(
            "RECOVERY_OWNER_NOT_ATTACHED",
            format!("Recovery for '{code}' recorded, but no coordinator owns recovery yet."),
            "The service attaches recovery evaluation; UI only requests.",
        )
        .with_measurement(code.trim(), "owner=coordinator")
    }

    fn export_evidence() -> CommandResult {
        CommandResult::declined(
            "EVIDENCE_JOURNAL_NOT_ATTACHED",
            "No critical journal is attached to this presentation shell.",
            "Attach recorder/journals before export_evidence can succeed.",
        )
    }

    /// Apply an operator-chosen accent. Any hue is accepted: a pick below the
    /// legibility floor keeps its hue and is lightened just enough to read on
    /// true black. Semantic red/green never follow the accent.
    fn set_accent_color(&mut self, accent: &str) -> CommandResult {
        match Theme::from_accent_adaptive(accent.trim()) {
            Ok((theme, adjusted)) => {
                let applied = theme.accent.hex.clone();
                self.theme = theme;
                if adjusted {
                    CommandResult::accepted(
                        "ACCENT_ADJUSTED_FOR_CONTRAST",
                        format!(
                            "Accent applied as {applied}: the chosen shade was lightened to stay legible on black."
                        ),
                    )
                    .with_measurement(accent.trim(), applied.as_str())
                } else {
                    CommandResult::accepted("ACCENT_SET", format!("Accent set to {applied}."))
                }
            }
            Err(error) => CommandResult::declined(
                "ACCENT_INVALID",
                format!("Accent rejected: {error}"),
                "Choose a color as #RRGGBB; any hue on the grid is accepted.",
            ),
        }
    }

    fn quit_app(&mut self) -> CommandResult {
        self.quit_requested = true;
        CommandResult::accepted("QUIT_REQUESTED", "Quit requested by operator.")
    }

    fn push_event(&mut self, command: &str, result: &CommandResult) {
        const MAX_EVENTS: usize = 64;
        self.event_seq = self.event_seq.saturating_add(1);
        self.events.insert(
            0,
            OperatorEventPane {
                sequence: self.event_seq,
                command: command.to_owned(),
                accepted: result.accepted,
                code: result.code.clone(),
                message: result.message.clone(),
                at_label: format!("seq:{}", self.event_seq),
            },
        );
        if self.events.len() > MAX_EVENTS {
            self.events.truncate(MAX_EVENTS);
        }
    }
}
