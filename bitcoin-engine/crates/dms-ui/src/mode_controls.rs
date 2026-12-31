//! Mode-truthful desktop control labels and availability.
//!
//! Replay and shadow must never be labeled as live CONNECT / ARM / START, and they
//! must not invent exchange write authority. STOP and KILL remain visibly distinct.

use dms_domain::EngineMode;
use serde::{Deserialize, Serialize};

/// Presentation control plane for the active operator mode.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModeControlPane {
    pub mode: EngineMode,
    pub mode_label: String,
    pub primary_label: String,
    pub primary_command: String,
    pub primary_available: bool,
    pub arm_label: String,
    pub arm_available: bool,
    pub start_label: String,
    pub start_available: bool,
    pub stop_label: String,
    pub stop_available: bool,
    pub kill_label: String,
    pub kill_available: bool,
    pub authority_note: String,
    pub exchange_authority: bool,
}

/// Build mode-specific control presentation.
///
/// `session_active` is true only while the selected mode has an active worker.
/// `session_start_ready` means replay/shadow I/O passed Rust validation.
/// `profile_configured` gates the primary live/replay/shadow entry action.
/// `lifecycle_can_*` come from the live projection when live; otherwise false for arm/start.
#[must_use]
#[allow(clippy::fn_params_excessive_bools, clippy::too_many_arguments)]
pub fn mode_controls(
    mode: EngineMode,
    profile_configured: bool,
    session_active: bool,
    session_start_ready: bool,
    lifecycle_can_arm: bool,
    lifecycle_can_start: bool,
    lifecycle_can_stop: bool,
    lifecycle_can_kill: bool,
    kill_engaged: bool,
) -> ModeControlPane {
    match mode {
        EngineMode::Live => ModeControlPane {
            mode: EngineMode::Live,
            mode_label: "LIVE".to_owned(),
            primary_label: "CONNECT / PREFLIGHT".to_owned(),
            primary_command: "connect".to_owned(),
            primary_available: profile_configured && !session_active && !kill_engaged,
            arm_label: "ARM".to_owned(),
            arm_available: lifecycle_can_arm && session_active,
            start_label: "START".to_owned(),
            start_available: lifecycle_can_start && session_active,
            stop_label: "STOP".to_owned(),
            stop_available: lifecycle_can_stop,
            kill_label: "ENGAGE KILL".to_owned(),
            kill_available: lifecycle_can_kill && !kill_engaged,
            authority_note: "Live mode may obtain exchange write authority only after CONNECT, successful preflight, ARM, and START under the live supervisor.".to_owned(),
            exchange_authority: true,
        },
        EngineMode::Replay => ModeControlPane {
            mode: EngineMode::Replay,
            mode_label: "REPLAY".to_owned(),
            primary_label: "VALIDATE REPLAY I/O".to_owned(),
            primary_command: "validate_session_io".to_owned(),
            primary_available: profile_configured && !session_active,
            arm_label: "REPLAY I/O READY".to_owned(),
            arm_available: false,
            start_label: "RUN REPLAY".to_owned(),
            start_available: profile_configured && session_start_ready && !session_active,
            stop_label: "STOP".to_owned(),
            stop_available: session_active,
            kill_label: "ENGAGE KILL".to_owned(),
            kill_available: !kill_engaged,
            authority_note: "Replay runs the production coordinator with NoWriteSink. It never loads credentials, connects a feed, acquires the writer lease, or gains exchange authority.".to_owned(),
            exchange_authority: false,
        },
        EngineMode::Shadow => ModeControlPane {
            mode: EngineMode::Shadow,
            mode_label: "SHADOW".to_owned(),
            primary_label: "VALIDATE SHADOW I/O".to_owned(),
            primary_command: "validate_session_io".to_owned(),
            primary_available: profile_configured && !session_active,
            arm_label: "SHADOW I/O READY".to_owned(),
            arm_available: false,
            start_label: "RUN SHADOW".to_owned(),
            start_available: profile_configured && session_start_ready && !session_active,
            stop_label: "STOP".to_owned(),
            stop_available: session_active,
            kill_label: "ENGAGE KILL".to_owned(),
            kill_available: !kill_engaged,
            authority_note: "Shadow runs the production coordinator with NoWriteSink. It never loads credentials, connects a feed, acquires the writer lease, or gains exchange authority.".to_owned(),
            exchange_authority: false,
        },
    }
}

/// Header / pill label for the mode when the shell is not yet bound to a profile.
#[must_use]
pub fn dormant_mode_label() -> &'static str {
    "DORMANT_SHELL"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_is_not_labeled_as_live_connect_arm_start() {
        let controls = mode_controls(
            EngineMode::Replay,
            true,
            false,
            false,
            false,
            false,
            true,
            true,
            false,
        );
        assert_eq!(controls.primary_label, "VALIDATE REPLAY I/O");
        assert_eq!(controls.primary_command, "validate_session_io");
        assert!(!controls.primary_label.contains("CONNECT"));
        assert!(!controls.arm_label.contains("ARM") || controls.arm_label.contains("REPLAY"));
        assert!(!controls.arm_label.eq("ARM"));
        assert!(!controls.start_label.eq("START"));
        assert!(!controls.exchange_authority);
        assert!(!controls.arm_available);
        assert!(!controls.start_available);
        assert_eq!(controls.stop_label, "STOP");
        assert_eq!(controls.kill_label, "ENGAGE KILL");
        assert_ne!(controls.stop_label, controls.kill_label);
    }

    #[test]
    fn validated_replay_io_enables_only_the_non_live_run_command() {
        let controls = mode_controls(
            EngineMode::Replay,
            true,
            false,
            true,
            true,
            true,
            true,
            true,
            false,
        );
        assert!(controls.start_available);
        assert_eq!(controls.start_label, "RUN REPLAY");
        assert!(!controls.arm_available);
        assert!(!controls.stop_available);
        assert!(!controls.exchange_authority);
    }

    #[test]
    fn shadow_is_not_labeled_as_live_connect_arm_start() {
        let controls = mode_controls(
            EngineMode::Shadow,
            true,
            false,
            false,
            true,
            true,
            true,
            true,
            false,
        );
        assert!(controls.primary_label.contains("SHADOW"));
        assert!(!controls.primary_label.contains("CONNECT"));
        assert!(!controls.arm_label.eq("ARM"));
        assert!(!controls.start_label.eq("START"));
        assert!(!controls.exchange_authority);
        // Even if lifecycle flags are true, shadow must not enable live arm/start.
        assert!(!controls.arm_available);
        assert!(!controls.start_available);
    }

    #[test]
    fn live_keeps_connect_arm_start_and_distinct_stop_kill() {
        let controls = mode_controls(
            EngineMode::Live,
            true,
            true,
            false,
            true,
            true,
            true,
            true,
            false,
        );
        assert_eq!(controls.primary_label, "CONNECT / PREFLIGHT");
        assert_eq!(controls.arm_label, "ARM");
        assert_eq!(controls.start_label, "START");
        assert!(controls.arm_available);
        assert!(controls.start_available);
        assert!(controls.exchange_authority);
        assert_eq!(controls.stop_label, "STOP");
        assert_eq!(controls.kill_label, "ENGAGE KILL");
        assert_ne!(controls.stop_label, controls.kill_label);
    }

    #[test]
    fn kill_engaged_disables_live_primary_and_kill() {
        let controls = mode_controls(
            EngineMode::Live,
            true,
            false,
            false,
            false,
            false,
            true,
            true,
            true,
        );
        assert!(!controls.primary_available);
        assert!(!controls.kill_available);
    }
}
