//! Immutable UI snapshot and bounded-command projection.
//!
//! The webview is a pure consumer of serialized Rust state. It never owns mode,
//! risk, exposure, or order truth, and it never performs strategy arithmetic.

mod artifact;
mod commands;
mod mode_controls;
mod profile;
mod projection;
mod session_io;
mod shell;
mod snapshot;
mod theme;

pub use artifact::{
    ArtifactError, ArtifactReadinessPane, artifact_pane_from_result, inspect_math_artifact,
    project_artifact_facts, project_math_config,
};
pub use commands::{
    BOUNDED_COMMANDS, BoundedCommand, CommandError, CommandResult, KillConfirmation,
};
pub use mode_controls::{ModeControlPane, dormant_mode_label, mode_controls};
pub use profile::{
    BoundOperatorProfile, OPERATOR_PROFILE_VERSION, OperatorProfile, OperatorProfileStatus,
    ProfileError, StoredOperatorProfile, bind_profile_from_file, bind_profile_seed_from_file,
    load_bound_profile, save_bound_profile,
};
pub use projection::{CoreProjectionInput, MathProjectionFacts};
pub use session_io::{
    SERVICE_BOUNDARY_NOTE, SessionIoFieldError, SessionIoRequest, SessionIoValidation,
    prepare_session_request, validate_session_io,
};
pub use shell::DesktopShell;
pub use snapshot::{
    CausalEvidencePane, DecisionReconstructionPane, DeclineFactPane, DualMomentumPane,
    EntitlementPane, HeaderPane, LaneHealthPane, LifecyclePane, ManifestPane, OpenOrderRow,
    OperatorEventPane, OrderLifecyclePane, PositionPane, ProposalComparisonPane, ProposalRow,
    RecorderGapPane, RecorderPane, UiSnapshot, UncertaintyPane,
};
pub use theme::{DEFAULT_ACCENT, Theme, ThemeCss};

pub const UI_CONTRACT_VERSION: &str = "dms-ui-v1";
pub const STRATEGY_IDENTITY: &str = "btc-universal-dual-momentum-extremum";
pub const PRODUCT_TITLE: &str = "Dual-Momentum Scalper";

#[cfg(test)]
mod tests {
    use super::*;
    use dms_domain::GatewayState;

    #[test]
    fn dormant_snapshot_is_truthful_and_serializable() {
        let shell = DesktopShell::new_dormant();
        let snap = shell.snapshot();
        assert_eq!(snap.contract_version, UI_CONTRACT_VERSION);
        assert_eq!(snap.lifecycle.state, GatewayState::Dormant);
        assert!(!snap.entitlement.live_write_entitled);
        assert!(!snap.entitlement.gateway_attached);
        assert_eq!(snap.position.yes_count_micros, 0);
        assert_eq!(snap.position.no_count_micros, 0);
        assert_eq!(snap.position.pessimistic_pending_micros, 0);
        assert!(snap.orders.open_orders.is_empty());
        assert!(snap.decision.decision_id.is_none());
        assert!(snap.truth_note.contains("Dormant"));
        assert!(!snap.truth_note.to_lowercase().contains("paper pnl"));

        let json = serde_json::to_string(&snap).expect("serialize");
        let back: UiSnapshot = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.header.strategy_id, STRATEGY_IDENTITY);
        assert_eq!(back.commands.len(), BOUNDED_COMMANDS.len());
    }

    #[test]
    fn bounded_command_list_is_stable() {
        assert!(BOUNDED_COMMANDS.contains(&"get_snapshot"));
        assert!(BOUNDED_COMMANDS.contains(&"save_operator_profile"));
        assert!(BOUNDED_COMMANDS.contains(&"connect"));
        assert!(BOUNDED_COMMANDS.contains(&"inspect_math_artifact"));
        assert!(BOUNDED_COMMANDS.contains(&"validate_session_io"));
        assert!(BOUNDED_COMMANDS.contains(&"prepare_session_request"));
        assert!(BOUNDED_COMMANDS.contains(&"start_replay_session"));
        assert!(BOUNDED_COMMANDS.contains(&"start_shadow_session"));
        assert!(BOUNDED_COMMANDS.contains(&"arm"));
        assert!(BOUNDED_COMMANDS.contains(&"start"));
        assert!(BOUNDED_COMMANDS.contains(&"stop"));
        assert!(BOUNDED_COMMANDS.contains(&"engage_kill"));
        assert!(BOUNDED_COMMANDS.contains(&"request_recovery"));
        assert!(BOUNDED_COMMANDS.contains(&"export_evidence"));
        assert!(BOUNDED_COMMANDS.contains(&"set_accent_color"));
        assert!(BOUNDED_COMMANDS.contains(&"quit_app"));
    }

    #[test]
    fn artifact_status_serializes_on_dormant_snapshot() {
        let shell = DesktopShell::new_dormant();
        let snap = shell.snapshot();
        let json = serde_json::to_value(&snap.artifact).expect("artifact json");
        assert_eq!(json["status_label"], "NOT_LOADED");
        assert_eq!(json["ready"], false);
        assert!(json.get("artifact_id").is_some());
        assert!(json.get("feature_schema").is_some());
        assert!(json.get("calibration_method").is_some());
        assert!(json.get("provenance_label").is_some());
        assert!(json.get("training_window_label").is_some());
        assert!(json.get("valid_until_label").is_some());
        assert!(json.get("source_config_identity").is_some());
        assert!(json.get("model_version").is_some());
    }

    #[test]
    fn no_browser_owned_trading_state_in_dormant() {
        let snap = DesktopShell::new_dormant().snapshot();
        assert_eq!(snap.position.yes_count_micros, 0);
        assert_eq!(snap.position.no_count_micros, 0);
        assert_eq!(snap.position.pessimistic_pending_micros, 0);
        assert!(snap.orders.open_orders.is_empty());
        assert!(!snap.entitlement.live_write_entitled);
        assert!(!snap.entitlement.gateway_attached);
        assert!(!snap.mode_controls.exchange_authority);
        assert!(!snap.artifact.ready);
    }

    #[test]
    fn arm_declines_without_prerequisites() {
        let mut shell = DesktopShell::new_dormant();
        let result = shell.apply(BoundedCommand::Arm {
            acknowledgement: "ack".into(),
        });
        assert!(!result.accepted);
        assert_eq!(result.code, "PREREQUISITES_NOT_READY");
        assert_eq!(shell.snapshot().lifecycle.state, GatewayState::Dormant);
        assert!(!shell.snapshot().events.is_empty());
    }

    #[test]
    fn engage_kill_is_local_and_bounded() {
        let mut shell = DesktopShell::new_dormant();
        let denied = shell.apply(BoundedCommand::EngageKill {
            confirmation: "nope".into(),
        });
        assert!(!denied.accepted);
        assert_eq!(denied.code, "KILL_CONFIRMATION_MISMATCH");

        let ok = shell.apply(BoundedCommand::EngageKill {
            confirmation: KillConfirmation::EXPECTED.into(),
        });
        assert!(ok.accepted);
        let snap = shell.snapshot();
        assert_eq!(snap.lifecycle.kill_state, "ENGAGED");
        assert!(!snap.entitlement.live_write_entitled);
    }

    #[test]
    fn stop_and_export_are_bounded() {
        let mut shell = DesktopShell::new_dormant();
        let stop = shell.apply(BoundedCommand::Stop);
        assert!(stop.accepted);
        assert_eq!(stop.code, "STOP_ACKNOWLEDGED_DORMANT");

        let export = shell.apply(BoundedCommand::ExportEvidence);
        assert!(!export.accepted);
        assert_eq!(export.code, "EVIDENCE_JOURNAL_NOT_ATTACHED");
    }

    #[test]
    fn presentation_fixture_snapshots_serialize_all_panes() {
        let snap = UiSnapshot::presentation_fixture_armed_declined();
        let json = serde_json::to_value(&snap).expect("json");
        for key in [
            "header",
            "lifecycle",
            "mode_controls",
            "entitlement",
            "position",
            "orders",
            "lanes",
            "uncertainty",
            "dual_momentum",
            "causal",
            "proposals",
            "declines",
            "recorder",
            "manifests",
            "artifact",
            "decision",
            "events",
            "theme",
            "commands",
        ] {
            assert!(json.get(key).is_some(), "missing pane {key}");
        }
        assert!(!snap.artifact.ready);
        assert_eq!(snap.mode_controls.kill_label, "ENGAGE KILL");
        assert_eq!(snap.mode_controls.stop_label, "STOP");
        assert!(!snap.declines.is_empty());
        assert!(!snap.lanes.is_empty());
        assert!(!snap.proposals.rows.is_empty());
    }

    #[test]
    fn theme_default_is_ice_blue_on_true_black_with_semantic_red_green() {
        let theme = Theme::default_instrument();
        assert_eq!(theme.accent.hex, DEFAULT_ACCENT);
        assert_eq!(DEFAULT_ACCENT, "#8FDBFF");
        assert_eq!(theme.bg.hex, "#000000");
        assert_eq!(theme.danger.hex, "#F25A66");
        assert_eq!(theme.success.hex, "#3FCF8E");
        assert!(theme.danger.contrast_ratio(&theme.bg) >= 4.5);
        assert!(theme.success.contrast_ratio(&theme.bg) >= 4.5);
        theme.validate().expect("contrast floors");
    }

    #[test]
    fn accent_is_operator_configurable_with_adaptive_contrast() {
        // A legible pick is applied exactly.
        let (exact, adjusted) = Theme::from_accent_adaptive("#B62472").expect("magenta");
        assert!(adjusted, "dark magenta must be lightened, not refused");
        assert!(exact.accent.contrast_ratio(&exact.bg) >= 4.5);
        let (kept, kept_adjusted) = Theme::from_accent_adaptive("#8FDBFF").expect("ice blue");
        assert!(!kept_adjusted);
        assert_eq!(kept.accent.hex, "#8FDBFF");
        // Semantic colors never follow the accent.
        assert_eq!(kept.danger.hex, "#F25A66");
        assert_eq!(kept.success.hex, "#3FCF8E");
        // Malformed input is refused, never guessed.
        assert!(Theme::from_accent_adaptive("blue").is_err());
    }

    #[test]
    fn recovery_request_is_recorded() {
        let mut shell = DesktopShell::new_dormant();
        let result = shell.apply(BoundedCommand::RequestRecovery {
            code: "GLOBAL_HARD_FAULT".into(),
        });
        assert!(!result.accepted);
        assert_eq!(result.code, "RECOVERY_OWNER_NOT_ATTACHED");
        assert!(
            shell
                .snapshot()
                .events
                .iter()
                .any(|e| e.command == "request_recovery")
        );
    }

    #[test]
    fn shell_publishes_core_snapshot_without_granting_command_authority() {
        let mut shell = DesktopShell::new_dormant();
        let mut projected = UiSnapshot::presentation_fixture_armed_declined();
        projected.header.snapshot_sequence = 42;
        shell.publish_authoritative_snapshot(projected);
        assert_eq!(shell.snapshot().header.snapshot_sequence, 42);
        let arm = shell.apply(BoundedCommand::Arm {
            acknowledgement: "operator text".into(),
        });
        assert!(!arm.accepted);
        assert_eq!(arm.code, "PREREQUISITES_NOT_READY");
        assert!(!shell.snapshot().events.is_empty());
    }
}
