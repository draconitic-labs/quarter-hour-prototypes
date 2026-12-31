use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::{
    env,
    path::{Path, PathBuf},
    str::FromStr,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    Mock,
    Replay,
    Live,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObserverConfig {
    pub application: ApplicationConfig,
    pub kalshi: KalshiConfig,
    pub selected_market: SelectedMarketConfig,
    pub signal: SignalConfig,
    pub recording: RecordingConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ApplicationConfig {
    pub mode: RunMode,
    pub recordings_directory: PathBuf,
    pub visual_publish_interval_ms: u64,
    pub urgent_advisory_transitions_immediate: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct KalshiConfig {
    pub rest_base_url: String,
    pub websocket_url: String,
    pub key_id_environment_variable: String,
    pub private_key_path_environment_variable: String,
    pub request_cfbenchmarks_relay: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SelectedMarketConfig {
    pub evaluation_quantity_contracts: String,
    pub discovery_interval_seconds: u64,
    pub snapshot_before_ready: bool,
    pub reject_stale_generation_frames: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SignalConfig {
    pub scale_horizons_ms: Vec<u64>,
    pub scale_alphas: Vec<f64>,
    pub strong_entry_threshold: f64,
    pub turn_forming_threshold: f64,
    pub exhaustion_threshold: f64,
    pub minimum_directional_source_quality: f64,
    #[serde(default)]
    pub display_dwell_ms: u64,
    #[serde(default)]
    pub entry_dwell_ms: u64,
    #[serde(default)]
    pub exit_dwell_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RecordingConfig {
    pub normalized_event_capacity: usize,
    pub raw_frame_recording: bool,
    pub flush_every_records: usize,
}

impl ObserverConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let raw = std::fs::read_to_string(path.as_ref())
            .with_context(|| format!("failed to read {}", path.as_ref().display()))?;
        Ok(toml::from_str(&raw)?)
    }

    pub fn example() -> Self {
        Self::load_or_default(Path::new("config/example.toml"))
    }

    pub fn load_or_default(path: impl AsRef<Path>) -> Self {
        Self::load(path).unwrap_or_else(|_| Self::builtin())
    }

    pub fn builtin() -> Self {
        toml::from_str(include_str!("../../../config/example.toml")).expect("bundled example.toml")
    }

    pub fn evaluation_quantity(&self) -> Decimal {
        Decimal::from_str(&self.selected_market.evaluation_quantity_contracts)
            .unwrap_or(Decimal::TEN)
    }

    pub fn kalshi_credentials_present(&self) -> bool {
        env::var(&self.kalshi.key_id_environment_variable).is_ok()
            && env::var(&self.kalshi.private_key_path_environment_variable).is_ok()
    }

    pub fn kalshi_credentials(&self) -> Option<(String, PathBuf)> {
        if let (Ok(key_id), Ok(path)) = (
            env::var(&self.kalshi.key_id_environment_variable),
            env::var(&self.kalshi.private_key_path_environment_variable),
        ) {
            if !key_id.trim().is_empty() {
                return Some((key_id.trim().to_string(), PathBuf::from(path)));
            }
        }
        load_read_only_kalshi_credentials()
    }

    /// Walk cwd, the running executable, and the operator home until the
    /// workspace that contains `config/example.toml` is found.
    pub fn discover_workspace_root() -> PathBuf {
        let mut candidates = Vec::new();
        if let Ok(cwd) = env::current_dir() {
            push_ancestor_workspace_candidates(&mut candidates, cwd);
        }
        if let Ok(exe) = env::current_exe() {
            if let Some(parent) = exe.parent() {
                push_ancestor_workspace_candidates(&mut candidates, parent.to_path_buf());
            }
        }
        if let Ok(home) = env::var("HOME") {
            candidates.push(PathBuf::from(home).join(
                "kalshi_15m_manual_swing_observer",
            ));
        }
        for candidate in candidates {
            if candidate.join("config/example.toml").exists() {
                return candidate;
            }
        }
        env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    }

    pub fn signal_thresholds(&self) -> signal_engine::SignalThresholds {
        signal_engine::SignalThresholds {
            strong_entry: self.signal.strong_entry_threshold,
            turn_forming: self.signal.turn_forming_threshold,
            exhaustion: self.signal.exhaustion_threshold,
            min_quality: self.signal.minimum_directional_source_quality,
            hysteresis_ms: 800,
            display_dwell_ms: if self.signal.display_dwell_ms == 0 {
                2000
            } else {
                self.signal.display_dwell_ms
            },
            entry_dwell_ms: if self.signal.entry_dwell_ms == 0 {
                800
            } else {
                self.signal.entry_dwell_ms
            },
            exit_dwell_ms: if self.signal.exit_dwell_ms == 0 {
                400
            } else {
                self.signal.exit_dwell_ms
            },
        }
    }
}

/// Load the Kalshi *read* key only. Write PEMs are never opened.
pub fn load_read_only_kalshi_credentials() -> Option<(String, PathBuf)> {
    for candidate in fleet_dir_candidates() {
        if let Some(found) = read_creds_in(&candidate) {
            return Some(found);
        }
    }
    None
}

fn push_ancestor_workspace_candidates(out: &mut Vec<PathBuf>, start: PathBuf) {
    let mut dir = Some(start);
    for _ in 0..8 {
        let Some(current) = dir else {
            break;
        };
        out.push(current.clone());
        out.push(current.join("kalshi_15m_manual_swing_observer"));
        dir = current.parent().map(Path::to_path_buf);
    }
}

fn fleet_dir_candidates() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Ok(root) = env::var("OBSERVER_SECRETS_DIR") {
        if !root.trim().is_empty() {
            dirs.push(PathBuf::from(root));
        }
    }
    if let Ok(cwd) = env::current_dir() {
        let mut dir = Some(cwd);
        for _ in 0..8 {
            let Some(current) = dir else {
                break;
            };
            dirs.push(current.join("secrets/kalshi"));
            dir = current.parent().map(Path::to_path_buf);
        }
    }
    if let Ok(home) = env::var("HOME") {
        dirs.push(PathBuf::from(home).join(".config/quarter-hour/kalshi"));
    }
    dirs
}

fn read_creds_in(dir: &Path) -> Option<(String, PathBuf)> {
    let pem = dir.join("kalshi-read.pem");
    let id_path = dir.join("read-key-id.txt");
    if !pem.exists() || !id_path.exists() {
        return None;
    }
    let key_id = std::fs::read_to_string(id_path).ok()?;
    let key_id = key_id.trim().to_string();
    if key_id.is_empty() {
        return None;
    }
    Some((key_id, pem))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_loader_opens_read_pem_never_write_pem() {
        let Some((_, path)) = load_read_only_kalshi_credentials() else {
            return;
        };
        assert!(
            path.ends_with("kalshi-read.pem"),
            "loader must not open a write key: {}",
            path.display()
        );
        assert!(!path.to_string_lossy().contains("write"));
        assert!(
            !path.to_string_lossy().contains("/home/user/"),
            "laptop-only credential path leaked into this machine: {}",
            path.display()
        );
    }

    #[test]
    fn workspace_root_finds_bundled_config() {
        let root = ObserverConfig::discover_workspace_root();
        assert!(
            root.join("config/example.toml").exists(),
            "did not locate workspace from {}: missing config/example.toml",
            root.display()
        );
    }
}
