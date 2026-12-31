use std::sync::{Arc, Mutex, RwLock};

use bot_domain::{AllocationMode, QuantityRounding, UiSnapshot};
use serde::Serialize;

use crate::supervisor::Session;

pub struct AppState {
    pub session: Arc<Mutex<Session>>,
    pub ui_cache: Arc<RwLock<Arc<UiSnapshot>>>,
    pub selected_profile: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UiControlBinding {
    pub semantic: &'static str,
    pub element_id: &'static str,
    pub command: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UiProjectionBinding {
    pub semantic: &'static str,
    pub element_id: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RustUiContract {
    pub schema_version: u32,
    pub controls: Vec<UiControlBinding>,
    pub projections: Vec<UiProjectionBinding>,
}

#[must_use]
pub fn rust_ui_contract() -> RustUiContract {
    RustUiContract {
        schema_version: 2,
        controls: vec![
            UiControlBinding {
                semantic: "enable",
                element_id: "toggle",
                command: "set_enabled",
            },
            UiControlBinding {
                semantic: "allocation_value",
                element_id: "funds-input",
                command: "set_allocation",
            },
            UiControlBinding {
                semantic: "allocation_mode",
                element_id: "allocation-mode",
                command: "set_allocation",
            },
            UiControlBinding {
                semantic: "quantity_rounding",
                element_id: "quantity-rounding",
                command: "set_allocation",
            },
            UiControlBinding {
                semantic: "shutdown",
                element_id: "shutdown",
                command: "request_shutdown",
            },
        ],
        projections: vec![
            UiProjectionBinding {
                semantic: "source_age",
                element_id: "source-table",
            },
            UiProjectionBinding {
                semantic: "benchmark",
                element_id: "reference",
            },
            UiProjectionBinding {
                semantic: "strike",
                element_id: "strike",
            },
            UiProjectionBinding {
                semantic: "clock",
                element_id: "market-clock",
            },
            UiProjectionBinding {
                semantic: "target_lifecycle",
                element_id: "lifecycle-kind",
            },
            UiProjectionBinding {
                semantic: "owned_lifecycle",
                element_id: "owned-lifecycle-kind",
            },
            UiProjectionBinding {
                semantic: "expected_net",
                element_id: "net",
            },
            UiProjectionBinding {
                semantic: "target",
                element_id: "side",
            },
            UiProjectionBinding {
                semantic: "actual_exposure_yes",
                element_id: "yes-position",
            },
            UiProjectionBinding {
                semantic: "actual_exposure_no",
                element_id: "no-position",
            },
            UiProjectionBinding {
                semantic: "ambiguity",
                element_id: "ambiguity-status",
            },
            UiProjectionBinding {
                semantic: "rollover",
                element_id: "rollover-status",
            },
            UiProjectionBinding {
                semantic: "contract_generation",
                element_id: "contract-generation",
            },
        ],
    }
}

#[cfg(test)]
mod selected_three_allocation_contract_tests {
    use super::rust_ui_contract;

    #[test]
    fn selected_three_ui_contract_exposes_mode_value_rounding_and_shutdown() {
        let contract = rust_ui_contract();
        assert_eq!(contract.schema_version, 2);
        let semantics = contract
            .controls
            .iter()
            .map(|control| control.semantic)
            .collect::<Vec<_>>();
        assert_eq!(
            semantics,
            [
                "enable",
                "allocation_value",
                "allocation_mode",
                "quantity_rounding",
                "shutdown",
            ]
        );
        assert!(
            contract
                .controls
                .iter()
                .filter(|control| control.semantic.starts_with("allocation_")
                    || control.semantic == "quantity_rounding")
                .all(|control| control.command == "set_allocation")
        );
    }
}
impl AppState {
    #[must_use]
    pub fn new(session: Session) -> Self {
        let poll_interval = session.recommended_poll_interval();
        let selected_profile = session.is_selected_profile();
        let initial_snapshot = Arc::new(session.snapshot());
        let session = Arc::new(Mutex::new(session));
        let ui_cache = Arc::new(RwLock::new(initial_snapshot));
        if let Ok(session_guard) = session.lock() {
            session_guard.start_source_tasks();
        }
        let worker_session = session.clone();
        let worker_cache = ui_cache.clone();
        std::thread::Builder::new()
            .name("suite-evaluator".to_owned())
            .spawn(move || {
                let mut last_material_key = 0_u64;
                let mut next_ui_publish = std::time::Instant::now();
                loop {
                    if let Ok(mut session) = worker_session.lock() {
                        if session
                            .source_stop
                            .load(std::sync::atomic::Ordering::Acquire)
                        {
                            break;
                        }
                        session.poll();
                        if selected_profile {
                            let material_key = session.ui_material_key();
                            let now = std::time::Instant::now();
                            if material_key != last_material_key || now >= next_ui_publish {
                                if let Ok(mut cache) = worker_cache.write() {
                                    *cache = Arc::new(session.snapshot());
                                }
                                last_material_key = material_key;
                                next_ui_publish = now + std::time::Duration::from_millis(100);
                            }
                        }
                    } else {
                        break;
                    }
                    std::thread::sleep(poll_interval);
                }
            })
            .ok();
        spawn_signal_shutdown(session.clone());
        Self {
            session,
            ui_cache,
            selected_profile,
        }
    }
}

fn publish_control_snapshot(state: &AppState, session: &Session) -> Result<UiSnapshot, String> {
    let snapshot = session.snapshot();
    if state.selected_profile {
        *state
            .ui_cache
            .write()
            .map_err(|_| "UI snapshot cache poisoned".to_owned())? = Arc::new(snapshot.clone());
    }
    Ok(snapshot)
}

fn read_cached_snapshot(cache: &RwLock<Arc<UiSnapshot>>) -> Result<UiSnapshot, String> {
    cache
        .read()
        .map(|snapshot| snapshot.as_ref().clone())
        .map_err(|_| "UI snapshot cache poisoned".to_owned())
}

fn spawn_signal_shutdown(session: Arc<Mutex<Session>>) {
    std::thread::Builder::new()
        .name("suite-signal-shutdown".to_owned())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            let signal_received = runtime.block_on(async {
                #[cfg(unix)]
                {
                    let Ok(mut terminate) =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    else {
                        return false;
                    };
                    tokio::select! {
                        result = tokio::signal::ctrl_c() => result.is_ok(),
                        result = terminate.recv() => result.is_some(),
                    }
                }
                #[cfg(not(unix))]
                {
                    tokio::signal::ctrl_c().await.is_ok()
                }
            });
            if !signal_received {
                return;
            }
            loop {
                let clean = session.lock().is_ok_and(|mut session| {
                    session.shutdown().is_ok() && session.is_clean_for_exit()
                });
                if clean {
                    std::process::exit(0);
                }
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        })
        .ok();
}

impl Drop for AppState {
    fn drop(&mut self) {
        if let Ok(mut session) = self.session.lock() {
            for _ in 0..3 {
                if session.shutdown().is_ok() && session.is_clean_for_exit() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
        }
    }
}

pub fn get_ui_contract() -> RustUiContract {
    rust_ui_contract()
}

pub fn get_snapshot(state: &AppState) -> Result<UiSnapshot, String> {
    if state.selected_profile {
        return read_cached_snapshot(&state.ui_cache);
    }
    let mut session = state
        .session
        .lock()
        .map_err(|_| "session lock poisoned".to_owned())?;
    session.poll();
    Ok(session.snapshot())
}

#[cfg(test)]
mod selected_three_d_cache_tests {
    use std::sync::{Arc, Mutex, RwLock, mpsc};
    use std::time::Duration;

    use bot_domain::UiSnapshot;

    use super::read_cached_snapshot;

    #[test]
    fn selected_three_d_cached_refresh_never_waits_for_the_session_owner() {
        let session = Arc::new(Mutex::new(()));
        let held = session.lock().unwrap();
        let cache = Arc::new(RwLock::new(Arc::new(UiSnapshot {
            runtime: "ReadyOff".to_owned(),
            latest_events: Vec::new(),
            source_values: std::collections::BTreeMap::default(),
            ..UiSnapshot::default()
        })));
        let (sent, received) = mpsc::sync_channel(1);
        let worker_cache = cache.clone();
        let worker = std::thread::spawn(move || {
            sent.send(read_cached_snapshot(&worker_cache).unwrap())
                .unwrap();
        });
        let snapshot = received
            .recv_timeout(Duration::from_millis(100))
            .expect("cached UI read must complete while the Session mutex is held");
        assert_eq!(snapshot.runtime, "ReadyOff");
        assert!(snapshot.latest_events.is_empty());
        assert!(snapshot.source_values.is_empty());
        drop(held);
        worker.join().unwrap();
    }
}

pub fn set_enabled(enabled: bool, state: &AppState) -> Result<UiSnapshot, String> {
    let mut session = state
        .session
        .lock()
        .map_err(|_| "session lock poisoned".to_owned())?;
    session
        .set_enabled(enabled)
        .map_err(|error| error.to_string())?;
    publish_control_snapshot(state, &session)
}

pub fn set_preferred_order_funds(value: &str, state: &AppState) -> Result<UiSnapshot, String> {
    let mut session = state
        .session
        .lock()
        .map_err(|_| "session lock poisoned".to_owned())?;
    session
        .set_preferred_funds(value)
        .map_err(|error| error.to_string())?;
    publish_control_snapshot(state, &session)
}

pub fn set_allocation(
    mode: &str,
    value: &str,
    rounding: &str,
    state: &AppState,
) -> Result<UiSnapshot, String> {
    let mode = match mode {
        "fixed" => AllocationMode::Fixed,
        "percent" => AllocationMode::Percent,
        _ => return Err("allocation mode must be fixed or percent".to_owned()),
    };
    let rounding = match rounding {
        "down" => QuantityRounding::Down,
        "nearest" => QuantityRounding::Nearest,
        "up" => QuantityRounding::Up,
        _ => return Err("quantity rounding must be down, nearest, or up".to_owned()),
    };
    let mut session = state
        .session
        .lock()
        .map_err(|_| "session lock poisoned".to_owned())?;
    session
        .set_allocation(mode, value, rounding)
        .map_err(|error| error.to_string())?;
    publish_control_snapshot(state, &session)
}

pub fn request_shutdown(state: &AppState) -> Result<UiSnapshot, String> {
    let mut session = state
        .session
        .lock()
        .map_err(|_| "session lock poisoned".to_owned())?;
    session.shutdown().map_err(|error| error.to_string())?;
    publish_control_snapshot(state, &session)
}

/// One call from the page, by command name with its JSON arguments, answered with JSON.
pub fn call(state: &AppState, command: &str, args: &str) -> Result<String, String> {
    let args: serde_json::Value = serde_json::from_str(args).map_err(|error| error.to_string())?;
    let text = |name: &str| {
        args.get(name)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("{name} is missing"))
    };
    let snapshot = match command {
        "get_ui_contract" => {
            return serde_json::to_string(&get_ui_contract()).map_err(|error| error.to_string());
        }
        "get_snapshot" => get_snapshot(state),
        "set_enabled" => {
            let enabled = args
                .get("enabled")
                .and_then(serde_json::Value::as_bool)
                .ok_or("enabled is missing")?;
            set_enabled(enabled, state)
        }
        "set_allocation" => {
            set_allocation(&text("mode")?, &text("value")?, &text("rounding")?, state)
        }
        "set_preferred_order_funds" => set_preferred_order_funds(&text("value")?, state),
        "request_shutdown" => request_shutdown(state),
        other => Err(format!("unknown command {other}")),
    }?;
    serde_json::to_string(&snapshot).map_err(|error| error.to_string())
}
