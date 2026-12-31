use observer_domain::{ExactMarketIdentity, ManualActionKind};
use observer_runtime::{ObserverConfig, ObserverRuntime, RecordingListItem, UiObserverView};
use rust_decimal::Decimal;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};
use wisp::prelude::*;
use wisp_webview::{same_origin, scheme, Event, Invoke, Webview, WebviewOptions};

async fn refresh_markets(runtime: &ObserverRuntime) -> Result<Vec<ExactMarketIdentity>, String> {
    runtime.refresh_markets().await.map_err(|e| e.to_string())
}

fn list_discovered_markets(runtime: &ObserverRuntime) -> Vec<ExactMarketIdentity> {
    runtime.discovered_markets()
}

async fn select_market(
    emit: &impl Fn(&'static str, String),
    ticker: String,
    runtime: &ObserverRuntime,
) -> Result<u64, String> {
    let generation = runtime
        .select_market(&ticker)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(market) = runtime
        .discovered_markets()
        .into_iter()
        .find(|m| m.ticker == ticker)
    {
        emit(
            tauri_bridge::EVENT_SESSION_CHANGED,
            serde_json::json!({"generation": generation, "market": market}).to_string(),
        );
    }
    if let Some(view) = runtime.current_view() {
        emit(tauri_bridge::EVENT_SNAPSHOT, json(&view));
    }
    Ok(generation)
}

fn get_snapshot(runtime: &ObserverRuntime) -> Option<UiObserverView> {
    runtime.current_view()
}

fn set_evaluation_quantity(value: String, runtime: &ObserverRuntime) -> Result<(), String> {
    let parsed = Decimal::from_str(&value).map_err(|e| e.to_string())?;
    if parsed <= Decimal::ZERO {
        return Err("evaluation quantity must be positive".into());
    }
    runtime.set_evaluation_quantity(parsed);
    Ok(())
}

async fn record_manual_action(
    kind: ManualActionKind,
    price: Option<String>,
    quantity: Option<String>,
    note: Option<String>,
    runtime: &ObserverRuntime,
) -> Result<String, String> {
    let record = runtime
        .record_manual_action(
            kind,
            price
                .as_deref()
                .map(Decimal::from_str)
                .transpose()
                .map_err(|e| e.to_string())?,
            quantity
                .as_deref()
                .map(Decimal::from_str)
                .transpose()
                .map_err(|e| e.to_string())?,
            note,
        )
        .await
        .map_err(|e| e.to_string())?;
    Ok(record.id.to_string())
}

fn list_recordings(runtime: &ObserverRuntime) -> Vec<RecordingListItem> {
    runtime.list_recording_items()
}

async fn start_replay(
    recording: String,
    speed: f64,
    runtime: &ObserverRuntime,
) -> Result<String, String> {
    runtime
        .start_replay(recording, speed)
        .await
        .map_err(|e| e.to_string())
}

fn json<T: Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".into())
}

fn arguments<T: DeserializeOwned>(args: &str) -> Result<T, String> {
    serde_json::from_str(args).map_err(|e| e.to_string())
}

#[derive(Deserialize)]
struct Ticker {
    ticker: String,
}

#[derive(Deserialize)]
struct Quantity {
    value: String,
}

#[derive(Deserialize)]
struct Action {
    kind: ManualActionKind,
    price: Option<String>,
    quantity: Option<String>,
    note: Option<String>,
}

#[derive(Deserialize)]
struct Replay {
    recording: String,
    speed: f64,
}

/// One call from the page, by command name with its JSON arguments, answered with JSON.
async fn call(
    runtime: &ObserverRuntime,
    emit: &impl Fn(&'static str, String),
    command: &str,
    args: &str,
) -> Result<String, String> {
    Ok(match command {
        "refresh_markets" => json(&refresh_markets(runtime).await?),
        "list_discovered_markets" => json(&list_discovered_markets(runtime)),
        "select_market" => {
            let Ticker { ticker } = arguments(args)?;
            json(&select_market(emit, ticker, runtime).await?)
        }
        "get_snapshot" => json(&get_snapshot(runtime)),
        "set_evaluation_quantity" => {
            let Quantity { value } = arguments(args)?;
            set_evaluation_quantity(value, runtime)?;
            "null".into()
        }
        "record_manual_action" => {
            let Action {
                kind,
                price,
                quantity,
                note,
            } = arguments(args)?;
            json(&record_manual_action(kind, price, quantity, note, runtime).await?)
        }
        "list_recordings" => json(&list_recordings(runtime)),
        "start_replay" => {
            let Replay { recording, speed } = arguments(args)?;
            json(&start_replay(recording, speed, runtime).await?)
        }
        other => return Err(format!("unknown command {other}")),
    })
}

/// The built frontend, embedded by build.rs.
const UI: scheme::Files = include!(concat!(env!("OUT_DIR"), "/ui_files.rs"));
const CSP: &str = "default-src 'self'; connect-src 'self' http://127.0.0.1:17420; img-src 'self' data:; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com data:; script-src 'self'";
/// The launcher's `StartupWMClass`, and the page's scheme.
const APP_ID: &str = "kalshi-manual-swing-observer-desktop";

#[derive(Clone)]
enum Msg {
    Web(Event),
    Answered(u64, Result<String, String>),
    /// An event for the page: its name and its JSON payload.
    Emit(&'static str, String),
}

struct Observer {
    tokio: tokio::runtime::Runtime,
    runtime: Arc<ObserverRuntime>,
    web: Option<Webview>,
}

impl App for Observer {
    type Message = Msg;

    fn init(&mut self, cx: &mut Ctx<Msg>) {
        let publisher = self.runtime.clone();
        self.tokio.spawn({
            let publisher = publisher.clone();
            async move {
                if let Err(error) = publisher.refresh_markets().await {
                    tracing::warn!(%error, "initial live discovery failed");
                }
                if let Some(ticker) = publisher.preferred_ticker() {
                    let _ = publisher.select_market(&ticker).await;
                }
                let mut refresh = tokio::time::interval(Duration::from_secs(60));
                refresh.tick().await;
                loop {
                    refresh.tick().await;
                    if let Err(error) = publisher.refresh_markets().await {
                        tracing::warn!(%error, "discovery refresh failed");
                    }
                }
            }
        });
        self.tokio.spawn({
            let publisher = publisher.clone();
            async move {
                let mut roll = tokio::time::interval(Duration::from_secs(1));
                loop {
                    roll.tick().await;
                    if let Err(error) = publisher.roll_if_expired().await {
                        tracing::warn!(%error, "market roll failed");
                    }
                }
            }
        });
        let proxy = cx.proxy();
        self.tokio.spawn(async move {
            let mut last_sig = String::new();
            let mut last_emit = Instant::now();
            let mut interval = tokio::time::interval(Duration::from_millis(80));
            loop {
                interval.tick().await;
                if let Some(view) = publisher.current_view() {
                    let sig = format!("{}:{}:{}", view.generation, view.ticker, view.action);
                    let urgent = sig != last_sig;
                    if urgent || last_emit.elapsed() >= Duration::from_millis(200) {
                        last_sig = sig;
                        last_emit = Instant::now();
                        proxy.send(Msg::Emit(tauri_bridge::EVENT_SNAPSHOT, json(&view)));
                    }
                }
            }
        });
        let options =
            WebviewOptions::new("Kalshi 15m Manual Swing Observer", scheme::url(APP_ID, "/"))
                .size(1480.0, 920.0)
                .min_size(760.0, 600.0)
                .app_id(APP_ID)
                .incognito(true)
                .scheme(APP_ID, scheme::serve(UI, Some(CSP)));
        let origin = scheme::origin(APP_ID);
        let allow = move |url: &str| same_origin(url, &origin);
        match Webview::open(options, allow, cx.proxy(), Msg::Web) {
            Ok(web) => self.web = Some(web),
            Err(error) => {
                tracing::error!(%error, "observer window");
                cx.quit();
            }
        }
    }

    /// The webview is the only window.
    fn view(&self, _window: WindowId) -> Element<Msg> {
        text("").into()
    }

    fn update(&mut self, msg: Msg, cx: &mut Ctx<Msg>) {
        match msg {
            Msg::Web(Event::Invoke(Invoke {
                id, command, args, ..
            })) => {
                let runtime = self.runtime.clone();
                let proxy = cx.proxy();
                self.tokio.spawn(async move {
                    let emit = |name, payload| proxy.send(Msg::Emit(name, payload));
                    let answer = call(&runtime, &emit, &command, &args).await;
                    proxy.send(Msg::Answered(id, answer));
                });
            }
            Msg::Web(Event::CloseRequested) => {
                if let Some(web) = &mut self.web {
                    web.close();
                }
            }
            Msg::Web(Event::Closed) => cx.quit(),
            Msg::Web(Event::Failed(why)) => tracing::error!(%why, "the web engine"),
            Msg::Web(_) => {}
            Msg::Answered(id, answer) => {
                let Some(web) = &self.web else { return };
                match answer {
                    Ok(json) => web.resolve(id, &json),
                    Err(message) => web.reject(id, &json(&message)),
                }
            }
            Msg::Emit(name, payload) => {
                if let Some(web) = &self.web {
                    web.eval(&format!(
                        "window.dispatchEvent(new CustomEvent({}, {{ detail: {payload} }}))",
                        json(name)
                    ));
                }
            }
        }
    }
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let root = ObserverConfig::discover_workspace_root();
    let _ = std::env::set_current_dir(&root);
    let mut config = ObserverConfig::load_or_default(root.join("config/example.toml"));
    // Keep session tapes next to the project so replay can see the
    // same recordings directory as the HTTP observer, not a hidden
    // XDG app-data split that made existing sessions disappear.
    config.application.recordings_directory = root.join("recordings");
    tracing::info!(root = %root.display(), "observer workspace");
    if config.kalshi_credentials().is_some() {
        tracing::info!(
            "Kalshi read credentials present; selected-market websocket will be attempted"
        );
    } else {
        tracing::info!("no Kalshi read credentials; public REST discovery remains required");
    }
    let tokio = tokio::runtime::Runtime::new().expect("observer async runtime");
    let (runtime, worker) = tokio.block_on(async { ObserverRuntime::start(config) });
    std::mem::forget(worker);
    let app = Observer {
        tokio,
        runtime,
        web: None,
    };
    if let Err(error) = wisp::run_until_quit(app) {
        tracing::error!(%error, "observer window");
        std::process::exit(1);
    }
}
