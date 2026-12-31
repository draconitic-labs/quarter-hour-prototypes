//! Desktop control surface using the BTC presentation chrome.
//! On is present, enabled, and live. No second unlock.

use std::sync::Arc;

use anyhow::Context;
use axum::extract::State;
use axum::http::{header, HeaderMap};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use tokio::sync::Mutex;

use super::instance::InstanceLock;
use super::observe;
use super::runtime::{HarvestConfig, HarvestRuntime};
use super::snapshot::UiSnapshot;
use crate::recorder;

#[derive(Clone)]
struct AppState {
    runtime: Arc<Mutex<HarvestRuntime>>,
    control_token: Arc<str>,
}

pub fn run(config: HarvestConfig) -> anyhow::Result<()> {
    let _lock = InstanceLock::acquire().context("single-instance lock")?;
    let worker = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("ui worker runtime")?;
    let record_path = config.record_path.clone();
    let runtime = Arc::new(Mutex::new(
        HarvestRuntime::new(config).context("harvest runtime")?,
    ));
    let listen = worker.block_on(start_server(runtime.clone()))?;
    let recorder = match record_path {
        Some(path) => Some(worker.block_on(recorder::spawn_recorder(
            path,
            4096,
            std::time::Duration::from_secs(1),
        ))?),
        None => None,
    };
    worker.spawn(observe::run_public_loop(runtime, recorder));
    open_window(&format!("http://{listen}/"))
}

async fn start_server(runtime: Arc<Mutex<HarvestRuntime>>) -> anyhow::Result<std::net::SocketAddr> {
    let app = Router::new()
        .route("/", get(index))
        .route("/styles.css", get(styles))
        .route("/app.js", get(script))
        .route("/api/snapshot", get(snapshot))
        .route("/api/on", post(on))
        .route("/api/off", post(off))
        .route("/api/kill", post(kill))
        .route("/api/reconcile", post(reconcile))
        .route("/api/paper/start", post(paper_start))
        .route("/api/paper/stop", post(paper_stop))
        .route("/api/allocation", post(allocation))
        .with_state(AppState {
            runtime,
            control_token: Arc::from(uuid::Uuid::new_v4().to_string()),
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::error!(%error, "harvest ui server stopped");
        }
    });
    Ok(addr)
}

async fn index(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("web/index.html").replace("__CONTROL_TOKEN__", &state.control_token),
    )
}

async fn styles() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        include_str!("web/styles.css"),
    )
}

async fn script() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        include_str!("web/app.js"),
    )
}

async fn snapshot(State(state): State<AppState>) -> Json<UiSnapshot> {
    Json(state.runtime.lock().await.ui_snapshot())
}

fn control_authorized(headers: &HeaderMap, state: &AppState) -> bool {
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let local_host = host.starts_with("127.0.0.1:") || host.starts_with("localhost:");
    let same_origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .is_none_or(|origin| origin == format!("http://{host}"));
    local_host
        && same_origin
        && headers
            .get("x-hype-control-token")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value == state.control_token.as_ref())
}

fn unauthorized() -> Json<serde_json::Value> {
    Json(serde_json::json!({"ok": false, "error": "control request refused"}))
}

async fn on(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    let mut runtime = state.runtime.lock().await;
    match runtime.turn_on() {
        Ok(()) => {
            let _ = runtime.refresh_live_account().await;
            Json(serde_json::json!({"ok": true}))
        }
        Err(error) => Json(serde_json::json!({"ok": false, "error": error.to_string()})),
    }
}

async fn off(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    state.runtime.lock().await.flatten_live_then_off().await;
    Json(serde_json::json!({"ok": true}))
}

async fn kill(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    state.runtime.lock().await.kill().await;
    Json(serde_json::json!({"ok": true}))
}

async fn reconcile(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    match state.runtime.lock().await.reconcile_selected().await {
        Ok(message) => Json(serde_json::json!({"ok": true, "message": message})),
        Err(error) => Json(serde_json::json!({"ok": false, "error": error.to_string()})),
    }
}

async fn paper_start(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    match state.runtime.lock().await.start_paper() {
        Ok(()) => Json(serde_json::json!({"ok": true})),
        Err(error) => Json(serde_json::json!({"ok": false, "error": error.to_string()})),
    }
}

async fn paper_stop(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    state.runtime.lock().await.stop_paper();
    Json(serde_json::json!({"ok": true}))
}

#[derive(Debug, Deserialize)]
struct AllocationBody {
    value: String,
}

async fn allocation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<AllocationBody>,
) -> Json<serde_json::Value> {
    if !control_authorized(&headers, &state) {
        return unauthorized();
    }
    match Decimal::from_str(body.value.trim()) {
        Ok(value) if value > Decimal::ZERO => {
            state.runtime.lock().await.set_allocation(value);
            Json(serde_json::json!({"ok": true}))
        }
        _ => {
            Json(serde_json::json!({"ok": false, "error": "allocation must be a positive decimal"}))
        }
    }
}

fn open_window(url: &str) -> anyhow::Result<()> {
    tracing::info!(%url, "opening harvest window");
    let window = HarvestWindow {
        url: url.to_owned(),
        web: None,
    };
    wisp::run_until_quit(window).map_err(|error| anyhow::anyhow!("window: {error}"))?;
    std::process::exit(0);
}

/// The window: wisp with its wisp-webview add-on, showing the local control page.
struct HarvestWindow {
    url: String,
    web: Option<wisp_webview::Webview>,
}

impl wisp::App for HarvestWindow {
    type Message = wisp_webview::Event;

    fn init(&mut self, cx: &mut wisp::Ctx<wisp_webview::Event>) {
        let options = wisp_webview::WebviewOptions::new("HYPE Harvest", self.url.clone())
            .size(1440.0, 920.0)
            .min_size(960.0, 640.0)
            .background([5, 6, 7, 255])
            .app_id("hype-harvest")
            .incognito(true);
        let origin = self.url.trim_end_matches('/').to_owned();
        let allow = move |url: &str| wisp_webview::same_origin(url, &origin);
        match wisp_webview::Webview::open(options, allow, cx.proxy(), |event| event) {
            Ok(web) => self.web = Some(web),
            Err(error) => {
                tracing::error!(%error, "harvest window");
                cx.quit();
            }
        }
    }

    /// The webview is the only window.
    fn view(&self, _window: wisp::WindowId) -> wisp::ui::Element<wisp_webview::Event> {
        wisp::ui::widgets::text("").into()
    }

    fn update(&mut self, event: wisp_webview::Event, cx: &mut wisp::Ctx<wisp_webview::Event>) {
        match event {
            // As before: closing the window ends the process at once.
            wisp_webview::Event::CloseRequested => {
                std::process::exit(0);
            }
            wisp_webview::Event::Failed(why) => {
                tracing::error!(%why, "harvest window: the web engine");
                cx.quit();
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_requires_local_host_same_origin_and_session_token() {
        let state = AppState {
            runtime: Arc::new(Mutex::new(
                HarvestRuntime::new(HarvestConfig::default()).unwrap(),
            )),
            control_token: Arc::from("session-token"),
        };
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "127.0.0.1:43123".parse().unwrap());
        headers.insert(header::ORIGIN, "http://127.0.0.1:43123".parse().unwrap());
        assert!(!control_authorized(&headers, &state));
        headers.insert("x-hype-control-token", "session-token".parse().unwrap());
        assert!(control_authorized(&headers, &state));
        headers.insert(header::ORIGIN, "https://attacker.invalid".parse().unwrap());
        assert!(!control_authorized(&headers, &state));
    }
}
