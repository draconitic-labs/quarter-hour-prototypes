//! Desktop control surface using the BTC presentation chrome.
//! On is present, enabled, and live. No second unlock.

use std::sync::Arc;

use anyhow::Context;
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use tao::event::{Event, WindowEvent};
use tao::event_loop::{ControlFlow, EventLoop};
use tao::window::WindowBuilder;
use tokio::sync::Mutex;
use wry::WebViewBuilder;

use super::instance::InstanceLock;
use super::observe;
use super::runtime::{HarvestConfig, HarvestRuntime};
use super::snapshot::UiSnapshot;

#[derive(Clone)]
struct AppState {
    runtime: Arc<Mutex<HarvestRuntime>>,
}

pub fn run() -> anyhow::Result<()> {
    let _lock = InstanceLock::acquire().context("single-instance lock")?;
    let worker = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("ui worker runtime")?;
    let runtime = Arc::new(Mutex::new(
        HarvestRuntime::new(HarvestConfig::default()).context("harvest runtime")?,
    ));
    let listen = worker.block_on(start_server(runtime.clone()))?;
    worker.spawn(observe::run_public_loop(runtime));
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
        .with_state(AppState { runtime });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::error!(%error, "harvest ui server stopped");
        }
    });
    Ok(addr)
}

async fn index() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("web/index.html"),
    )
}

async fn styles() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], include_str!("web/styles.css"))
}

async fn script() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        include_str!("web/app.js"),
    )
}

async fn snapshot(State(state): State<AppState>) -> Json<UiSnapshot> {
    Json(state.runtime.lock().await.ui_snapshot())
}

async fn on(State(state): State<AppState>) -> Json<serde_json::Value> {
    let mut runtime = state.runtime.lock().await;
    match runtime.turn_on() {
        Ok(()) => {
            let _ = runtime.refresh_live_account().await;
            Json(serde_json::json!({"ok": true}))
        }
        Err(error) => Json(serde_json::json!({"ok": false, "error": error.to_string()})),
    }
}

async fn off(State(state): State<AppState>) -> Json<serde_json::Value> {
    state.runtime.lock().await.flatten_live_then_off().await;
    Json(serde_json::json!({"ok": true}))
}

async fn kill(State(state): State<AppState>) -> Json<serde_json::Value> {
    state.runtime.lock().await.kill().await;
    Json(serde_json::json!({"ok": true}))
}

async fn reconcile(State(state): State<AppState>) -> Json<serde_json::Value> {
    match state.runtime.lock().await.reconcile_selected().await {
        Ok(message) => Json(serde_json::json!({"ok": true, "message": message})),
        Err(error) => Json(serde_json::json!({"ok": false, "error": error.to_string()})),
    }
}

async fn paper_start(State(state): State<AppState>) -> Json<serde_json::Value> {
    match state.runtime.lock().await.start_paper() {
        Ok(()) => Json(serde_json::json!({"ok": true})),
        Err(error) => Json(serde_json::json!({"ok": false, "error": error.to_string()})),
    }
}

async fn paper_stop(State(state): State<AppState>) -> Json<serde_json::Value> {
    state.runtime.lock().await.stop_paper();
    Json(serde_json::json!({"ok": true}))
}

#[derive(Debug, Deserialize)]
struct AllocationBody {
    value: String,
}

async fn allocation(
    State(state): State<AppState>,
    Json(body): Json<AllocationBody>,
) -> Json<serde_json::Value> {
    match Decimal::from_str(body.value.trim()) {
        Ok(value) if value > Decimal::ZERO => {
            state.runtime.lock().await.set_allocation(value);
            Json(serde_json::json!({"ok": true}))
        }
        _ => Json(serde_json::json!({"ok": false, "error": "allocation must be a positive decimal"})),
    }
}

fn open_window(url: &str) -> anyhow::Result<()> {
    tracing::info!(%url, "opening harvest window");
    let event_loop = EventLoop::new();
    let window = WindowBuilder::new()
        .with_title("HYPE Harvest")
        .with_inner_size(tao::dpi::LogicalSize::new(1440.0, 920.0))
        .with_min_inner_size(tao::dpi::LogicalSize::new(960.0, 640.0))
        .build(&event_loop)
        .context("window")?;
    let builder = WebViewBuilder::new()
        .with_url(url)
        .with_background_color((5, 6, 7, 255));

    // On Linux, build(&window) creates a detached surface. Attach into the
    // default GTK vbox so the page actually paints in this window.
    #[cfg(target_os = "linux")]
    let _webview = {
        use tao::platform::unix::WindowExtUnix;
        use wry::WebViewBuilderExtUnix;
        let vbox = window
            .default_vbox()
            .ok_or_else(|| anyhow::anyhow!("gtk vbox missing"))?;
        builder.build_gtk(vbox).context("webview gtk")?
    };
    #[cfg(not(target_os = "linux"))]
    let _webview = builder.build(&window).context("webview")?;

    event_loop.run(move |event, _, control_flow| {
        *control_flow = ControlFlow::Wait;
        if let Event::WindowEvent {
            event: WindowEvent::CloseRequested,
            ..
        } = event
        {
            *control_flow = ControlFlow::Exit;
        }
    });
}
