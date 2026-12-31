use anyhow::Result;
use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    response::{sse::Event, Html, Sse},
    routing::{get, post},
    Json, Router,
};
use futures_util::stream::{self, Stream};
use observer_domain::ManualActionKind;
use observer_runtime::{ObserverConfig, ObserverRuntime, UiObserverView};
use rand::RngCore;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::{convert::Infallible, net::SocketAddr, str::FromStr, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tower_http::{
    cors::{AllowOrigin, CorsLayer},
    services::ServeDir,
};

#[derive(Clone)]
struct AppState {
    runtime: Arc<ObserverRuntime>,
    session_token: String,
}

#[derive(Deserialize)]
struct SelectBody {
    ticker: String,
}

#[derive(Deserialize)]
struct QuantityBody {
    value: String,
}

#[derive(Deserialize)]
struct JournalBody {
    kind: ManualActionKind,
    note: Option<String>,
}

#[derive(Deserialize)]
struct ReplayQuery {
    recording: String,
    speed: Option<f64>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env().add_directive("info".parse()?),
        )
        .init();

    let root = ObserverConfig::discover_workspace_root();
    let mut config = ObserverConfig::load_or_default(root.join("config/example.toml"));
    config.application.recordings_directory = root.join("recordings");
    let (runtime, worker) = ObserverRuntime::start(config);
    std::mem::forget(worker);
    let warmup = runtime.clone();
    tokio::spawn(async move {
        let mut ticks: u64 = 0;
        loop {
            // Discovery can be slower; expiry roll must be prompt so a closed
            // book cannot sit on screen showing 0¢ for a full poll interval.
            if ticks.is_multiple_of(15) {
                if let Err(error) = warmup.refresh_markets().await {
                    tracing::warn!(%error, "discovery failed");
                }
            }
            match warmup.roll_if_expired().await {
                Ok(Some(ticker)) => tracing::info!(ticker, "selected current public market"),
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "market roll failed"),
            }
            ticks = ticks.saturating_add(1);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });

    let dist = root.join("apps/desktop/frontend/dist");
    let session_token = random_session_token();
    let state = AppState {
        runtime,
        session_token,
    };
    let api = Router::new()
        .route("/api/session", get(session))
        .route("/api/markets", get(markets).post(refresh))
        .route("/api/select", post(select))
        .route("/api/snapshot", get(snapshot))
        .route("/api/events", get(events))
        .route("/api/quantity", post(quantity))
        .route("/api/journal", post(journal))
        .route("/api/recordings", get(recordings))
        .route("/api/replay", post(replay));

    let app = if dist.join("index.html").exists() {
        api.fallback_service(ServeDir::new(dist).append_index_html_on_directories(true))
    } else {
        api.route("/", get(missing_frontend))
    }
    .layer(local_cors())
    .with_state(state);

    let addr = SocketAddr::from(([127, 0, 0, 1], 17420));
    tracing::info!("manual swing observer at http://{addr}");
    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn missing_frontend() -> Html<&'static str> {
    Html("<html><body style='background:#070a0f;color:#edf3fb;font-family:sans-serif;padding:40px'><h1>Frontend build missing</h1><p>Run <code>npm --prefix apps/desktop/frontend run build</code> then relaunch.</p></body></html>")
}

async fn markets(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(serde_json::to_value(state.runtime.discovered_markets()).unwrap_or_default())
}

async fn session(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({"token": state.session_token}))
}

async fn refresh(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    require_session(&headers, &state.session_token)?;
    let markets = state.runtime.refresh_markets().await.map_err(internal)?;
    Ok(Json(serde_json::to_value(markets).unwrap_or_default()))
}

async fn select(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SelectBody>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    require_session(&headers, &state.session_token)?;
    if body.ticker.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "unknown market ticker".into()));
    }
    let generation = state
        .runtime
        .select_market(&body.ticker)
        .await
        .map_err(client_or_internal)?;
    Ok(Json(
        serde_json::json!({"generation": generation, "ticker": body.ticker}),
    ))
}

async fn snapshot(State(state): State<AppState>) -> Json<Option<UiObserverView>> {
    Json(state.runtime.current_view())
}

async fn events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let runtime = state.runtime.clone();
    let stream = stream::unfold(runtime, |runtime| async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let payload = runtime
            .current_view()
            .and_then(|view| serde_json::to_string(&view).ok())
            .unwrap_or_else(|| "null".into());
        Some((Ok::<_, Infallible>(Event::default().data(payload)), runtime))
    });
    Sse::new(stream)
}

async fn quantity(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<QuantityBody>,
) -> Result<(), (StatusCode, String)> {
    require_session(&headers, &state.session_token)?;
    let parsed =
        Decimal::from_str(&body.value).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    if parsed <= Decimal::ZERO {
        return Err((
            StatusCode::BAD_REQUEST,
            "evaluation quantity must be positive".into(),
        ));
    }
    state.runtime.set_evaluation_quantity(parsed);
    Ok(())
}

async fn journal(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<JournalBody>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    require_session(&headers, &state.session_token)?;
    let Json(body) = body.map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("malformed journal kind: {err}"),
        )
    })?;
    let record = state
        .runtime
        .record_manual_action(body.kind, None, None, body.note)
        .await
        .map_err(client_or_internal)?;
    Ok(Json(serde_json::json!({"id": record.id})))
}

async fn recordings(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(serde_json::to_value(state.runtime.list_recording_items()).unwrap_or_default())
}

async fn replay(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ReplayQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    require_session(&headers, &state.session_token)?;
    let message = state
        .runtime
        .start_replay(query.recording, query.speed.unwrap_or(8.0))
        .await
        .map_err(client_or_internal)?;
    Ok(Json(serde_json::json!({"status": message})))
}

fn require_session(headers: &HeaderMap, expected: &str) -> Result<(), (StatusCode, String)> {
    match headers
        .get("x-observer-session")
        .and_then(|value| value.to_str().ok())
    {
        Some(got) if got == expected => Ok(()),
        _ => Err((
            StatusCode::UNAUTHORIZED,
            "missing or invalid local session".into(),
        )),
    }
}

fn local_cors() -> CorsLayer {
    let origins = [
        "http://127.0.0.1:17420",
        "http://localhost:17420",
        "http://127.0.0.1:1420",
        "http://localhost:1420",
        "tauri://localhost",
        "http://tauri.localhost",
        "https://tauri.localhost",
    ];
    CorsLayer::new()
        .allow_origin(AllowOrigin::list(
            origins
                .into_iter()
                .map(|origin| origin.parse::<HeaderValue>().expect("origin")),
        ))
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([
            header::CONTENT_TYPE,
            HeaderName::from_static("x-observer-session"),
        ])
}

fn random_session_token() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn client_or_internal(error: anyhow::Error) -> (StatusCode, String) {
    if let Some(replay) = error.downcast_ref::<replay::ReplayError>() {
        return (StatusCode::BAD_REQUEST, replay.to_string());
    }
    let message = error.to_string();
    if message.contains("unknown market ticker")
        || message.contains("evaluation quantity")
        || message.contains("JSONL filename")
        || message.contains("unsupported")
        || message.contains("legacy")
        || message.contains("schema_version")
    {
        return (StatusCode::BAD_REQUEST, message);
    }
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal observer error".into(),
    )
}

fn internal(error: anyhow::Error) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}
