mod btc_source_mesh;
mod commands;
mod live_observation;
mod production_runtime;
mod projection;
mod supervisor;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use commands::AppState;
use std::sync::{Arc, mpsc};
use supervisor::Session;

use wisp::prelude::*;
use wisp_webview::{Event, Invoke, Webview, WebviewOptions, same_origin, scheme};

#[derive(Debug, Parser)]
#[command(name = "kalshi-crypto-bot", about = "Kalshi crypto bot")]
#[allow(clippy::struct_excessive_bools)]
struct Cli {
    #[arg(long)]
    profile: PathBuf,
    #[arg(long)]
    read_only_smoke: bool,
    #[arg(long)]
    read_only_observe_seconds: Option<u64>,
    #[arg(long)]
    fake_lifecycle_smoke: bool,
    #[arg(long)]
    simulation: bool,
    /// Trade with real money. Without it the bot simulates.
    #[arg(long, conflicts_with = "simulation")]
    live: bool,
    #[arg(long)]
    funded_live_test_seconds: Option<u64>,
    #[arg(long, default_value = "0.10")]
    funded_live_test_funds: String,
    #[arg(long)]
    funded_live_test_evidence: Option<PathBuf>,
    #[arg(long)]
    funded_live_require_fill: bool,
    #[arg(long)]
    funded_live_through_active_close: bool,
    #[arg(long)]
    funded_live_wait_for_fresh_contract: bool,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let funded_requested = cli.funded_live_test_seconds.is_some()
        || cli.funded_live_test_evidence.is_some()
        || cli.funded_live_require_fill
        || cli.funded_live_through_active_close
        || cli.funded_live_wait_for_fresh_contract;
    if funded_requested {
        let requested_profile = bot_domain::BotProfile::load(&cli.profile)
            .context("could not read requested bot profile")?;
        anyhow::ensure!(
            !bot_domain::is_selected_leg_profile(
                &requested_profile.stable_id,
                &requested_profile.strategy_id,
            ),
            "selected-three funded observation is archival and cannot launch; use the normal desktop bot with the independent evaluator"
        );
    }
    let read_only = cli.read_only_smoke || cli.read_only_observe_seconds.is_some();
    anyhow::ensure!(
        !(read_only && (cli.simulation || cli.fake_lifecycle_smoke)),
        "read-only production smoke and simulation modes are mutually exclusive"
    );
    anyhow::ensure!(
        !(cli.read_only_smoke && cli.read_only_observe_seconds.is_some()),
        "choose either the bounded read-only smoke or timed read-only observation"
    );
    anyhow::ensure!(
        cli.funded_live_test_seconds.is_some() == cli.funded_live_test_evidence.is_some(),
        "funded live test seconds and evidence path must be supplied together"
    );
    anyhow::ensure!(
        cli.funded_live_test_seconds.is_none() || (!read_only && !cli.fake_lifecycle_smoke),
        "funded observation is mutually exclusive with legacy smoke modes"
    );
    anyhow::ensure!(
        !cli.funded_live_through_active_close || cli.funded_live_test_seconds.is_some(),
        "through-active-close requires a funded observation"
    );
    anyhow::ensure!(
        !cli.funded_live_wait_for_fresh_contract || cli.funded_live_through_active_close,
        "wait-for-fresh-contract requires a funded observation through the active close"
    );
    let session = if cli.simulation
        || cli.fake_lifecycle_smoke
        || !(cli.live || read_only || funded_requested)
    {
        Session::bootstrap_simulation(&cli.profile)
    } else if read_only {
        Session::bootstrap_read_only(&cli.profile)
    } else {
        Session::bootstrap(&cli.profile)
    }
    .context("could not bootstrap selected bot profile")?;
    if let (Some(seconds), Some(evidence)) = (
        cli.funded_live_test_seconds,
        cli.funded_live_test_evidence.as_deref(),
    ) {
        anyhow::ensure!(seconds > 0, "funded live test duration must be positive");
        return live_observation::run(
            session,
            &cli.profile,
            evidence,
            &cli.funded_live_test_funds,
            seconds,
            cli.funded_live_require_fill,
            cli.funded_live_through_active_close,
            cli.funded_live_wait_for_fresh_contract,
        );
    }
    if let Some(seconds) = cli.read_only_observe_seconds {
        anyhow::ensure!(
            seconds > 0,
            "read-only observation duration must be positive"
        );
        let mut session = session;
        let poll_interval = session.recommended_poll_interval();
        session.start_source_tasks();
        let readiness_started = std::time::Instant::now();
        let mut ready = false;
        while readiness_started.elapsed() < std::time::Duration::from_secs(30) {
            std::thread::sleep(std::time::Duration::from_millis(100));
            session.poll();
            let snapshot = session.snapshot();
            if snapshot.runtime == "ReadyOff"
                && snapshot.source_ready
                && snapshot.private_stream_ready
                && snapshot.fault.is_none()
                && !snapshot.unowned_position_conflict
                && snapshot.ownership_ambiguity == bot_domain::Ambiguity::None
            {
                ready = true;
                break;
            }
        }
        if !ready {
            session.stop_source_tasks();
            let snapshot = session.snapshot();
            anyhow::bail!(
                "read-only observation did not reach ready state: runtime={} source_ready={} private_ready={} fault={}",
                snapshot.runtime,
                snapshot.source_ready,
                snapshot.private_stream_ready,
                snapshot.fault.as_deref().unwrap_or("none"),
            );
        }

        let started = std::time::Instant::now();
        let mut sample_count = 0_u64;
        let mut decision_changes = 0_u64;
        let mut nonflat_samples = 0_u64;
        let mut side_samples = BTreeMap::<String, u64>::new();
        let mut faults = BTreeSet::<String>::new();
        let mut recent_decisions = VecDeque::new();
        let mut previous_decision = None;
        while started.elapsed() < std::time::Duration::from_secs(seconds) {
            std::thread::sleep(poll_interval);
            session.poll();
            let snapshot = session.snapshot();
            sample_count = sample_count.saturating_add(1);
            let side = format!("{:?}", snapshot.desired_side).to_lowercase();
            *side_samples.entry(side).or_default() += 1;
            if snapshot.desired_side != bot_domain::TargetSide::Flat {
                nonflat_samples = nonflat_samples.saturating_add(1);
            }
            if let Some(fault) = &snapshot.fault {
                faults.insert(fault.clone());
            }
            if previous_decision != Some(snapshot.decision_version) {
                previous_decision = Some(snapshot.decision_version);
                decision_changes = decision_changes.saturating_add(1);
                if recent_decisions.len() >= 32 {
                    recent_decisions.pop_front();
                }
                recent_decisions.push_back(serde_json::json!({
                    "decision_version": snapshot.decision_version,
                    "side": snapshot.desired_side,
                    "expected_net_micros": snapshot.expected_net.raw(),
                    "quantity_centicontracts": snapshot.computed_quantity.map(bot_domain::QuantityCenticontracts::raw),
                    "reason": snapshot.strategy_reason,
                }));
            }
        }
        session.stop_source_tasks();
        let final_snapshot = session.snapshot();
        println!(
            "{}",
            serde_json::to_string(&serde_json::json!({
                "kind": "read_only_strategy_observation",
                "profile_id": final_snapshot.profile_id,
                "duration_seconds": seconds,
                "sample_count": sample_count,
                "decision_change_count": decision_changes,
                "nonflat_sample_count": nonflat_samples,
                "side_samples": side_samples,
                "faults": faults,
                "recent_decisions": recent_decisions,
                "final_snapshot": final_snapshot,
            }))
            .context("could not serialize read-only observation")?
        );
        return Ok(());
    }
    if cli.fake_lifecycle_smoke {
        let mut session = session;
        let started = std::time::Instant::now();
        loop {
            std::thread::sleep(std::time::Duration::from_millis(50));
            session.poll();
            let snapshot = session.snapshot();
            if snapshot.runtime == "ReadyOff"
                && snapshot.source_ready
                && snapshot.private_stream_ready
                && snapshot.fault.is_none()
            {
                break;
            }
            anyhow::ensure!(
                started.elapsed() < std::time::Duration::from_secs(7),
                "fake lifecycle did not converge: profile={} runtime={} source_ready={} private_ready={} fault={}",
                snapshot.profile_id,
                snapshot.runtime,
                snapshot.source_ready,
                snapshot.private_stream_ready,
                snapshot.fault.as_deref().unwrap_or("none"),
            );
        }
        session
            .set_enabled(true)
            .context("fake lifecycle On failed")?;
        std::thread::sleep(std::time::Duration::from_millis(60));
        session.poll();
        session
            .set_enabled(false)
            .context("fake lifecycle Off failed")?;
        let cleanup_started = std::time::Instant::now();
        while !session.is_clean_for_exit()
            && cleanup_started.elapsed() < std::time::Duration::from_secs(2)
        {
            std::thread::sleep(std::time::Duration::from_millis(50));
            session.poll();
        }
        anyhow::ensure!(
            session.is_clean_for_exit(),
            "fake lifecycle did not return to a clean Off state"
        );
        println!(
            "{}",
            serde_json::to_string(&session.snapshot())
                .context("could not serialize fake lifecycle snapshot")?
        );
        return Ok(());
    }
    if cli.read_only_smoke {
        let mut session = session;
        session.start_source_tasks();
        // Require at least one full freshness horizon, then allow bounded
        // websocket startup variance. A clean process exit while still
        // Connecting is not a passed production read-only smoke.
        let mut accepted = None;
        for sample in 0..150 {
            std::thread::sleep(std::time::Duration::from_millis(200));
            session.poll();
            if sample >= 29 {
                let snapshot = session.snapshot();
                if snapshot.runtime == "ReadyOff"
                    && !snapshot.enabled
                    && snapshot.source_ready
                    && snapshot.private_stream_ready
                    && snapshot.fault.is_none()
                    && !snapshot.unowned_position_conflict
                    && snapshot.ownership_ambiguity == bot_domain::Ambiguity::None
                {
                    accepted = Some(snapshot);
                    break;
                }
            }
        }
        session.stop_source_tasks();
        let snapshot = accepted.ok_or_else(|| {
            let observed = session.snapshot();
            anyhow::anyhow!(
                "read-only smoke did not converge: profile={} runtime={} source_ready={} private_ready={} ambiguity={:?} conflict={} fault={}",
                observed.profile_id,
                observed.runtime,
                observed.source_ready,
                observed.private_stream_ready,
                observed.ownership_ambiguity,
                observed.unowned_position_conflict,
                observed.fault.as_deref().unwrap_or("none"),
            )
        })?;
        println!(
            "{}",
            serde_json::to_string(&snapshot).context("could not serialize read-only snapshot")?
        );
        return Ok(());
    }
    let window_title = if !cli.live {
        format!("{} — Simulation", session.profile.display_name)
    } else {
        session.profile.display_name.clone()
    };
    let app = Bot {
        app_id: format!("kalshi-{}", session.profile.stable_id),
        title: window_title,
        state: Arc::new(AppState::new(session)),
        jobs: None,
        web: None,
    };
    wisp::run_until_quit(app)
        .map_err(|error| anyhow::anyhow!("the window exited with an error: {error}"))?;
    Ok(())
}

/// The interface, built in by build.rs.
const UI: scheme::Files = include!(concat!(env!("OUT_DIR"), "/ui_files.rs"));
const CSP: &str = "default-src 'self'; connect-src 'none'; img-src 'self' data:; style-src 'self'; script-src 'self'; object-src 'none'; base-uri 'none'; frame-src 'none'; form-action 'none'";
/// The page's scheme.
const SCHEME: &str = "kalshi-crypto-bot";

/// Work for the session's thread, which takes it in order, one at a time, as the page sent it.
enum Job {
    Call(u64, String, String),
    Close,
}

#[derive(Clone)]
enum Msg {
    Web(Event),
    Answered(u64, Result<String, String>),
    /// Closing ran the shutdown path; the window closes only if it left the session clean.
    CloseChecked(bool),
}

struct Bot {
    /// The launcher's name, `kalshi-<profile>`, so the desktop shows the profile's icon.
    app_id: String,
    title: String,
    state: Arc<AppState>,
    jobs: Option<mpsc::Sender<Job>>,
    web: Option<Webview>,
}

impl App for Bot {
    type Message = Msg;

    fn init(&mut self, cx: &mut Ctx<Msg>) {
        let (jobs, queue) = mpsc::channel();
        let state = self.state.clone();
        let proxy = cx.proxy();
        std::thread::spawn(move || {
            for job in queue {
                proxy.send(match job {
                    Job::Call(id, command, args) => {
                        Msg::Answered(id, commands::call(&state, &command, &args))
                    }
                    Job::Close => {
                        Msg::CloseChecked(state.session.lock().is_ok_and(|mut session| {
                            let _ = session.shutdown();
                            session.is_clean_for_exit()
                        }))
                    }
                });
            }
        });
        self.jobs = Some(jobs);
        let options = WebviewOptions::new(&self.title, scheme::url(SCHEME, "/"))
            .size(1024.0, 700.0)
            .min_size(800.0, 600.0)
            .background([0x00, 0x00, 0x00, 0xff])
            .app_id(&self.app_id)
            .incognito(true)
            .scheme(SCHEME, scheme::serve(UI, Some(CSP)));
        let origin = scheme::origin(SCHEME);
        let allow = move |url: &str| same_origin(url, &origin);
        match Webview::open(options, allow, cx.proxy(), Msg::Web) {
            Ok(web) => self.web = Some(web),
            Err(error) => {
                eprintln!("{}: {error}", self.title);
                cx.quit();
            }
        }
    }

    /// The webview is the only window.
    fn view(&self, _window: WindowId) -> Element<Msg> {
        text("").into()
    }

    fn update(&mut self, msg: Msg, cx: &mut Ctx<Msg>) {
        let Some(web) = &mut self.web else { return };
        let send = |job| {
            if let Some(jobs) = &self.jobs {
                let _ = jobs.send(job);
            }
        };
        match msg {
            // The header: drag it to move the window.
            Msg::Web(Event::Invoke(Invoke { id, command, .. })) if command == "window_drag" => {
                web.start_drag();
                web.resolve(id, "null");
            }
            Msg::Web(Event::Invoke(Invoke {
                id, command, args, ..
            })) => send(Job::Call(id, command, args)),
            Msg::Web(Event::CloseRequested) => send(Job::Close),
            Msg::CloseChecked(clean) => {
                if clean {
                    web.close();
                }
            }
            Msg::Web(Event::Closed) => cx.quit(),
            Msg::Web(Event::Failed(why)) => eprintln!("{}: the web engine: {why}", self.title),
            Msg::Web(_) => {}
            Msg::Answered(id, Ok(json)) => web.resolve(id, &json),
            Msg::Answered(id, Err(message)) => {
                web.reject(id, &serde_json::Value::String(message).to_string());
            }
        }
    }
}
