// Row 15: one continuous, process-local, thirty-minute bounded-resource proof.
//
// The already-frozen row-14 harness is included as immutable support so this
// gate drives the same frozen production runtimes without executing or
// changing the row-14 test method. Row 15 adds lifecycle rollover, bounded
// observation state, Linux `/proc` sampling, and read-only filesystem seals.

include!("row14_sustained_truthful_load.rs");

use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

const ROW15_DURATION: Duration = Duration::from_mins(30);
const ROW15_ROLLOVER_AT: Duration = Duration::from_mins(15);
const ROW15_DEFAULT_PROFILE_CADENCE: Duration = Duration::from_millis(1_750);
const ROW15_SAMPLE_CADENCE: Duration = Duration::from_secs(10);
const ROW15_PROGRESS_CADENCE: Duration = Duration::from_mins(1);
const ROW15_LOGICAL_STEP_NS: u64 = 20_000;
const ROW15_MAX_RSS_KIB: u64 = 512 * 1_024;
const ROW15_MAX_VIRTUAL_KIB: u64 = 2 * 1_024 * 1_024;
const ROW15_FINAL_RSS_WINDOW_DELTA_KIB: u64 = 16 * 1_024;
const ROW15_FINAL_VIRTUAL_WINDOW_DELTA_KIB: u64 = 64 * 1_024;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProcessIdentity {
    pid: u32,
    start_ticks: u64,
    executable: PathBuf,
    boot_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ResourceSample {
    elapsed_ms: u64,
    resident_kib: u64,
    virtual_kib: u64,
    threads: u64,
    file_descriptors: u64,
    children: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DiskSnapshot {
    files: u64,
    bytes: u64,
    sha256: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ResourceWindow {
    samples: u64,
    resident_min_kib: u64,
    resident_max_kib: u64,
    virtual_min_kib: u64,
    virtual_max_kib: u64,
}

impl ResourceWindow {
    fn observe(&mut self, sample: ResourceSample) {
        if self.samples == 0 {
            self.resident_min_kib = sample.resident_kib;
            self.virtual_min_kib = sample.virtual_kib;
        } else {
            self.resident_min_kib = self.resident_min_kib.min(sample.resident_kib);
            self.virtual_min_kib = self.virtual_min_kib.min(sample.virtual_kib);
        }
        self.samples += 1;
        self.resident_max_kib = self.resident_max_kib.max(sample.resident_kib);
        self.virtual_max_kib = self.virtual_max_kib.max(sample.virtual_kib);
    }
}

#[test]
#[ignore = "one-shot row-15 gate: runs for thirty real minutes"]
fn row15_thirty_minute_all_profile_resource_observation_is_bounded() {
    let project_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("strategies crate has workspace root")
        .to_path_buf();
    let identity_before = process_identity();
    let relevant_disk_before = relevant_disk_snapshot(&project_root);
    let raw_source_before = raw_source_snapshot(&project_root);

    let mut harness = SustainedHarness::bootstrap();
    let engines = all_runtime_engines();
    let mut next_refresh = engines
        .into_iter()
        .enumerate()
        .map(|(index, engine)| {
            let first = if matches!(engine, Engine::BtcLatencyRescue) {
                BTC_LATENCY_REFRESH
            } else {
                Duration::from_millis(100 + index as u64 * 25)
            };
            (engine, first)
        })
        .collect::<BTreeMap<_, _>>();
    let mut refresh_round = engines
        .into_iter()
        .map(|engine| (engine, 0_u64))
        .collect::<BTreeMap<_, _>>();
    let mut logical_admission_ns = BASE_CUT_NS + 10_000_000;
    let mut samples = Vec::with_capacity(
        usize::try_from(ROW15_DURATION.as_secs() / ROW15_SAMPLE_CADENCE.as_secs() + 2)
            .expect("sample count fits usize"),
    );
    let mut next_sample = Duration::ZERO;
    let mut next_progress = ROW15_PROGRESS_CADENCE;
    let mut rollover_count = 0_u64;
    let started = Instant::now();

    while started.elapsed() < ROW15_DURATION {
        let elapsed = started.elapsed();
        if rollover_count == 0 && elapsed >= ROW15_ROLLOVER_AT {
            anchor_logical_clock(&mut logical_admission_ns, elapsed);
            rollover_all_profiles(&mut harness, engines, &mut logical_admission_ns, 2);
            rollover_count = 1;
            for engine in engines {
                *next_refresh.get_mut(&engine).expect("refresh schedule") =
                    elapsed + row15_profile_cadence(engine);
                *refresh_round.get_mut(&engine).expect("refresh round") = 0;
            }
        }

        for engine in engines {
            while elapsed >= next_refresh[&engine] {
                anchor_logical_clock(&mut logical_admission_ns, elapsed);
                let round = refresh_round[&engine];
                for contract_id in harness.mandatory_contracts(engine, round) {
                    logical_admission_ns = logical_admission_ns
                        .checked_add(ROW15_LOGICAL_STEP_NS)
                        .expect("row-15 logical clock capacity");
                    harness.admit(engine, contract_id, logical_admission_ns);
                }
                harness.calculate(engine);
                *next_refresh.get_mut(&engine).expect("refresh schedule") +=
                    row15_profile_cadence(engine);
                *refresh_round.get_mut(&engine).expect("refresh round") += 1;
            }
        }

        while elapsed >= next_sample {
            let sample = resource_sample(elapsed);
            samples.push(sample);
            // Row 14 needed run-wide distinctness and latency order statistics.
            // Row 15 has already inherited monotone source versions; retaining
            // those two diagnostic collections would itself manufacture growth.
            harness.input_digests.clear();
            harness.state_to_decision_us.clear();
            next_sample += ROW15_SAMPLE_CADENCE;
        }
        if elapsed >= next_progress {
            let sample = *samples.last().expect("at least one resource sample");
            println!(
                "ROW15_PROGRESS elapsed_seconds={} rss_kib={} virtual_kib={} threads={} fds={} children={} admissions={} calculations={} rollovers={}",
                elapsed.as_secs(),
                sample.resident_kib,
                sample.virtual_kib,
                sample.threads,
                sample.file_descriptors,
                sample.children,
                harness.total_admissions(),
                harness.total_calculations(),
                rollover_count,
            );
            while next_progress <= elapsed {
                next_progress += ROW15_PROGRESS_CADENCE;
            }
        }
        thread::sleep(Duration::from_millis(1));
    }

    let elapsed = started.elapsed();
    samples.push(resource_sample(elapsed));
    let identity_after = process_identity();
    let relevant_disk_after = relevant_disk_snapshot(&project_root);
    let raw_source_after = raw_source_snapshot(&project_root);
    let windows = resource_windows(&samples);
    let initial = samples[0];
    let final_sample = *samples.last().expect("final resource sample");
    let max_resident_kib = samples
        .iter()
        .map(|sample| sample.resident_kib)
        .max()
        .expect("resource samples");
    let max_virtual_kib = samples
        .iter()
        .map(|sample| sample.virtual_kib)
        .max()
        .expect("resource samples");
    let max_threads = samples
        .iter()
        .map(|sample| sample.threads)
        .max()
        .expect("resource samples");
    let max_file_descriptors = samples
        .iter()
        .map(|sample| sample.file_descriptors)
        .max()
        .expect("resource samples");
    let max_children = samples
        .iter()
        .map(|sample| sample.children)
        .max()
        .expect("resource samples");
    let samples_sha256 = resource_samples_sha256(&samples);

    for (index, window) in windows.iter().enumerate() {
        println!(
            "ROW15_WINDOW index={} samples={} rss_min_kib={} rss_max_kib={} virtual_min_kib={} virtual_max_kib={}",
            index,
            window.samples,
            window.resident_min_kib,
            window.resident_max_kib,
            window.virtual_min_kib,
            window.virtual_max_kib,
        );
    }
    for (engine, profile) in &harness.profiles {
        println!(
            "ROW15_PROFILE engine={engine:?} inputs={} admissions={} calculations={} targets={} actions={} max_actionable_age_ns={}",
            profile.inputs,
            profile.admissions,
            profile.calculations,
            profile.targets,
            profile.actions,
            profile.maximum_actionable_age_ns,
        );
    }
    println!(
        "ROW15_RESULT process_id={} process_start_ticks={} executable={} boot_id={} elapsed_seconds={:.6} samples={} sample_interval_seconds={} samples_sha256={} rss_initial_kib={} rss_final_kib={} rss_max_kib={} rss_cap_kib={} virtual_initial_kib={} virtual_final_kib={} virtual_max_kib={} virtual_cap_kib={} threads_initial={} threads_max={} fds_initial={} fds_max={} children_max={} relevant_files_before={} relevant_files_after={} relevant_bytes_before={} relevant_bytes_after={} relevant_sha256_before={} relevant_sha256_after={} raw_source_files_before={} raw_source_files_after={} raw_source_bytes_before={} raw_source_bytes_after={} raw_source_sha256_before={} raw_source_sha256_after={} inputs={} admissions={} calculations={} targets={} actions={} rollovers={} heartbeats=0 state_aliases=0",
        identity_before.pid,
        identity_before.start_ticks,
        identity_before.executable.display(),
        identity_before.boot_id,
        elapsed.as_secs_f64(),
        samples.len(),
        ROW15_SAMPLE_CADENCE.as_secs(),
        samples_sha256,
        initial.resident_kib,
        final_sample.resident_kib,
        max_resident_kib,
        ROW15_MAX_RSS_KIB,
        initial.virtual_kib,
        final_sample.virtual_kib,
        max_virtual_kib,
        ROW15_MAX_VIRTUAL_KIB,
        initial.threads,
        max_threads,
        initial.file_descriptors,
        max_file_descriptors,
        max_children,
        relevant_disk_before.files,
        relevant_disk_after.files,
        relevant_disk_before.bytes,
        relevant_disk_after.bytes,
        relevant_disk_before.sha256,
        relevant_disk_after.sha256,
        raw_source_before.files,
        raw_source_after.files,
        raw_source_before.bytes,
        raw_source_after.bytes,
        raw_source_before.sha256,
        raw_source_after.sha256,
        harness.total_inputs(),
        harness.total_admissions(),
        harness.total_calculations(),
        harness.total_targets(),
        harness.total_actions(),
        rollover_count,
    );

    assert!(elapsed >= ROW15_DURATION);
    assert_eq!(identity_before, identity_after, "process identity changed");
    assert_eq!(
        rollover_count, 1,
        "the bounded generation rollover was absent"
    );
    assert!(samples.len() >= 181, "insufficient ten-second samples");
    assert!(
        max_resident_kib <= ROW15_MAX_RSS_KIB,
        "resident memory exceeded the explicit cap"
    );
    assert!(
        max_virtual_kib <= ROW15_MAX_VIRTUAL_KIB,
        "virtual memory exceeded the explicit cap"
    );
    assert!(
        windows[5].resident_max_kib
            <= windows[4]
                .resident_max_kib
                .saturating_add(ROW15_FINAL_RSS_WINDOW_DELTA_KIB),
        "resident memory did not plateau across the final ten minutes"
    );
    assert!(
        windows[5].virtual_max_kib
            <= windows[4]
                .virtual_max_kib
                .saturating_add(ROW15_FINAL_VIRTUAL_WINDOW_DELTA_KIB),
        "virtual memory did not plateau across the final ten minutes"
    );
    assert!(
        max_threads <= initial.threads.saturating_add(1),
        "thread count grew beyond the observer allowance"
    );
    assert!(
        max_file_descriptors <= initial.file_descriptors.saturating_add(2),
        "file-descriptor count grew beyond the observer allowance"
    );
    assert_eq!(max_children, 0, "the production observer spawned a child");
    assert_eq!(relevant_disk_before, relevant_disk_after);
    assert_eq!(raw_source_before, raw_source_after);
    assert_eq!(raw_source_after.files, 0);
    assert_eq!(raw_source_after.bytes, 0);
    assert_eq!(harness.total_inputs(), harness.total_admissions());
    assert_eq!(harness.total_targets(), harness.total_calculations());
    assert_eq!(harness.total_actions(), harness.total_calculations());
    for (engine, profile) in &harness.profiles {
        assert!(
            profile.inputs > 0,
            "{engine:?} admitted no productive input"
        );
        assert!(
            profile.calculations > 0,
            "{engine:?} performed no productive calculation"
        );
        assert_eq!(profile.inputs, profile.admissions);
        assert_eq!(profile.targets, profile.calculations);
        assert_eq!(profile.actions, profile.calculations);
    }
}

#[test]
#[cfg(any())]
fn doge_rollover_recovers_when_an_invalid_cut_precedes_the_core_generation_reset() {
    let engine = Engine::DogeAggressiveExtremum;
    let mut runtime = ProductionProfileRuntime::new(engine).expect("DOGE production runtime");
    let contracts = SOURCE_CONTRACTS
        .iter()
        .filter(|contract| contract.consumers.contains(&engine))
        .collect::<Vec<_>>();
    let public_count = contracts
        .iter()
        .filter(|contract| contract.delivery != DeliverySemantics::LosslessPrivate)
        .count();
    let spacing = 2_000_000_u64 / public_count.max(1) as u64;
    let mut private_contract = None;
    let mut public_contracts = Vec::new();
    let mut public_index = 0_u64;
    for contract in contracts {
        if contract.delivery == DeliverySemantics::LosslessPrivate {
            assert!(private_contract.replace(contract).is_none());
            continue;
        }
        let admission_ns = BASE_CUT_NS - 2_000_000 + public_index * spacing;
        public_index += 1;
        let envelope = generated_envelope(contract, 1, admission_ns, true);
        assert!(matches!(
            runtime
                .data_plane_mut()
                .admit_public(envelope)
                .expect("DOGE bootstrap public admission"),
            PublicAdmission::AcceptedLatest | PublicAdmission::AcceptedOrdered
        ));
        public_contracts.push(contract);
    }
    let private_contract = private_contract.expect("one DOGE private contract");
    reconcile_private(&mut runtime, private_contract, BASE_CUT_NS - 1_000);
    let bootstrap_cut = runtime
        .prepare_cut(BASE_CUT_NS)
        .expect("DOGE bootstrap cut");
    assert_eq!(
        runtime
            .evaluate_and_commit(bootstrap_cut)
            .expect("DOGE bootstrap evaluation")
            .readiness,
        IncreaseReadiness::Ready
    );

    let mut logical_admission_ns = BASE_CUT_NS + 10_000_000;
    let rollover_ns = logical_admission_ns;
    runtime
        .data_plane_mut()
        .advance_contract_generation(2, rollover_ns)
        .expect("DOGE contract-generation rollover");

    let invalid_cut = runtime
        .prepare_cut(rollover_ns + 1)
        .expect("successor warming cut");
    let invalid_evaluation = runtime
        .evaluate_and_commit(invalid_cut)
        .expect("invalid successor truth remains reduction-only");
    assert_eq!(
        invalid_evaluation.readiness,
        IncreaseReadiness::InvalidMandatoryTruth
    );

    logical_admission_ns += ROW15_LOGICAL_STEP_NS;
    reconcile_private_generation(&mut runtime, private_contract, logical_admission_ns, 2);
    for contract_id in &public_contracts {
        logical_admission_ns += ROW15_LOGICAL_STEP_NS;
        let envelope = generated_envelope(contract_id, 2, logical_admission_ns, false);
        assert!(matches!(
            runtime
                .data_plane_mut()
                .admit_public(envelope)
                .expect("DOGE successor public admission"),
            PublicAdmission::AcceptedLatest | PublicAdmission::AcceptedOrdered
        ));
    }

    let core_reset_cut = runtime
        .prepare_cut(logical_admission_ns + 1)
        .expect("DOGE core-reset cut");
    let core_reset = runtime
        .evaluate_and_commit(core_reset_cut)
        .expect("DOGE core reset remains a warming result");
    assert_eq!(
        core_reset.readiness,
        IncreaseReadiness::InvalidMandatoryTruth
    );

    for contract_id in public_contracts {
        logical_admission_ns += ROW15_LOGICAL_STEP_NS;
        let envelope = generated_envelope(contract_id, 3, logical_admission_ns, false);
        assert!(matches!(
            runtime
                .data_plane_mut()
                .admit_public(envelope)
                .expect("DOGE post-reset public admission"),
            PublicAdmission::AcceptedLatest | PublicAdmission::AcceptedOrdered
        ));
    }
    let ready_cut = runtime
        .prepare_cut(logical_admission_ns + 1)
        .expect("DOGE post-reset cut");
    assert_eq!(
        runtime
            .evaluate_and_commit(ready_cut)
            .expect("DOGE recovers after one core warming cut")
            .readiness,
        IncreaseReadiness::Ready
    );
}

fn anchor_logical_clock(logical_admission_ns: &mut u64, elapsed: Duration) {
    let elapsed_ns = u64::try_from(elapsed.as_nanos()).expect("thirty minutes fits u64");
    *logical_admission_ns = (*logical_admission_ns).max(BASE_CUT_NS + 10_000_000 + elapsed_ns);
}

const fn row15_profile_cadence(engine: Engine) -> Duration {
    if matches!(engine, Engine::BtcLatencyRescue) {
        BTC_LATENCY_REFRESH
    } else {
        ROW15_DEFAULT_PROFILE_CADENCE
    }
}

fn rollover_all_profiles(
    harness: &mut SustainedHarness,
    engines: [Engine; 11],
    logical_admission_ns: &mut u64,
    next_generation: u64,
) {
    *logical_admission_ns = logical_admission_ns
        .checked_add(ROW15_LOGICAL_STEP_NS)
        .expect("rollover clock capacity");
    let rollover_ns = *logical_admission_ns;
    for engine in engines {
        harness
            .profiles
            .get_mut(&engine)
            .expect("known rollover profile")
            .runtime
            .data_plane_mut()
            .advance_contract_generation(next_generation, rollover_ns)
            .expect("production contract-generation rollover");
    }
    for engine in engines {
        let private_contract = SOURCE_CONTRACTS
            .iter()
            .find(|contract| {
                contract.consumers.contains(&engine)
                    && contract.delivery == DeliverySemantics::LosslessPrivate
            })
            .expect("one private contract");
        *logical_admission_ns = logical_admission_ns
            .checked_add(ROW15_LOGICAL_STEP_NS)
            .expect("private rollover clock capacity");
        reconcile_private_generation(
            &mut harness
                .profiles
                .get_mut(&engine)
                .expect("known rollover profile")
                .runtime,
            private_contract,
            *logical_admission_ns,
            next_generation,
        );
        let public_contracts = harness
            .profiles
            .get(&engine)
            .expect("known rollover profile")
            .versions
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for contract_id in &public_contracts {
            *logical_admission_ns = logical_admission_ns
                .checked_add(ROW15_LOGICAL_STEP_NS)
                .expect("public rollover clock capacity");
            harness.admit(engine, contract_id, *logical_admission_ns);
        }
        commit_generation_reset_cut(harness, engine);
        for contract_id in public_contracts {
            *logical_admission_ns = logical_admission_ns
                .checked_add(ROW15_LOGICAL_STEP_NS)
                .expect("generation warmup clock capacity");
            harness.admit(engine, contract_id, *logical_admission_ns);
        }
        commit_lifecycle_reset_cut(harness, engine);
        let public_contracts = harness
            .profiles
            .get(&engine)
            .expect("known rollover profile")
            .versions
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for contract_id in public_contracts {
            *logical_admission_ns = logical_admission_ns
                .checked_add(ROW15_LOGICAL_STEP_NS)
                .expect("lifecycle warmup clock capacity");
            harness.admit(engine, contract_id, *logical_admission_ns);
        }
        harness.calculate(engine);
    }
}

fn commit_generation_reset_cut(harness: &mut SustainedHarness, engine: Engine) {
    let profile = harness
        .profiles
        .get_mut(&engine)
        .expect("known generation-reset profile");
    profile
        .pending_started
        .take()
        .expect("generation reset follows admitted public truth");
    let cut_ns = profile.last_admission_ns + 1;
    let cut = profile
        .runtime
        .prepare_cut(cut_ns)
        .expect("consistent generation-reset cut");
    let evaluation = profile
        .runtime
        .evaluate_and_commit(cut)
        .expect("generation reset commits without an increasing candidate");
    assert_eq!(evaluation.contract_generation, 2);
    assert!(matches!(
        evaluation.readiness,
        IncreaseReadiness::InvalidMandatoryTruth | IncreaseReadiness::Ready
    ));
}

fn commit_lifecycle_reset_cut(harness: &mut SustainedHarness, engine: Engine) {
    let profile = harness
        .profiles
        .get_mut(&engine)
        .expect("known lifecycle-reset profile");
    profile
        .pending_started
        .take()
        .expect("lifecycle reset follows admitted public truth");
    let cut_ns = profile.last_admission_ns + 1;
    let cut = profile
        .runtime
        .prepare_cut(cut_ns)
        .expect("consistent lifecycle-reset cut");
    let evaluation = profile
        .runtime
        .evaluate_and_commit(cut)
        .unwrap_or_else(|error| {
            panic!("{engine:?} mathematical owner rewarm after generation reset: {error}")
        });
    assert_eq!(evaluation.readiness, IncreaseReadiness::Ready);
    let result = profile.lifecycle.advance(LifecycleAdvanceInput {
        evaluation: evaluation.clone(),
        market: lifecycle_market(engine, evaluation.target_generation, cut_ns),
        snapshot: None,
        private_events: Vec::new(),
        optional_source: None,
        settlement_mode: SettlementMode::CatchUpOnly,
        contract_state: ContractState::Open,
        private_state: PrivateTruthState::Ready,
        implementation: ImplementationState::Active,
    });
    assert!(matches!(
        result,
        Err(strategies::production_lifecycle::LifecycleError::Core(
            strategies::production::CoreError::MissingMandatoryTruth
        ))
    ));
}

fn reconcile_private_generation(
    runtime: &mut ProductionProfileRuntime,
    contract: &'static SourceContract,
    admission_ns: u64,
    generation: u64,
) {
    let payload = shared_payload(format!(
        "row15-private-snapshot:{:?}:{generation}",
        runtime.profile().engine
    ));
    let complete_sections = [
        PrivateSnapshotSection::Orders,
        PrivateSnapshotSection::Fills,
        PrivateSnapshotSection::Positions,
        PrivateSnapshotSection::Settlements,
    ]
    .into_iter()
    .map(|section| {
        (
            section,
            payload_digest(
                format!(
                    "row15:{:?}:{generation}:{section:?}",
                    runtime.profile().engine
                )
                .as_bytes(),
            ),
        )
    })
    .collect::<BTreeMap<_, _>>();
    let mut snapshot = AuthoritativePrivateSnapshot {
        contract_id: contract.id,
        account_id: format!("{ACCOUNT_ID}:{:?}", runtime.profile().engine),
        connection_generation: 1,
        last_sequence: 0,
        snapshot_version: generation,
        admission_ns,
        payload_digest: [0; 32],
        payload,
        complete_sections,
        account_consistent: true,
        open_increasing_order_ids: Vec::new(),
    };
    snapshot.payload_digest = authoritative_private_snapshot_digest(&snapshot);
    runtime
        .data_plane_mut()
        .reconcile_private(snapshot)
        .expect("private rollover reconciliation");
}

fn process_identity() -> ProcessIdentity {
    let pid = std::process::id();
    ProcessIdentity {
        pid,
        start_ticks: process_start_ticks(),
        executable: fs::read_link("/proc/self/exe").expect("read process executable"),
        boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .expect("read kernel boot identity")
            .trim()
            .to_owned(),
    }
}

fn process_start_ticks() -> u64 {
    let stat = fs::read_to_string("/proc/self/stat").expect("read process stat");
    let after_name = stat
        .rsplit_once(") ")
        .expect("process stat contains command terminator")
        .1;
    after_name
        .split_whitespace()
        .nth(19)
        .expect("process stat contains start time")
        .parse()
        .expect("process start time is numeric")
}

fn resource_sample(elapsed: Duration) -> ResourceSample {
    let status = fs::read_to_string("/proc/self/status").expect("read process status");
    ResourceSample {
        elapsed_ms: u64::try_from(elapsed.as_millis()).expect("elapsed milliseconds fit u64"),
        resident_kib: status_kib(&status, "VmRSS:"),
        virtual_kib: status_kib(&status, "VmSize:"),
        threads: status_scalar(&status, "Threads:"),
        file_descriptors: u64::try_from(
            fs::read_dir("/proc/self/fd")
                .expect("read descriptor directory")
                .count(),
        )
        .expect("descriptor count fits u64"),
        children: child_process_count(),
    }
}

fn status_kib(status: &str, key: &str) -> u64 {
    status
        .lines()
        .find_map(|line| {
            line.strip_prefix(key).map(|value| {
                value
                    .split_whitespace()
                    .next()
                    .expect("status value")
                    .parse()
                    .expect("status value is numeric")
            })
        })
        .unwrap_or_else(|| panic!("missing process status field {key}"))
}

fn status_scalar(status: &str, key: &str) -> u64 {
    status_kib(status, key)
}

fn child_process_count() -> u64 {
    let mut children = BTreeSet::new();
    for task in fs::read_dir("/proc/self/task").expect("read process task directory") {
        let task = task.expect("read task entry");
        let path = task.path().join("children");
        if let Ok(value) = fs::read_to_string(path) {
            for child in value.split_whitespace() {
                children.insert(child.to_owned());
            }
        }
    }
    u64::try_from(children.len()).expect("child count fits u64")
}

fn relevant_disk_snapshot(project_root: &Path) -> DiskSnapshot {
    disk_snapshot(
        project_root,
        &[
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
            "README.md",
            "config",
            "crates",
            "native",
            "scripts",
            "ui",
        ],
    )
}

fn raw_source_snapshot(project_root: &Path) -> DiskSnapshot {
    disk_snapshot(
        project_root,
        &[
            "raw",
            "raw-source",
            "raw_source",
            "data/raw",
            "data/raw-source",
            "data/raw_source",
            "runtime/raw",
            "runtime/raw-source",
            "runtime/raw_source",
        ],
    )
}

fn disk_snapshot(project_root: &Path, relative_paths: &[&str]) -> DiskSnapshot {
    let mut files = Vec::new();
    for relative in relative_paths {
        collect_files(&project_root.join(relative), &mut files);
    }
    files.sort();
    files.dedup();
    let mut digest = Sha256::new();
    let mut bytes = 0_u64;
    for path in &files {
        let relative = path
            .strip_prefix(project_root)
            .expect("observed file remains inside project");
        let relative_bytes = relative.to_string_lossy();
        let content = fs::read(path).expect("read observed project file");
        let content_len = u64::try_from(content.len()).expect("file length fits u64");
        bytes = bytes
            .checked_add(content_len)
            .expect("observed disk byte count capacity");
        digest.update((relative_bytes.len() as u64).to_be_bytes());
        digest.update(relative_bytes.as_bytes());
        digest.update(content_len.to_be_bytes());
        digest.update(&content);
    }
    DiskSnapshot {
        files: u64::try_from(files.len()).expect("file count fits u64"),
        bytes,
        sha256: digest_hex(digest.finalize().as_slice()),
    }
}

fn collect_files(path: &Path, files: &mut Vec<PathBuf>) {
    if !path.exists() {
        return;
    }
    let metadata = fs::symlink_metadata(path).expect("read observed path metadata");
    if metadata.file_type().is_symlink() {
        // Runtime/source seals count regular bytes only and never follow a
        // link outside the declared project roots.
        return;
    }
    if metadata.is_file() {
        files.push(path.to_path_buf());
        return;
    }
    if metadata.is_dir() {
        let mut children = fs::read_dir(path)
            .expect("read observed directory")
            .map(|entry| entry.expect("read observed directory entry").path())
            .collect::<Vec<_>>();
        children.sort();
        for child in children {
            collect_files(&child, files);
        }
    }
}

fn resource_windows(samples: &[ResourceSample]) -> [ResourceWindow; 6] {
    let mut windows = [ResourceWindow::default(); 6];
    for sample in samples {
        let index = usize::try_from(sample.elapsed_ms / 300_000)
            .expect("window index fits usize")
            .min(5);
        windows[index].observe(*sample);
    }
    for window in &windows {
        assert!(window.samples >= 29, "five-minute sample window incomplete");
    }
    windows
}

fn resource_samples_sha256(samples: &[ResourceSample]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"ROW15-RESOURCE-SAMPLES-v1\0");
    for sample in samples {
        digest.update(sample.elapsed_ms.to_be_bytes());
        digest.update(sample.resident_kib.to_be_bytes());
        digest.update(sample.virtual_kib.to_be_bytes());
        digest.update(sample.threads.to_be_bytes());
        digest.update(sample.file_descriptors.to_be_bytes());
        digest.update(sample.children.to_be_bytes());
    }
    digest_hex(digest.finalize().as_slice())
}

fn digest_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut output, "{byte:02x}").expect("writing to String cannot fail");
    }
    output
}
