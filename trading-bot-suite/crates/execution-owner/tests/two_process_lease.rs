use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use execution_owner::{LeaseError, WriterLease};
use tempfile::tempdir;

const CHILD_MODE: &str = "SUITE_LEASE_TEST_CHILD";
const LEASE_PATH: &str = "SUITE_LEASE_TEST_PATH";
const READY_PATH: &str = "SUITE_LEASE_TEST_READY";
const RELEASE_PATH: &str = "SUITE_LEASE_TEST_RELEASE";

#[test]
fn two_process_writer_lease_allows_exactly_one_owner() {
    if std::env::var_os(CHILD_MODE).is_some() {
        run_child();
        return;
    }

    let directory = tempdir().unwrap();
    let lease_path = directory.path().join("writer.lock");
    let ready_path = directory.path().join("child.ready");
    let release_path = directory.path().join("child.release");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("two_process_writer_lease_allows_exactly_one_owner")
        .arg("--nocapture")
        .env(CHILD_MODE, "1")
        .env(LEASE_PATH, &lease_path)
        .env(READY_PATH, &ready_path)
        .env(RELEASE_PATH, &release_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    wait_for_path(&ready_path);
    match WriterLease::acquire(&lease_path, "parent-profile") {
        Err(LeaseError::Unavailable { owner }) => assert_eq!(owner, "child-profile"),
        other => panic!("second process must be read-only, got {other:?}"),
    }

    std::fs::write(&release_path, b"release").unwrap();
    assert!(child.wait().unwrap().success());
    let parent = WriterLease::acquire(&lease_path, "parent-profile").unwrap();
    assert_eq!(parent.profile_id(), "parent-profile");
}

fn run_child() {
    let lease_path = std::env::var_os(LEASE_PATH).unwrap();
    let ready_path = std::env::var_os(READY_PATH).unwrap();
    let release_path = std::env::var_os(RELEASE_PATH).unwrap();
    let _lease = WriterLease::acquire(lease_path, "child-profile").unwrap();
    std::fs::write(ready_path, b"ready").unwrap();
    wait_for_path(Path::new(&release_path));
}

fn wait_for_path(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !path.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(path.exists(), "timed out waiting for {}", path.display());
}
