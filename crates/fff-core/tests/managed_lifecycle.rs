use std::fs;
use std::process::Command;
use std::time::Duration;

use fff_search::{
    ContentReadStrategy, FFFMode, FilePicker, FilePickerOptions, ScanState, SharedFilePicker,
    SharedFrecency, WatcherState,
};
use tempfile::TempDir;

fn seed_git_repo(base: &std::path::Path) {
    fs::create_dir_all(base.join("src")).unwrap();
    for index in 0..500 {
        fs::write(
            base.join("src").join(format!("file_{index}.rs")),
            format!("pub fn item_{index}() {{}}\n"),
        )
        .unwrap();
    }
    let status = Command::new("git")
        .args(["init", "--quiet"])
        .current_dir(base)
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn managed_shutdown_awaits_scan_watcher_and_git_threads() {
    let tmp = TempDir::new().unwrap();
    seed_git_repo(tmp.path());
    let shared_picker = SharedFilePicker::default();
    let lifecycle = FilePicker::start_with_lifecycle(
        shared_picker.clone(),
        SharedFrecency::default(),
        FilePickerOptions {
            base_path: tmp.path().to_string_lossy().to_string(),
            mode: FFFMode::Neovim,
            watch: true,
            ..Default::default()
        },
        ContentReadStrategy::Buffered,
    )
    .unwrap();

    assert_eq!(
        lifecycle.wait_for_scan(Duration::from_secs(15)),
        Some(ScanState::Ready)
    );
    assert_eq!(
        lifecycle.wait_for_watcher(Duration::from_secs(5)),
        Some(WatcherState::Ready)
    );
    assert!(lifecycle.shutdown(Duration::from_secs(10)));

    let status = lifecycle.status();
    assert_eq!(status.scan, ScanState::Stopped);
    assert_eq!(status.watcher, WatcherState::Stopped);
    assert_eq!(
        shared_picker
            .read()
            .unwrap()
            .as_ref()
            .unwrap()
            .content_read_strategy(),
        ContentReadStrategy::Buffered
    );
}

#[test]
fn synchronous_scan_failure_is_observable() {
    let tmp = TempDir::new().unwrap();
    let base_path = tmp.path().to_path_buf();
    let mut picker = FilePicker::new(FilePickerOptions {
        base_path: base_path.to_string_lossy().to_string(),
        watch: false,
        ..Default::default()
    })
    .unwrap();
    tmp.close().unwrap();

    assert!(picker.collect_files().is_err());
    assert!(matches!(picker.status().scan, ScanState::Failed(_)));
}

#[test]
fn dropping_lifecycle_requests_nonblocking_shutdown() {
    let tmp = TempDir::new().unwrap();
    seed_git_repo(tmp.path());
    let shared_picker = SharedFilePicker::default();
    let lifecycle = FilePicker::start_with_lifecycle(
        shared_picker,
        SharedFrecency::default(),
        FilePickerOptions {
            base_path: tmp.path().to_string_lossy().to_string(),
            watch: true,
            ..Default::default()
        },
        ContentReadStrategy::Buffered,
    )
    .unwrap();

    drop(lifecycle);
    std::thread::sleep(Duration::from_millis(100));
}
