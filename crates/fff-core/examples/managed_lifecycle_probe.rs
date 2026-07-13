use std::time::{Duration, Instant};

use fff_search::{
    ContentReadStrategy, FFFMode, FilePicker, FilePickerOptions, GrepMode, GrepSearchOptions,
    QueryParser, ScanState, SharedFilePicker, SharedFrecency, WatcherState,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base_path = std::env::args().nth(1).unwrap_or_else(|| ".".into());
    let pattern = std::env::args().nth(2).unwrap_or_else(|| "fn".into());
    let shared_picker = SharedFilePicker::default();
    let started = Instant::now();
    let lifecycle = FilePicker::start_with_lifecycle(
        shared_picker.clone(),
        SharedFrecency::noop(),
        FilePickerOptions {
            base_path,
            enable_mmap_cache: true,
            enable_content_indexing: true,
            mode: FFFMode::Ai,
            watch: true,
            ..Default::default()
        },
        ContentReadStrategy::Buffered,
    )?;

    let scan = lifecycle
        .wait_for_scan(Duration::from_secs(120))
        .ok_or("scan timed out")?;
    let watcher = lifecycle
        .wait_for_watcher(Duration::from_secs(30))
        .ok_or("watcher startup timed out")?;
    if scan != ScanState::Ready || watcher != WatcherState::Ready {
        return Err(format!("startup failed: scan={scan:?}, watcher={watcher:?}").into());
    }

    let (files, matches, termination, cached_mmaps) = {
        let guard = shared_picker.read()?;
        let picker = guard.as_ref().ok_or("picker missing")?;
        let query = QueryParser::default().parse(&pattern);
        let result = picker.grep(
            &query,
            &GrepSearchOptions {
                max_file_size: 16 * 1024 * 1024,
                page_limit: 100,
                time_budget_ms: 10_000,
                mode: GrepMode::PlainText,
                ..Default::default()
            },
        );
        (
            picker.live_file_count(),
            result.matches.len(),
            result.termination,
            picker
                .cache_budget()
                .cached_count
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    };

    let shutdown = lifecycle.shutdown(Duration::from_secs(30));
    println!(
        "files={files} matches={matches} termination={termination:?} cached_mmaps={cached_mmaps} elapsed_ms={} shutdown={shutdown} status={:?}",
        started.elapsed().as_millis(),
        lifecycle.status(),
    );
    if !shutdown {
        return Err("lifecycle shutdown timed out".into());
    }
    Ok(())
}
