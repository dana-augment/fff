use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::git_status_worker::GitStatusWorker;
use crate::shared::SharedFilePicker;

/// Current outcome of filesystem scanning and post-scan indexing.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ScanState {
    /// A scan or post-scan indexing pass is active.
    Warming,
    /// The latest scan and post-scan indexing pass completed successfully.
    Ready,
    /// The latest scan failed before producing a new index.
    Failed(String),
    /// A ready picker was shut down cleanly.
    #[default]
    Stopped,
    /// An active scan was cancelled before completion.
    Cancelled,
}

impl ScanState {
    fn is_terminal(&self) -> bool {
        !matches!(self, Self::Warming)
    }
}

/// Current outcome of filesystem watcher installation and execution.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WatcherState {
    /// Watcher installation is waiting for the initial scan.
    Starting,
    /// The watcher was installed and is running.
    Ready,
    /// Watching was disabled by configuration.
    Disabled,
    /// Watcher installation failed.
    Failed(String),
    /// An installed watcher terminated cleanly.
    #[default]
    Stopped,
    /// Watcher installation or execution was cancelled during startup.
    Cancelled,
}

impl WatcherState {
    fn is_terminal(&self) -> bool {
        !matches!(self, Self::Starting)
    }
}

/// Observable scan and watcher state for a file picker lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FilePickerStatus {
    pub scan: ScanState,
    pub watcher: WatcherState,
}

pub(crate) enum ScanCompletion {
    Ready,
    Failed(String),
    Cancelled,
}

#[derive(Default)]
struct RuntimeState {
    status: FilePickerStatus,
    active_scans: usize,
    watcher_threads: usize,
    git_threads: usize,
    shutdown_requested: bool,
}

struct LifecycleInner {
    state: Mutex<RuntimeState>,
    changed: Condvar,
}

#[derive(Clone)]
pub(crate) struct LifecycleMonitor(Arc<LifecycleInner>);

impl Default for LifecycleMonitor {
    fn default() -> Self {
        Self(Arc::new(LifecycleInner {
            state: Mutex::new(RuntimeState::default()),
            changed: Condvar::new(),
        }))
    }
}

impl LifecycleMonitor {
    pub(crate) fn status(&self) -> FilePickerStatus {
        self.0.state.lock().status.clone()
    }

    pub(crate) fn scan_started(&self, initial: bool, watch: bool) {
        let mut state = self.0.state.lock();
        state.active_scans += 1;
        state.status.scan = if state.shutdown_requested {
            ScanState::Cancelled
        } else {
            ScanState::Warming
        };
        if initial {
            state.status.watcher = if watch {
                if state.shutdown_requested {
                    WatcherState::Cancelled
                } else {
                    WatcherState::Starting
                }
            } else {
                WatcherState::Disabled
            };
        }
        self.0.changed.notify_all();
    }

    pub(crate) fn scan_finished(&self, completion: ScanCompletion, initial: bool) {
        let mut state = self.0.state.lock();
        state.active_scans = state.active_scans.saturating_sub(1);
        if state.active_scans > 0 && !state.shutdown_requested {
            state.status.scan = ScanState::Warming;
        } else if !state.shutdown_requested {
            state.status.scan = match completion {
                ScanCompletion::Ready => ScanState::Ready,
                ScanCompletion::Failed(message) => ScanState::Failed(message),
                ScanCompletion::Cancelled => ScanState::Cancelled,
            };
        }
        if initial
            && matches!(
                state.status.scan,
                ScanState::Failed(_) | ScanState::Cancelled
            )
            && matches!(state.status.watcher, WatcherState::Starting)
        {
            state.status.watcher = if matches!(state.status.scan, ScanState::Cancelled) {
                WatcherState::Cancelled
            } else {
                WatcherState::Stopped
            };
        }
        self.0.changed.notify_all();
    }

    pub(crate) fn watcher_thread_started(&self) {
        let mut state = self.0.state.lock();
        state.watcher_threads += 1;
        self.0.changed.notify_all();
    }

    pub(crate) fn watcher_ready(&self) {
        let mut state = self.0.state.lock();
        if state.shutdown_requested {
            state.status.watcher = WatcherState::Cancelled;
        } else if matches!(state.status.watcher, WatcherState::Starting) {
            state.status.watcher = WatcherState::Ready;
        }
        self.0.changed.notify_all();
    }

    pub(crate) fn watcher_failed(&self, message: String) {
        let mut state = self.0.state.lock();
        state.status.watcher = if state.shutdown_requested {
            WatcherState::Cancelled
        } else {
            WatcherState::Failed(message)
        };
        self.0.changed.notify_all();
    }

    pub(crate) fn watcher_thread_stopped(&self) {
        let mut state = self.0.state.lock();
        state.watcher_threads = state.watcher_threads.saturating_sub(1);
        if matches!(
            state.status.watcher,
            WatcherState::Ready | WatcherState::Starting
        ) {
            state.status.watcher = WatcherState::Stopped;
        }
        self.0.changed.notify_all();
    }

    pub(crate) fn git_thread_started(&self) {
        let mut state = self.0.state.lock();
        state.git_threads += 1;
        self.0.changed.notify_all();
    }

    pub(crate) fn git_thread_stopped(&self) {
        let mut state = self.0.state.lock();
        state.git_threads = state.git_threads.saturating_sub(1);
        self.0.changed.notify_all();
    }

    pub(crate) fn request_shutdown(&self) {
        let mut state = self.0.state.lock();
        state.shutdown_requested = true;
        state.status.scan = match state.status.scan {
            ScanState::Warming => ScanState::Cancelled,
            ScanState::Ready => ScanState::Stopped,
            ref other => other.clone(),
        };
        state.status.watcher = match state.status.watcher {
            WatcherState::Starting => WatcherState::Cancelled,
            WatcherState::Ready => WatcherState::Stopped,
            ref other => other.clone(),
        };
        self.0.changed.notify_all();
    }

    pub(crate) fn wait_for_scan(&self, timeout: Duration) -> Option<ScanState> {
        self.wait_for_value(timeout, |state| {
            state
                .status
                .scan
                .is_terminal()
                .then(|| state.status.scan.clone())
        })
    }

    pub(crate) fn wait_for_watcher(&self, timeout: Duration) -> Option<WatcherState> {
        self.wait_for_value(timeout, |state| {
            state
                .status
                .watcher
                .is_terminal()
                .then(|| state.status.watcher.clone())
        })
    }

    pub(crate) fn wait_for_termination(&self, timeout: Duration) -> bool {
        self.wait_for_value(timeout, |state| {
            (state.active_scans == 0 && state.watcher_threads == 0 && state.git_threads == 0)
                .then_some(())
        })
        .is_some()
    }

    fn wait_for_value<T>(
        &self,
        timeout: Duration,
        value: impl Fn(&RuntimeState) -> Option<T>,
    ) -> Option<T> {
        let started = Instant::now();
        let mut state = self.0.state.lock();
        loop {
            if let Some(value) = value(&state) {
                return Some(value);
            }
            let remaining = timeout.checked_sub(started.elapsed())?;
            if self.0.changed.wait_for(&mut state, remaining).timed_out() && value(&state).is_none()
            {
                return None;
            }
        }
    }
}

/// Owned control plane for a picker started with
/// [`FilePicker::start_with_lifecycle`](crate::FilePicker::start_with_lifecycle).
pub struct FilePickerLifecycle {
    picker: SharedFilePicker,
    cancelled: Arc<AtomicBool>,
    monitor: LifecycleMonitor,
    git_status_worker: Arc<GitStatusWorker>,
}

impl FilePickerLifecycle {
    pub(crate) fn new(
        picker: SharedFilePicker,
        cancelled: Arc<AtomicBool>,
        monitor: LifecycleMonitor,
        git_status_worker: Arc<GitStatusWorker>,
    ) -> Self {
        Self {
            picker,
            cancelled,
            monitor,
            git_status_worker,
        }
    }

    /// Shared picker kept alive by this lifecycle handle.
    pub fn picker(&self) -> &SharedFilePicker {
        &self.picker
    }

    /// Return the latest scan and watcher outcomes.
    pub fn status(&self) -> FilePickerStatus {
        self.monitor.status()
    }

    /// Wait for the active scan to reach a terminal outcome.
    pub fn wait_for_scan(&self, timeout: Duration) -> Option<ScanState> {
        self.monitor.wait_for_scan(timeout)
    }

    /// Wait for watcher installation to reach a terminal outcome.
    pub fn wait_for_watcher(&self, timeout: Duration) -> Option<WatcherState> {
        self.monitor.wait_for_watcher(timeout)
    }

    /// Signal scan, watcher, and git workers to stop without waiting.
    pub fn request_shutdown(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.monitor.request_shutdown();
        self.git_status_worker.signal_shutdown();
    }

    /// Wait until scan, watcher, debouncer, and git worker threads have exited.
    pub fn wait_for_termination(&self, timeout: Duration) -> bool {
        self.monitor.wait_for_termination(timeout)
    }

    /// Signal shutdown and wait for all managed work to terminate.
    pub fn shutdown(&self, timeout: Duration) -> bool {
        self.request_shutdown();
        self.wait_for_termination(timeout)
    }
}

impl Drop for FilePickerLifecycle {
    fn drop(&mut self) {
        self.request_shutdown();
    }
}
