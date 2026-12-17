//! Shared progress bar and download-progress types for mediapm CLIs.
//!
//! Crate consumers that want graphical progress bars enable the `progress`
//! feature (which pulls in `indicatif`). The conductor library avoids this
//! dependency — it receives progress via [`ProgressCallback`] closures.

mod byte_budget;
mod download;
/// Stdout progress-frame protocol helpers.
mod frame;
mod multi_item_budget;

pub use byte_budget::ByteBudget;
pub use download::{
    DownloadProgressSnapshot, ProgressCallback, ProviderPhase, ProviderProgressCallback,
    ProviderProgressSnapshot, ProviderProgressState,
};
pub use frame::{MEDIAPM_PROGRESS_PREFIX, frame_progress_json, parse_progress_frame};
pub use multi_item_budget::MultiItemBudget;

#[cfg(feature = "progress")]
use std::sync::Arc;

// Graphical progress bar types (only with `progress` feature)

#[cfg(feature = "progress")]
mod inner;

#[cfg(feature = "progress")]
pub use inner::{
    DebugSlotState, DebugTickSnapshot, DimensionSource, HasOverall, MIN_BAR_WIDTH, NoOverall,
    PrefixComponents, ProgressBarHandle, ProgressDebugSink, ProgressRenderer, ProgressScreen,
    ProgressTerminal, ProgressTerminalBuilder, RealTerminalSource, RealTimeSource, RenderStyle,
    RowStyle, StatusCount, SuffixComponents, TestDimensionSource, TestTimeSource, TimeSource,
    TrackSnapshot, TrackStatus, render_finalizing_word, render_status_marker, row_style,
    strip_ansi, visible_width,
};

// Shared API traits for dependency injection (feature-gated)

#[cfg(feature = "progress")]
mod traits;
#[cfg(feature = "progress")]
pub use traits::{BarStyle, ProgressBarApi, ProgressScreenApi};

// Client-defined truncation contract (feature-gated)

#[cfg(feature = "progress")]
mod truncation;
#[cfg(feature = "progress")]
pub use truncation::{
    BarLabelTruncation, Brackets, Join, Segment, Shrink, fit_segments, front_tail,
    render_colored_tally,
};

// Comparing two rendered frames without pinning the spinner's phase (feature-gated)

#[cfg(feature = "progress")]
mod frame_match;
#[cfg(feature = "progress")]
pub use frame_match::{assert_frames_match, spinner_glyphs};

// Recording types for test assertions (feature-gated)

/// Recording progress operations for test assertions.
///
/// Provides [`RecordingProgressTracker`] and [`RecordingTrackedHandle`], which
/// record all operations into a shared log without any visual output, and
/// [`BarId`] plus [`RecordedProgressOp`], which carry the bar an operation came
/// from.
#[cfg(feature = "progress")]
pub mod recording;
#[cfg(feature = "progress")]
pub use recording::{
    BarId, ProgressOp, RecordedProgressOp, RecordingProgressTracker, RecordingTrackedHandle,
};

// Trait impls for recording types

#[cfg(feature = "progress")]
impl ProgressBarApi for recording::RecordingTrackedHandle {
    fn advance(&self, delta: u64) {
        recording::RecordingTrackedHandle::advance(self, delta);
    }
    fn begin_finalizing(&self) {
        recording::RecordingTrackedHandle::begin_finalizing(self);
    }
    fn finish_success(&self) {
        recording::RecordingTrackedHandle::finish_success(self);
    }
    fn finish_error(&self) {
        recording::RecordingTrackedHandle::finish_error(self);
    }
    fn snapshot(&self) -> TrackSnapshot {
        TrackSnapshot {
            position: 0,
            total: self.total(),
            label: String::new(),
            prefix: String::new(),
            prefix_components: crate::progress::inner::PrefixComponents::default(),
            suffix: String::new(),
            suffix_components: crate::progress::inner::SuffixComponents::default(),
            status: TrackStatus::Active,
            elapsed: recording::RecordingTrackedHandle::snapshot_elapsed(self),
            // Stub snapshot: like `position: 0` and the constant `Active`
            // status, the display-only flags are not modeled here; assert
            // `set_animating`/`set_suppress_rate_eta` through the recorded
            // ops instead.
            animating: false,
            suppress_rate_eta: false,
        }
    }

    /// Whether this bar finished, not whether any bar of the tracker did.
    ///
    /// Every handle a tracker hands out records into the one log, so an
    /// unfiltered scan reports every bar finished as soon as one bar finishes.
    /// The answer is therefore scoped to the entries tagged with this handle's
    /// own [`BarId`], which also means a [`recording::BarId::Standalone`] handle
    /// answers from the entries in its private log. `restart()` is not
    /// modelled, so a restarted recording handle still reports finished while
    /// the tracked handle's state marker has been cleared.
    fn is_finished(&self) -> bool {
        let mine = recording::RecordingTrackedHandle::bar(self);
        recording::RecordingTrackedHandle::recorded(self).iter().any(|entry| {
            entry.bar == mine
                && matches!(
                    entry.op,
                    recording::ProgressOp::FinishSuccess
                        | recording::ProgressOp::FinishError
                        | recording::ProgressOp::FinishWarning
                        | recording::ProgressOp::FinishAndClear
                )
        })
    }
    fn finish_warning(&self) {
        recording::RecordingTrackedHandle::finish_warning(self);
    }
    fn set_position(&self, pos: u64) {
        recording::RecordingTrackedHandle::set_position(self, pos);
    }
    fn set_total(&self, total: u64) {
        recording::RecordingTrackedHandle::set_total(self, total);
    }
    fn set_prefix_components(&self, components: PrefixComponents) {
        recording::RecordingTrackedHandle::set_prefix_components(self, components);
    }
    fn set_suffix_components(&self, components: SuffixComponents) {
        recording::RecordingTrackedHandle::set_suffix_components(self, components);
    }
    fn set_truncation(&self, truncation: Arc<dyn BarLabelTruncation>) {
        recording::RecordingTrackedHandle::set_truncation(self, &truncation);
    }
    fn restart(&self) {
        recording::RecordingTrackedHandle::restart(self);
    }
    fn set_style(&self, style: BarStyle) {
        recording::RecordingTrackedHandle::set_style(self, style);
    }
    fn set_animating(&self, animating: bool) {
        recording::RecordingTrackedHandle::set_animating(self, animating);
    }
    fn set_suppress_rate_eta(&self, suppress: bool) {
        recording::RecordingTrackedHandle::set_suppress_rate_eta(self, suppress);
    }
}

#[cfg(feature = "progress")]
impl ProgressScreenApi for recording::RecordingProgressTracker {
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi> {
        Arc::new(recording::RecordingProgressTracker::add_bar(self, total, label))
    }
    fn add_bar_with_prefix(
        &self,
        total: u64,
        prefix: &PrefixComponents,
    ) -> Arc<dyn ProgressBarApi> {
        Arc::new(recording::RecordingProgressTracker::add_bar_with_prefix(self, total, prefix))
    }
    fn join(&self) {
        // Recording tracker has no display to block on.
    }
}

// Tests

#[cfg(test)]
#[cfg(feature = "progress")]
mod tests;
