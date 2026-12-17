//! Shared API traits and the [`BarStyle`] marker for progress-bar dependency
//! injection.
//!
//! These types are feature-gated behind `progress`. Both [`ProgressBarHandle`] and
//! [`RecordingTrackedHandle`](super::recording::RecordingTrackedHandle)
//! implement [`ProgressBarApi`]; both [`ProgressScreen`] and
//! [`RecordingProgressTracker`](super::recording::RecordingProgressTracker)
//! implement [`ProgressScreenApi`].

use crate::progress::BarLabelTruncation;
use crate::progress::inner::{
    PrefixComponents, ProgressBarHandle, ProgressScreen, SuffixComponents, TrackSnapshot,
};
use std::sync::Arc;

/// Visual style for a child progress bar.
///
/// A marker stored on the internal `SharedState` and read by the renderer's
/// single sync point (`sync_snapshot_to_slot`); it does **not** change color
/// or overall-bar semantics.
///
/// - [`StepCount`](BarStyle::StepCount) — the default. Shows a `count/total`
///   ratio driven by `advance`/`set_position`/`set_total`, with the standard
///   `tool_name [version] [phase] [count/total]` prefix and the
///   `count/total elapsed rate [eta] custom` suffix. Used by the sync,
///   materialization, and legacy per-step workflow screens.
/// - [`WorkerSpinner`](BarStyle::WorkerSpinner) — a fixed worker-slot bar
///   driven by **per-worker** state rather than a per-step or global total.
///   The coordinator installs a [`BarLabelTruncation`] label through
///   [`ProgressBarApi::set_truncation`] and never populates
///   `prefix_components`/`suffix_components` on such a bar (no `version`,
///   no `phase`; the label carries the `[F]`/`[W]` status markers for
///   failed and pending-retry slots and omits them for active and idle).
///   The renderer applies a `0/0` div-by-zero guard (renders `total = 1,
///   pos = 0` when the worker's assigned count is `0`) so an idle worker
///   shows an empty all-░ bar. The same `wide_bar` child template as
///   `StepCount` is used; only the label differs.
///
/// Set via [`ProgressBarApi::set_style`] (or [`ProgressBarHandle::set_style`]) after
/// [`ProgressScreen::add_bar`]. Defaults to [`StepCount`](BarStyle::StepCount).
#[cfg(feature = "progress")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BarStyle {
    /// Standard `count/total` child bar (default).
    #[default]
    StepCount,
    /// Fixed worker-slot bar driven by per-worker state.
    WorkerSpinner,
}

/// Minimum progress-bar handle API for dependency injection.
///
/// Both [`ProgressBarHandle`] and
/// [`RecordingTrackedHandle`](crate::progress::recording::RecordingTrackedHandle) implement
/// this trait, allowing consumer functions to accept either a real display
/// bar or a recording bar for testing.
#[cfg(feature = "progress")]
pub trait ProgressBarApi: Send + Sync {
    /// Advance the bar by `delta` work units.
    fn advance(&self, delta: u64);
    /// Declare that measured work is done and only finalization remains.
    ///
    /// The row stays unfinished (it keeps counting time and may animate) but
    /// renders cyan with a `finalizing` status word, never the success green.
    /// Idempotent while finalizing; a terminal or cleared bar is unchanged.
    /// Producers with any post-progress work (cleanup, save, persist) call
    /// this before it and a `finish_*` method only after it.
    fn begin_finalizing(&self);
    /// Mark the bar as finished successfully.
    fn finish_success(&self);
    /// Mark the bar as finished with an error.
    fn finish_error(&self);
    /// Mark the bar as finished with a non-fatal warning.
    fn finish_warning(&self);
    /// Return a data-copy snapshot of the tracking state.
    fn snapshot(&self) -> TrackSnapshot;
    /// Returns `true` if the handle has been finished/abandoned.
    fn is_finished(&self) -> bool;
    /// Jump to an absolute position.
    fn set_position(&self, pos: u64);
    /// Change the total mid-flight for dynamic workloads.
    fn set_total(&self, total: u64);
    /// Set prefix components for source-data-based truncation.
    fn set_prefix_components(&self, components: PrefixComponents);
    /// Set suffix components for source-data-based truncation.
    fn set_suffix_components(&self, components: SuffixComponents);
    /// Install client-supplied truncation logic (see [`BarLabelTruncation`]).
    ///
    /// When set, the renderer's single push point calls the trait directly
    /// to obtain the final prefix/suffix display strings, instead of the
    /// built-in component rendering. The client owns the field layout and
    /// truncation order. When unset, the built-in rendering remains the
    /// fallback.
    fn set_truncation(&self, truncation: Arc<dyn BarLabelTruncation>);
    /// Re-activate a finished bar. Clears the terminal state marker and
    /// resets elapsed tracking; the next frame redraws the row as active
    /// because it re-syncs every slot from this shared state.
    fn restart(&self);
    /// Set the visual style for the bar (see [`BarStyle`]).
    ///
    /// Defaults to [`StepCount`](BarStyle::StepCount). Callers that own a
    /// worker-slot bar set [`WorkerSpinner`](BarStyle::WorkerSpinner) after
    /// [`add_bar`](crate::progress::ProgressScreen::add_bar) so the renderer
    /// applies the style-specific `0/0` div-by-zero guard.
    fn set_style(&self, style: BarStyle);
    /// Declare that this row carries in-flight work, so its spinner
    /// animates.
    ///
    /// Rows default to parked (a static `·`): a state nobody declares stays
    /// still even while [`Active`](crate::progress::TrackStatus::Active) or
    /// [`Finalizing`](crate::progress::TrackStatus::Finalizing), which is the
    /// safe failure (spec R3). Terminal status parks a row regardless of this
    /// flag; see [`ProgressBarHandle::set_animating`] for the full contract.
    fn set_animating(&self, animating: bool);
    /// Drop the auto-derived rate and eta segments on this row.
    ///
    /// A bar whose position counts steps rather than bytes renders a rate and
    /// eta derived from that count that say nothing, so its owner sets this
    /// flag and the row keeps only `elapsed`, `count` and `total`. See
    /// [`ProgressBarHandle::set_suppress_rate_eta`] for the full contract.
    fn set_suppress_rate_eta(&self, suppress: bool);
}

#[cfg(feature = "progress")]
impl ProgressBarApi for ProgressBarHandle {
    fn advance(&self, delta: u64) {
        ProgressBarHandle::advance(self, delta);
    }
    fn begin_finalizing(&self) {
        ProgressBarHandle::begin_finalizing(self);
    }
    fn finish_success(&self) {
        ProgressBarHandle::finish_success(self);
    }
    fn finish_error(&self) {
        ProgressBarHandle::finish_error(self);
    }
    fn finish_warning(&self) {
        ProgressBarHandle::finish_warning(self);
    }
    fn snapshot(&self) -> TrackSnapshot {
        ProgressBarHandle::snapshot(self)
    }
    fn is_finished(&self) -> bool {
        ProgressBarHandle::is_finished(self)
    }
    fn set_position(&self, pos: u64) {
        ProgressBarHandle::set_position(self, pos);
    }
    fn set_total(&self, total: u64) {
        ProgressBarHandle::set_total(self, total);
    }
    fn set_prefix_components(&self, components: PrefixComponents) {
        ProgressBarHandle::set_prefix_components(self, components);
    }
    fn set_suffix_components(&self, components: SuffixComponents) {
        ProgressBarHandle::set_suffix_components(self, components);
    }
    fn set_truncation(&self, truncation: Arc<dyn BarLabelTruncation>) {
        ProgressBarHandle::set_truncation(self, truncation);
    }
    fn restart(&self) {
        ProgressBarHandle::restart(self);
    }
    fn set_style(&self, style: BarStyle) {
        ProgressBarHandle::set_style(self, style);
    }
    fn set_animating(&self, animating: bool) {
        ProgressBarHandle::set_animating(self, animating);
    }
    fn set_suppress_rate_eta(&self, suppress: bool) {
        ProgressBarHandle::set_suppress_rate_eta(self, suppress);
    }
}

/// Minimum progress-group API for dependency injection.
///
/// Both [`ProgressScreen`] and
/// [`RecordingProgressTracker`](crate::progress::recording::RecordingProgressTracker) implement
/// this trait, allowing consumer functions to accept either a real display
/// group or a recording group for testing.
///
/// The `Send + Sync` supertraits mirror [`ProgressBarApi`] and exist so a
/// shared `&dyn ProgressScreenApi` can be captured by a `Send` closure (the
/// tool-sync provisioning pool polls its jobs through a `Send` bound).
#[cfg(feature = "progress")]
pub trait ProgressScreenApi: Send + Sync {
    /// Add a child bar and return an [`Arc`]-wrapped handle.
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi>;
    /// Add a child bar whose prefix fields are given as components.
    ///
    /// Preferred over [`add_bar`](Self::add_bar) whenever the caller has the
    /// fields, since the label path parses the display string back into
    /// components and cannot carry a field that string cannot express.
    fn add_bar_with_prefix(&self, total: u64, prefix: &PrefixComponents)
    -> Arc<dyn ProgressBarApi>;
    /// Block until all bars in the group reach a finished state.
    fn join(&self);
}

#[cfg(feature = "progress")]
impl ProgressScreenApi for ProgressScreen {
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi> {
        Arc::new(ProgressScreen::add_bar(self, total, label))
    }
    fn add_bar_with_prefix(
        &self,
        total: u64,
        prefix: &PrefixComponents,
    ) -> Arc<dyn ProgressBarApi> {
        Arc::new(ProgressScreen::add_bar_with_prefix(self, total, prefix))
    }
    fn join(&self) {
        ProgressScreen::join(self);
    }
}
