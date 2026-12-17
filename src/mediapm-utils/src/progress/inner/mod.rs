//! Graphical progress bar internals (feature `progress` only).
//!
//! This module groups the always-feature-gated rendering machinery: the terminal
//! wrapper, dimension/time sources, prefix/suffix components, the tracked-handle
//! state model, and the combined [`ProgressScreen`].

mod components;
mod debug;
mod gate;
mod plan;
mod renderer;
mod row_style;
mod screen;
mod sources;
mod terminal;
#[cfg(test)]
mod tests_single_writer;
mod writer;

pub use components::{
    DebugSlotState, DebugTickSnapshot, PrefixComponents, ProgressDebugSink, StatusCount,
    SuffixComponents, render_finalizing_word,
};
pub use debug::{
    DimensionSource, RealTerminalSource, RealTimeSource, TestDimensionSource, TestTimeSource,
    TimeSource,
};
pub use plan::RenderStyle;
pub use renderer::{ProgressBarHandle, ProgressRenderer, TrackSnapshot, TrackStatus};
pub use row_style::{RowStyle, render_status_marker, row_style};
pub use screen::{HasOverall, NoOverall};
pub use terminal::{ProgressScreen, ProgressTerminal, ProgressTerminalBuilder};

pub(crate) use debug::detect_progress_debug_env;
// `renderer.rs` names `WriteGate` through the `super::WriteGate` path, so it is
// re-exported here.
pub(crate) use gate::WriteGate;
// Other helpers are re-exported so `progress::tests` can reach them via the
// `super::inner::...` path (the `components` submodule is private). Keep this
// as a narrow internal seam.
pub use components::MIN_BAR_WIDTH;
#[cfg_attr(
    not(test),
    expect(unused_imports, reason = "test-only seam constants used by progress tests")
)]
pub(crate) use components::{
    FRAME_OVERHEAD_COLUMNS, MAX_PREFIX_WIDTH, MAX_SLOTS, MAX_SUFFIX_WIDTH, MIN_PREFIX_WIDTH,
    MIN_SUFFIX_WIDTH, PARKED_GLYPH, SPINNER_COLUMN, TICK_CHARS, bar_color_code, close_sgr_state,
    format_count, format_elapsed, format_eta, format_rate, max_prefix_width, max_suffix_width,
    prefix_components_from_str, render_prefix_components, render_suffix_components,
    semantic_truncate_prefix, semantic_truncate_suffix,
};
// Clients that render their own labels need the same width measure the
// renderer uses, so these two are part of the public progress surface.
pub use components::{strip_ansi, visible_width};
pub(crate) use renderer::SharedState;
