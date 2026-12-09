//! Standalone runner for the import builtin crate.
//!
//! `import` is pure in the conductor tool model: its output is determined by
//! declared inputs/args (for example `cas_hash`, `path`, or pinned `fetch`
//! inputs). External sources may change outside those args, so callers that need
//! freshness must change inputs or invalidate the step.

mediapm_utils::builtin_main_single_writer!(mediapm_conductor_builtin_import);
