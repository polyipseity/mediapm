//! Shared utilities for mediapm crate families.
//!
//! - [`types`] — `StringMap`, `BinaryInputMap`
//! - [`path`] — `PathMode` and path resolvers
//! - [`builtin`] — builtin descriptor helpers and CLI argument parsing
//! - [`env_registry`] — `EnvVarEntry`/`EnvVarGroup` and the registry composer
//! - [`timestamp`] — `Timestamp` (Unix-epoch nanoseconds)
//! - [`generated`] — `GENERATED_FILE_BANNER`, `prepend_banner`
//! - [`fs`] — atomic publication of a document's bytes
//! - [`child_env`] — whitelist resolution and application for child processes
//! - [`http_gate`] — process-wide per-host HTTP concurrency gate
//! - `dir_gate` with the `dir-gate` feature — lease-counting gate for directory-entry mutations
//! - [`temp`] — prefixed temp directories for tests, examples, and runtime
//! - [`value`] — `Value::Raw<T>` / `Value::Resolved<T>` config presence carriers
//! - `report` — result-line formatting
//!   (`StatusIcon`, `print_result`, `format_duration`)
//!
//! The `cli` feature enables `BuiltinCliArgs` and `parse_string_pairs`.
//! The `dir-gate` feature enables the shared gate in `dir_gate`.
//! The `report` feature enables the centralized output primitives in `report`.

#![warn(clippy::all, clippy::pedantic, missing_docs)]

pub mod builtin;
pub mod child_env;
pub mod env_registry;
pub mod fs;
pub mod generated;
pub mod http_gate;
pub mod path;
pub mod progress;
pub mod temp;
pub mod timestamp;
pub mod types;
pub mod value;
#[doc(inline)]
/// Namespace alias so callers can write `Value::Raw<T>` / `Value::Resolved<T>`.
pub use value as Value;

#[cfg(feature = "dir-gate")]
pub mod dir_gate;

#[cfg(feature = "report")]
pub mod report;

#[cfg(feature = "nickel")]
pub mod nickel;

pub use timestamp::Timestamp;
pub use types::{BinaryInputMap, StringMap};
