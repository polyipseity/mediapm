//! Unified credential storage and auth services for mediapm.
//!
//! One versioned `auth.json` holds every service credential. The versioned
//! wire records live in the private `versions` module; the unversioned
//! domain types and atomic file IO live in [`store`]. Secrets enter through
//! the [`prompt`] seam, and [`service`] maps each CLI action to one service.
//! [`acoustid`] validates API keys with the shared HTTP client unless a login
//! explicitly opts out, and [`github`] verifies a personal access token the
//! same way. Tests use the library-only endpoint seam in [`service`]
//! to point both services at a local mock.

pub mod acoustid;
#[cfg(feature = "cli")]
pub mod cli;
pub mod error;
pub mod github;
pub mod musicbrainz;
pub mod notices;
pub mod prompt;
pub mod service;
pub mod store;
#[cfg(test)]
pub(crate) mod test_support;
mod versions;

pub use service::AuthEndpoints;

/// Returns the JSON Schema for the current auth wire record.
#[must_use]
pub(crate) fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    versions::json_schema_values()
}
