//! Shared async HTTP client for conductor tool-fetch operations.
//!
//! # Decoupling contract
//!
//! This module is **fully self-contained**: it depends on external crates
//! (`reqwest`, `futures-util`, `bytes`, `std`) plus the leaf
//! [`mediapm_utils::http_gate`] module, and intentionally imports **nothing
//! from `crate::`**. It defines its own error type [`HttpClientError`] rather
//! than using [`crate::error::ConductorError`].
//!
//! This design makes the module independently extractable into a standalone
//! crate. If you ever need to share this client outside `mediapm-conductor`,
//! copy the directory together with `http_gate` and adjust the `Cargo.toml`
//! dependencies — no code changes to the module body are required.
//!
//! # Per-host concurrency
//!
//! [`send_gated`] is the only sanctioned way to send a request built from the
//! shared clients: it acquires a slot on the process-wide
//! [`mediapm_utils::http_gate::HostGate`] for the `host:port` serving the
//! request, and a redirect hop re-acquires for its own target. The returned
//! [`GatedResponse`] keeps its slot until the body is consumed or the response
//! (or its byte stream) is dropped.
//!
//! # Error boundary
//!
//! The unit of encapsulation is [`HttpClientError`]. Every function returns
//! this type. The caller in `crate::tools::provider` maps it to
//! `ConductorError` at the call site, never inside this module.

pub mod client;
pub use client::*;
