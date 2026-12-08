//! Managed-tool preset, provider, downloader, and workflow synthesis.
//!
//! This module groups tool provisioning (provider sources, preset
//! configuration) and per-tool workflow step synthesis under one folder
//! module so callers reason about them in one place.
//!
//! - **Preset** — per-tool
//!   [`mediapm_conductor::ToolSpec`] / [`mediapm_conductor::ToolRuntime`]
//!   builders
//! - **Provider** — per-tool source definitions for the 3-phase pipeline
//! - **Workflows** — step synthesis and shared spec helpers

pub(crate) mod dependency;
pub(crate) mod downloader;
pub(crate) mod preset;
pub(crate) mod provider;
pub(crate) mod workflows;
