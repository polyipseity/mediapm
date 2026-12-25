//! Nickel schema registry for persisted `mediapm.ncl` documents.
//!
//! ## Where the version ladder lives
//!
//! The migration ladder for `mediapm.ncl` is **Nickel**, not Rust. The
//! versioned contracts are `v1.ncl` through `v<N>.ncl`, where `N` is
//! `mod.ncl`'s `current_version` (15 today); `mod.ncl` is the registry that
//! owns `current_version`, `supported_versions`, and the `migrate_to`
//! dispatch. Each version file owns the migrations that touch it: `vN.ncl`
//! exports `migrate_v(N-1)_to_vN` for `N > 1`, and `migrate_v(N+1)_to_vN`
//! once a newer version exists, while `mod.ncl` only dispatches.
//!
//! This module exposes the Rust-side surface of that Nickel ladder: it writes
//! the embedded `.ncl` sources into a scratch workspace, evaluates a contract
//! or an expression against them, and hands back the resulting JSON. There is
//! deliberately no Rust `decode`/`migrate_to` mirror of the Nickel ladder —
//! two implementations of the same migrations would drift, and the Nickel one
//! is the one every `mediapm.ncl` on disk has actually passed through.
//!
//! The one Rust type that remains is the `*Latest` boundary family in
//! `v_latest.rs`, carried on [`MediaPmDocument::runtime`](document::MediaPmDocument::runtime).
//! Because that field's type is a versioned boundary type, the document model
//! itself lives here, in `document.rs`.
//!
//! This module is the ONLY bridge between that family and the resolved
//! (option-free) types in `config/mod.rs`. Four unversioned entry points
//! cross the boundary, and none names a `*Latest` type where a caller outside
//! `versions/` can see it:
//!
//! - [`resolve_runtime_storage`] — read direction, boundary to resolved.
//! - [`resolve_materialization_preference_order`] — read direction for the one
//!   knob a caller needs without resolving the whole storage model.
//! - [`resolve_path_sanitization`] — read direction for the one sanitization
//!   knob a caller needs without resolving the whole storage model.
//! - [`runtime_boundary`] — write direction, resolved intent to a boundary
//!   value whose every knob is spelled out.
//!
//! A caller names the type only ever on the *inside*: `runtime_boundary`
//! returns one without the caller mentioning it, and the caller feeds it
//! straight into `MediaPmDocument::runtime`.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - Version dispatch lives in `mod.ncl`; do not re-introduce a parallel Rust
//!   dispatcher over the same versions.
//! - `v_latest.rs` owns the active boundary types; `document.rs` owns the
//!   wire-shaped document that carries one; `config/mod.rs` owns only the
//!   resolved (option-free) types and reaches the boundary solely through the
//!   unversioned entry points above.
//! - Do not re-export `v_latest` symbols. A `pub use` here would put the
//!   active version number into the crate's public API, so the next schema
//!   bump would break every consumer for a detail they never asked about.
//! - `config/mod.rs` re-exports [`MediaPmDocument`], which is an unversioned
//!   name and is not a boundary leak; it must never gain a `versions::v`
//!   path beside it.

mod document;
mod v_latest;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::conductor_bridge::runtime_storage::{
    conductor_config_base_dir, resolved_step_outputs_root,
};
use crate::error::MediaPmError;
use crate::paths::{MediaPmPathOverrides, MediaPmPaths};

pub use document::MediaPmDocument;
pub use v_latest::{AuthConfigLatest, MediaRuntimeStorageLatest};

use super::{MediaRuntimeStorage, RuntimeBasePaths, defaults};
use v_latest::{
    RuntimeEnvironmentConfigLatest, RuntimeLifecycleConfigLatest,
    RuntimeMaterializationConfigLatest, RuntimePathsConfigLatest,
};

/// The `mod.ncl` registry: `current_version`, `supported_versions`, and the
/// `migrate_to` dispatch.
pub(crate) const MOD_NCL_SOURCE: &str = include_str!("mod.ncl");
/// The `v1.ncl` contract, which also owns the migration down from `v2`.
pub(crate) const V1_NCL_SOURCE: &str = include_str!("v1.ncl");
/// The `v2.ncl` contract, which owns the migration up from `v1` and down
/// from `v3`.
pub(crate) const V2_NCL_SOURCE: &str = include_str!("v2.ncl");
/// The `v3.ncl` contract, which owns the migration up from `v2` and down
/// from `v4`.
pub(crate) const V3_NCL_SOURCE: &str = include_str!("v3.ncl");
/// The `v4.ncl` contract, which owns the migrations up from `v3` and down
/// from `v5`.
pub(crate) const V4_NCL_SOURCE: &str = include_str!("v4.ncl");
/// The `v5.ncl` contract, which owns the migrations up from `v4` and down
/// from `v6`.
pub(crate) const V5_NCL_SOURCE: &str = include_str!("v5.ncl");
/// The `v6.ncl` contract, which owns the migrations up from `v5` and down
/// from `v7`.
pub(crate) const V6_NCL_SOURCE: &str = include_str!("v6.ncl");
/// The `v7.ncl` contract, which owns the migrations up from `v6` and down
/// from `v8`.
pub(crate) const V7_NCL_SOURCE: &str = include_str!("v7.ncl");
/// The `v8.ncl` contract, which owns the migrations up from `v7` and down
/// from `v9`.
pub(crate) const V8_NCL_SOURCE: &str = include_str!("v8.ncl");
/// The `v9.ncl` contract, which owns the migrations up from `v8` and down
/// from `v10`.
pub(crate) const V9_NCL_SOURCE: &str = include_str!("v9.ncl");
/// The `v10.ncl` contract, which owns the migration up from `v9` and down
/// from `v11`.
pub(crate) const V10_NCL_SOURCE: &str = include_str!("v10.ncl");
/// The `v11.ncl` contract, which owns the migration up from `v10` and down
/// from `v12`.
pub(crate) const V11_NCL_SOURCE: &str = include_str!("v11.ncl");
/// The `v12.ncl` contract, which owns the migrations up from `v11` and down
/// from `v13`.
pub(crate) const V12_NCL_SOURCE: &str = include_str!("v12.ncl");
/// The `v13.ncl` contract, which owns the migration up from `v12` and down
/// from `v14`.
pub(crate) const V13_NCL_SOURCE: &str = include_str!("v13.ncl");
/// The `v14.ncl` contract, which owns the migration up from `v13` and down
/// from `v15`.
pub(crate) const V14_NCL_SOURCE: &str = include_str!("v14.ncl");
/// The `v15.ncl` contract, the active version, which owns the migration up
/// from `v14`.
pub(crate) const V15_NCL_SOURCE: &str = include_str!("v15.ncl");

/// Every contract source above, under the file name the registry imports it
/// by.
///
/// This is what [`export_config_contracts`](crate::export_config_contracts)
/// writes, so the export names no file that the evaluation path does not
/// compile in.
pub(crate) const CONTRACT_SOURCES: &[(&str, &str)] = &[
    ("mod.ncl", MOD_NCL_SOURCE),
    ("v1.ncl", V1_NCL_SOURCE),
    ("v2.ncl", V2_NCL_SOURCE),
    ("v3.ncl", V3_NCL_SOURCE),
    ("v4.ncl", V4_NCL_SOURCE),
    ("v5.ncl", V5_NCL_SOURCE),
    ("v6.ncl", V6_NCL_SOURCE),
    ("v7.ncl", V7_NCL_SOURCE),
    ("v8.ncl", V8_NCL_SOURCE),
    ("v9.ncl", V9_NCL_SOURCE),
    ("v10.ncl", V10_NCL_SOURCE),
    ("v11.ncl", V11_NCL_SOURCE),
    ("v12.ncl", V12_NCL_SOURCE),
    ("v13.ncl", V13_NCL_SOURCE),
    ("v14.ncl", V14_NCL_SOURCE),
    ("v15.ncl", V15_NCL_SOURCE),
];

/// Resolves a boundary runtime-storage value into the option-free model.
///
/// This is the read-direction boundary entry point. Its parameter is named
/// here, inside `versions/`, precisely so a caller outside never has to name
/// it: the usual source of a boundary value is
/// [`MediaPmDocument::runtime`](document::MediaPmDocument::runtime), which the
/// caller reaches as a field of a type it may name.
///
/// Unset boundary paths resolve to an empty `PathBuf`, which the override
/// machinery reads as "no override" so the `MediaPmPaths` defaults win.
///
/// # Examples
///
/// ```
/// # use mediapm::config::{MediaPmDocument, RuntimeBasePaths, versions};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let document = MediaPmDocument::default();
/// let base = RuntimeBasePaths {
///     workspace_root: "/w".into(),
///     mediapm_dir: "/w/.mediapm".into(),
/// };
/// let resolved =
///     versions::resolve_runtime_storage(&document.runtime, &document.auth, &base);
/// assert!(resolved.paths.mediapm_dir.as_os_str().is_empty());
/// # Ok(())
/// # }
/// ```
#[must_use]
pub fn resolve_runtime_storage(
    latest: &MediaRuntimeStorageLatest,
    auth: &AuthConfigLatest,
    base: &RuntimeBasePaths,
) -> MediaRuntimeStorage {
    v_latest::resolve_runtime_storage(latest, auth, base)
}

/// Resolves the `auth` block into the option-free model.
///
/// This is the read-direction boundary entry point for auth settings.
#[must_use]
pub fn resolve_auth_config(auth: &AuthConfigLatest) -> super::AuthConfig {
    v_latest::resolve_auth_config(auth)
}

/// Resolves the materialization preference order a document asks for.
///
/// This is a read-direction entry point for the one boundary knob the
/// materializer needs on its own, so it can reach that value without naming
/// the boundary type or restating the `None`-means-default rule that
/// [`resolve_runtime_storage`] already owns.
///
/// Unset means [`defaults::default_materialization_preference_order`].
#[must_use]
pub fn resolve_materialization_preference_order(
    latest: &MediaRuntimeStorageLatest,
) -> Vec<super::MaterializationMethod> {
    v_latest::resolved_materialization_preference_order(&latest.materialization)
}

/// Resolves the path-sanitization policy a document asks for.
///
/// The read-direction counterpart of the materialization preference order: the
/// materializer hands this to hierarchy flattening as the policy an entry
/// inherits when it states none of its own.
///
/// Unset means [`defaults::default_path_sanitization`] (`inherit`), and
/// `inherit` at the document root has no parent, so it resolves to the
/// materializer's global default,
/// [`SanitizeNamesConfig::Enabled`](crate::config::SanitizeNamesConfig::Enabled): reserved
/// characters in interpolated components are rewritten rather than rejected.
#[must_use]
pub fn resolve_path_sanitization(latest: &MediaRuntimeStorageLatest) -> super::SanitizeNamesConfig {
    match latest
        .materialization
        .path_sanitization
        .clone()
        .unwrap_or_else(defaults::default_path_sanitization)
    {
        super::SanitizeNamesConfig::Inherit => super::SanitizeNamesConfig::Enabled,
        stated => stated,
    }
}

/// The runtime knobs a document may deviate from the spelled-out defaults by.
///
/// [`runtime_boundary`] writes out every knob of the boundary value, using
/// [`defaults`] for anything left as `None` here.
/// That is deliberate: the point of the resulting document is that a reader
/// can see the whole runtime surface, so the constructor fills in the defaults
/// rather than leaving fields implicit.
///
/// Every field is a maintenance obligation, so a field earns its place only
/// when a caller genuinely overrides the spelled-out value. A new knob added
/// to the boundary type needs no field here — it is spelled out from
/// `defaults` like everything else.
///
/// [`Default`] means "deviate from nothing", which is the right base for a
/// document that wants the standard runtime surface written out in full.
///
#[derive(Debug, Clone, Default)]
pub struct RuntimeBoundaryDeviations {
    /// Value for `paths.hierarchy_root_dir`.
    ///
    /// The spelled-out default is the workspace root, so materializing into a
    /// subdirectory is a deviation worth recording.
    pub hierarchy_root_dir: Option<String>,

    /// Value for `paths.mediapm_state_config`.
    ///
    /// Three states, all meaningful, which is why this is an
    /// `Option<Option<String>>` and not a plain `Option`:
    ///
    /// - `None` — write the spelled-out default (`.mediapm/state.json`).
    /// - `Some(None)` — write the knob as explicitly unset, serializing to
    ///   `mediapm_state_config = null`. A document that means to demonstrate
    ///   the unset state must not silently get the default instead, so this
    ///   case is spelled out here rather than left to fall out of a
    ///   `Default` impl.
    /// - `Some(Some(path))` — write that path.
    pub mediapm_state_config: Option<Option<String>>,

    /// Value for `lifecycle.instance_ttl_seconds`.
    ///
    /// The spelled-out default is the three-day
    /// [`DEFAULT_INSTANCE_TTL_SECONDS`](crate::config::defaults::DEFAULT_INSTANCE_TTL_SECONDS).
    pub instance_ttl_seconds: Option<u64>,

    /// Value for `materialization.path_sanitization`.
    ///
    /// Unset leaves the record absent, which the runtime reads as `inherit`.
    pub path_sanitization: Option<super::SanitizeNamesConfig>,

    /// Value for `environment.platform_inherited_env_vars`.
    ///
    /// The spelled-out default is unset, which leaves the host's own
    /// environment in charge. A caller that wants the document to record an
    /// explicit platform map supplies one here.
    pub platform_inherited_env_vars: Option<mediapm_conductor::config::PlatformInheritedEnvVars>,
}

/// The standard workspace-relative runtime layout, spelled out in full.
///
/// [`runtime_boundary`] writes these into every path knob so the produced
/// document documents the whole path surface instead of leaving it implicit.
/// The values are the ones [`MediaPmPaths`]
/// resolves when no override is supplied, expressed relative to the workspace
/// root (which is how a `mediapm.ncl` spells them).
///
/// This is a single private table on purpose. It is a second place that knows
/// the layout, so `runtime_boundary_spells_out_the_documented_path_layout`
/// pins it to `MediaPmPaths::from_root`: a layout change that misses this
/// table fails the test rather than silently emitting a document whose written
/// paths disagree with the paths the runtime actually uses.
mod spelled_path_layout {
    /// Value of every path knob when a document spells the layout out in full.
    ///
    /// `hierarchy_root_dir` is the workspace root, spelled `"."`; a caller that
    /// materializes into a subdirectory overrides it through
    /// [`hierarchy_root_dir`](super::RuntimeBoundaryDeviations::hierarchy_root_dir).
    pub(super) const PATHS: [(&str, &str); 10] = [
        ("mediapm_dir", ".mediapm"),
        ("hierarchy_root_dir", "."),
        ("mediapm_state_config", ".mediapm/state.json"),
        ("conductor_config", "mediapm.conductor.ncl"),
        ("conductor_generated_config", "mediapm.conductor.generated.ncl"),
        ("conductor_state_config", ".mediapm/state.conductor.json"),
        ("conductor_schema_dir", ".mediapm/config/conductor"),
        ("mediapm_schema_dir", ".mediapm/config/mediapm"),
        ("env_file", ".mediapm/.env"),
        ("env_generated_file", ".mediapm/.env.generated"),
    ];
}

/// Looks up one spelled-out path value by knob name.
///
/// # Panics
///
/// Panics if `knob` is not one of the ten entries in [`spelled_path_layout`],
/// which can only happen if a caller in this module is edited to pass a
/// misspelled constant. The list is closed and private, so this is a
/// programming-error assertion rather than a runtime condition.
fn spelled_path(knob: &str) -> String {
    spelled_path_layout::PATHS.iter().find(|(name, _)| *name == knob).map_or_else(
        || panic!("`{knob}` is not a spelled-out runtime path knob"),
        |(_, value)| (*value).to_string(),
    )
}

/// Builds a boundary runtime-storage value with every knob spelled out.
///
/// This is the write-direction counterpart to [`resolve_runtime_storage`] and
/// the only way a caller outside `versions/` obtains a boundary value. The
/// returned type is named here, inside `versions/`, so a caller never has to
/// name it — the value goes straight into
/// [`MediaPmDocument::runtime`](document::MediaPmDocument::runtime):
///
/// ```
/// # use mediapm::config::{MediaPmDocument, versions};
/// # fn main() {
/// let mut document = MediaPmDocument::default();
/// document.runtime = versions::runtime_boundary(versions::RuntimeBoundaryDeviations {
///     hierarchy_root_dir: Some("media".to_string()),
///     ..Default::default()
/// });
/// assert_eq!(document.runtime.paths.hierarchy_root_dir.as_deref(), Some("media"));
/// # }
/// ```
///
/// Every knob absent from `deviations` is written out explicitly — the scalar
/// ones from [`defaults`], the path ones from
/// `spelled_path_layout` — so the produced document documents the whole
/// runtime surface rather than only the interesting parts. Two knobs are left
/// absent instead: the staging default, because absent already means `in_place`
/// and spelling it out would restate the default rather than record a decision,
/// and `auth_file`, because its default follows the effective `mediapm_dir`
/// rather than a fixed workspace-relative path. `path_sanitization` is written
/// only when a deviation states it, since an absent record means `inherit`.
#[must_use]
pub fn runtime_boundary(deviations: RuntimeBoundaryDeviations) -> MediaRuntimeStorageLatest {
    let RuntimeBoundaryDeviations {
        hierarchy_root_dir,
        mediapm_state_config,
        instance_ttl_seconds,
        path_sanitization,
        platform_inherited_env_vars,
    } = deviations;

    MediaRuntimeStorageLatest {
        paths: RuntimePathsConfigLatest {
            // Left unset: the runtime computes `<mediapm dir>/outputs`, and an
            // explicit relative default here would pin a path the layout has
            // not resolved yet.
            step_outputs: None,
            mediapm_dir: Some(spelled_path("mediapm_dir")),
            hierarchy_root_dir: Some(
                hierarchy_root_dir.unwrap_or_else(|| spelled_path("hierarchy_root_dir")),
            ),
            // Flat `Option<String>` in the boundary, three states in the
            // deviation: the deviation's `Some(None)` is what lands here as
            // `None`, so an explicitly-unset knob stays unset instead of
            // collapsing back to the spelled-out default.
            mediapm_state_config: match mediapm_state_config {
                Some(explicit) => explicit,
                None => Some(spelled_path("mediapm_state_config")),
            },
            conductor_config: Some(spelled_path("conductor_config")),
            conductor_generated_config: Some(spelled_path("conductor_generated_config")),
            conductor_state_config: Some(spelled_path("conductor_state_config")),
            conductor_schema_dir: Some(spelled_path("conductor_schema_dir")),
            mediapm_schema_dir: Some(spelled_path("mediapm_schema_dir")),
            env_file: Some(spelled_path("env_file")),
            env_generated_file: Some(spelled_path("env_generated_file")),
        },
        materialization: RuntimeMaterializationConfigLatest {
            payload_staging: mediapm_conductor::PayloadStaging::InPlace,
            materialization_preference_order: Some(
                defaults::default_materialization_preference_order(),
            ),
            verify_materialization: Some(defaults::default_verify_materialization()),
            path_sanitization,
        },
        lifecycle: {
            let conductor = mediapm_conductor::config::RuntimeLifecycleConfig::default();
            RuntimeLifecycleConfigLatest {
                instance_ttl_seconds: Some(
                    instance_ttl_seconds
                        .unwrap_or_else(mediapm_conductor::defaults::default_instance_ttl_seconds),
                ),
                conductor_maintenance_interval_seconds: Some(
                    conductor.conductor_maintenance_interval_seconds,
                ),
                cas_maintenance_interval_seconds: Some(conductor.cas_maintenance_interval_seconds),
                provisioned_tool_ttl_seconds: Some(conductor.provisioned_tool_ttl_seconds),
                cas_reconstructed_cache_ttl_seconds: Some(
                    conductor.cas_reconstructed_cache_ttl_seconds,
                ),
                mediapm_metadata_cache_ttl_seconds: Some(
                    defaults::default_mediapm_metadata_cache_ttl_seconds(),
                ),
            }
        },
        environment: RuntimeEnvironmentConfigLatest { platform_inherited_env_vars },
        cas: Some(mediapm_conductor::config::RuntimeCasConfig::default()),
        step_outputs: Some(mediapm_conductor::config::StepOutputPolicy::default()),
        instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig::default(),

        tools: BTreeMap::new(),
    }
}

/// One schema field a generated config document deliberately does not write.
///
/// The exception lists below are the only accepted reason for a generated
/// document to omit a schema value. Adding an entry needs an owner
/// justification recorded in [`reason`](Self::reason): the all-explicit
/// ruling exists so a reader never has to know this build's defaults, and an
/// unjustified omission puts that back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExplicitFieldException {
    /// Dotted path of the field within the document.
    pub field: &'static str,
    /// Why the field is omitted; empty is refused by the coverage test.
    pub reason: &'static str,
}

/// Schema fields `mediapm.ncl` deliberately leaves out of its explicit form.
///
/// Empty apart from fields that are not part of the current write surface.
pub const MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] = &[
    ExplicitFieldException {
        field: "runtime.tools",
        reason: "holding field for tool requirements, which the document states at the top level and the boundary never serializes",
    },
];

/// Schema fields `mediapm.conductor.ncl` deliberately leaves out of its
/// generated default.
///
/// The whole document is the exception: it is user-owned intent, so a missing
/// file is generated as the minimal schema-valid document rather than an
/// all-explicit one. An all-explicit user footing would outrank the generated
/// document in the ranked merge for values the user never chose.
pub const CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] =
    &[ExplicitFieldException {
        field: "*",
        reason: "user-owned intent: a missing file is generated as the minimal schema-valid \
                 document, because an all-explicit user footing would outrank the generated \
                 document in the ranked merge for values the user never chose",
    }];

/// Schema fields `mediapm.conductor.generated.ncl` deliberately leaves out of
/// its explicit form.
///
/// The runtime block is written in full by the conductor's explicit encoder;
/// what remains minimal is the document content mediapm does not synthesize.
pub const CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] = &[
    ExplicitFieldException {
        field: "tools.*",
        reason: "mirrors user intent, and a rank-0 user document always outranks the \
                 generated rank 1 document, so the exception avoids equal-rank noise, not \
                 shadowing",
    },
    ExplicitFieldException {
        field: "external_data",
        reason: "entries are recorded content written only when present; their hashes come \
                 from user-owned declarations",
    },
];

/// Builds the all-explicit form of one `mediapm.ncl` document.
///
/// Every schema value is written from the resolved document model, defaults
/// included: the runtime boundary is resolved into [`MediaRuntimeStorage`], and
/// the resolved values are mapped back onto a boundary whose every knob is
/// stated. Path knobs are spelled relative to `config_dir` (the directory of
/// the document being written), computed from the layout the document itself
/// describes, so an omitted path field gets the default the runtime would have
/// used rather than a host-specific absolute path.
///
/// Presence semantics are preserved because this is a resolved model, not a
/// fresh default: a value the document states survives resolution, and only a
/// value it omits is filled from the default the resolver already applied.
///
/// [`MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS`] names the fields deliberately left
/// out.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when a path cannot be spelled in the
/// text document because it is not valid UTF-8.
pub fn explicit_document(
    document: &MediaPmDocument,
    config_dir: &Path,
) -> Result<MediaPmDocument, MediaPmError> {
    let base = RuntimeBasePaths {
        workspace_root: config_dir.to_path_buf(),
        mediapm_dir: config_dir.join(".mediapm"),
    };
    let resolved = resolve_runtime_storage(&document.runtime, &document.auth, &base);
    let layout = MediaPmPaths::from_root(config_dir).with_overrides(&path_overrides(&resolved));

    // `step_outputs` is the conductor-owned shared path, so both its root and
    // its spelling use the directory the conductor resolves it against (its
    // outermost config document's directory), not mediapm's. Both are the
    // workspace root in the default layout.
    let conductor_config_dir = conductor_config_base_dir(&layout);
    let step_outputs_root =
        resolved_step_outputs_root(&layout, &resolved.paths.conductor.step_outputs);

    let runtime = MediaRuntimeStorageLatest {
        paths: RuntimePathsConfigLatest {
            step_outputs: Some(document_path_string(&step_outputs_root, &conductor_config_dir)?),
            mediapm_dir: Some(document_path_string(&layout.runtime_root, config_dir)?),
            hierarchy_root_dir: Some(document_path_string(&layout.hierarchy_root_dir, config_dir)?),
            mediapm_state_config: Some(document_path_string(
                &layout.mediapm_state_json,
                config_dir,
            )?),
            conductor_config: Some(document_path_string(&layout.conductor_user_ncl, config_dir)?),
            conductor_generated_config: Some(document_path_string(
                &layout.conductor_generated_ncl,
                config_dir,
            )?),
            conductor_state_config: Some(document_path_string(
                &layout.conductor_state_config,
                config_dir,
            )?),
            conductor_schema_dir: Some(document_path_string(
                &layout.conductor_schema_dir,
                config_dir,
            )?),
            mediapm_schema_dir: layout
                .schema_export_dir
                .as_ref()
                .map(|dir| document_path_string(dir, config_dir))
                .transpose()?,
            env_file: Some(document_path_string(&layout.env_file, config_dir)?),
            env_generated_file: Some(document_path_string(&layout.env_generated_file, config_dir)?),
        },
        materialization: RuntimeMaterializationConfigLatest {
            payload_staging: resolved.materialization.conductor.provisioned_tool_payload_staging,
            materialization_preference_order: Some(
                resolved.materialization.materialization_preference_order.clone(),
            ),
            verify_materialization: Some(resolved.materialization.verify_materialization),
            path_sanitization: Some(resolved.materialization.path_sanitization.clone()),
        },
        lifecycle: RuntimeLifecycleConfigLatest {
            instance_ttl_seconds: Some(resolved.lifecycle.conductor.instance_ttl_seconds),
            conductor_maintenance_interval_seconds: Some(
                resolved.lifecycle.conductor.conductor_maintenance_interval_seconds,
            ),
            cas_maintenance_interval_seconds: Some(
                resolved.lifecycle.conductor.cas_maintenance_interval_seconds,
            ),
            provisioned_tool_ttl_seconds: Some(
                resolved.lifecycle.conductor.provisioned_tool_ttl_seconds,
            ),
            cas_reconstructed_cache_ttl_seconds: Some(
                resolved.lifecycle.conductor.cas_reconstructed_cache_ttl_seconds,
            ),
            mediapm_metadata_cache_ttl_seconds: Some(
                resolved.lifecycle.mediapm_metadata_cache_ttl_seconds,
            ),
        },
        environment: RuntimeEnvironmentConfigLatest {
            platform_inherited_env_vars: Some(
                resolved.environment.conductor.platform_inherited_env_vars.clone(),
            ),
        },
        cas: Some(resolved.cas),
        step_outputs: Some(resolved.step_outputs),
        instance_key_secret: resolved.instance_key_secret,
        tools: BTreeMap::new(),
    };

    Ok(MediaPmDocument {
        version: defaults::MEDIAPM_DOCUMENT_VERSION,
        media: document.media.clone(),
        hierarchy: document.hierarchy.clone(),
        tools: document.tools.clone(),
        runtime,
        auth: AuthConfigLatest {
            file: Some(document_path_string(&layout.auth_file, config_dir)?),
            auto_refresh: Some(resolved.auth.auto_refresh),
            identity_cache_ttl_seconds: Some(resolved.auth.identity_cache_ttl_seconds),
        },
        state: None,
    })
}

/// Maps a resolved runtime storage onto the path-override bundle
/// [`MediaPmPaths::with_overrides`] consumes.
///
/// Empty paths mean "not stated" and map to `None`, exactly as the service's
/// own resolution does, so a document that omits a path keeps the layout
/// default.
fn path_overrides(resolved: &MediaRuntimeStorage) -> MediaPmPathOverrides {
    fn stated(path: &Path) -> Option<PathBuf> {
        if path.as_os_str().is_empty() { None } else { Some(path.to_path_buf()) }
    }

    MediaPmPathOverrides {
        mediapm_dir: stated(&resolved.paths.mediapm_dir),
        hierarchy_root_dir: stated(&resolved.paths.hierarchy_root_dir),
        conductor_config: stated(&resolved.paths.conductor_config),
        conductor_generated_config: stated(&resolved.paths.conductor_generated_config),
        conductor_state_config: stated(&resolved.paths.conductor_state_config),
        conductor_schema_dir: stated(&resolved.paths.conductor_schema_dir),
        media_state_config: stated(&resolved.paths.mediapm_state_config),
        env_file: stated(&resolved.paths.env_file),
        env_generated_file: stated(&resolved.paths.env_generated_file),
        auth_file: stated(&resolved.auth.file),
        mediapm_schema_dir: stated(&resolved.paths.mediapm_schema_dir).map(Some),
    }
}

/// Spells one path for a config document, relative to the document's own
/// directory when the two share a root.
///
/// A relative spelling keeps the document portable across hosts; a path that
/// shares no root with the config directory is written absolute, which the
/// schema accepts. The empty relative path is spelled `.`, because the empty
/// string is the document's "omitted" sentinel.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the path is not valid UTF-8: the
/// document is text, so a path it cannot spell is refused rather than written
/// lossily.
fn document_path_string(path: &Path, config_dir: &Path) -> Result<String, MediaPmError> {
    let relative = crate::conductor_bridge::sync::relative_path_from(config_dir, path);
    let text = relative.to_str().ok_or_else(|| {
        MediaPmError::Workflow(format!(
            "config path {} is not valid UTF-8 and cannot be written to the mediapm document",
            relative.display()
        ))
    })?;
    let text =
        if std::path::MAIN_SEPARATOR == '\\' { text.replace('\\', "/") } else { text.to_string() };
    Ok(if text.is_empty() { ".".to_string() } else { text })
}

/// Writes one versioned schema file, its sibling version modules, and a
/// `document | v{version}.<contract_name>` wrapper into a fresh temp
/// workspace, then evaluates the wrapper against the embedded
/// `{version}.ncl` module, returning the validated JSON value.
///
/// Contract failures surface as `MediaPmError::Workflow`.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the temp workspace cannot be written or the
/// wrapper cannot be evaluated.
#[expect(
    clippy::too_many_lines,
    reason = "the body is the mechanical temp-workspace setup for one versioned contract file; the length is the number of embedded sources, not branching logic"
)]
fn apply_version_contract(
    version: &str,
    contract_name: &str,
    source: &str,
) -> Result<Value, MediaPmError> {
    let dir = mediapm_utils::temp::output_dir().map_err(|err| MediaPmError::Io {
        operation: "create mediapm schema validation temp dir".to_string(),
        path: std::env::temp_dir(),
        source: err,
    })?;
    let v1_path = dir.path().join("v1.ncl");
    let v2_path = dir.path().join("v2.ncl");
    let v3_path = dir.path().join("v3.ncl");
    let v4_path = dir.path().join("v4.ncl");
    let v5_path = dir.path().join("v5.ncl");
    let v6_path = dir.path().join("v6.ncl");
    let v7_path = dir.path().join("v7.ncl");
    let v8_path = dir.path().join("v8.ncl");
    let v9_path = dir.path().join("v9.ncl");
    let v10_path = dir.path().join("v10.ncl");
    let v11_path = dir.path().join("v11.ncl");
    let v12_path = dir.path().join("v12.ncl");
    let v13_path = dir.path().join("v13.ncl");
    let v14_path = dir.path().join("v14.ncl");
    let v15_path = dir.path().join("v15.ncl");
    let mod_path = dir.path().join("mod.ncl");
    let input_path = dir.path().join("document_input.ncl");
    let wrapper_path = dir.path().join("apply_contract.ncl");
    std::fs::write(&v1_path, V1_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v1.ncl".to_string(),
        path: v1_path.clone(),
        source: err,
    })?;
    // `mod.ncl` imports every version file; keep each temp workspace
    // self-contained so any wrapper can import any of the modules.
    std::fs::write(&v2_path, V2_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v2.ncl".to_string(),
        path: v2_path.clone(),
        source: err,
    })?;
    std::fs::write(&v3_path, V3_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v3.ncl".to_string(),
        path: v3_path.clone(),
        source: err,
    })?;
    std::fs::write(&v4_path, V4_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v4.ncl".to_string(),
        path: v4_path.clone(),
        source: err,
    })?;
    std::fs::write(&v5_path, V5_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v5.ncl".to_string(),
        path: v5_path.clone(),
        source: err,
    })?;
    std::fs::write(&v6_path, V6_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v6.ncl".to_string(),
        path: v6_path.clone(),
        source: err,
    })?;
    std::fs::write(&v7_path, V7_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v7.ncl".to_string(),
        path: v7_path.clone(),
        source: err,
    })?;
    std::fs::write(&v8_path, V8_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v8.ncl".to_string(),
        path: v8_path.clone(),
        source: err,
    })?;
    std::fs::write(&v9_path, V9_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v9.ncl".to_string(),
        path: v9_path.clone(),
        source: err,
    })?;
    std::fs::write(&v10_path, V10_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v10.ncl".to_string(),
        path: v10_path.clone(),
        source: err,
    })?;
    std::fs::write(&v11_path, V11_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v11.ncl".to_string(),
        path: v11_path.clone(),
        source: err,
    })?;
    std::fs::write(&v12_path, V12_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v12.ncl".to_string(),
        path: v12_path.clone(),
        source: err,
    })?;
    std::fs::write(&v13_path, V13_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v13.ncl".to_string(),
        path: v13_path.clone(),
        source: err,
    })?;
    std::fs::write(&v14_path, V14_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v14.ncl".to_string(),
        path: v14_path.clone(),
        source: err,
    })?;
    std::fs::write(&v15_path, V15_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded v15.ncl".to_string(),
        path: v15_path.clone(),
        source: err,
    })?;
    std::fs::write(&mod_path, MOD_NCL_SOURCE).map_err(|err| MediaPmError::Io {
        operation: "write embedded mod.ncl".to_string(),
        path: mod_path.clone(),
        source: err,
    })?;
    std::fs::write(&input_path, source).map_err(|err| MediaPmError::Io {
        operation: "write document input".to_string(),
        path: input_path.clone(),
        source: err,
    })?;
    // `validate_document_v{version}` is a plain function (not a contract):
    // applying it with `document | v{version}.validate_document_v{version}`
    // hits the deprecated function-as-contract path, so it is invoked as a
    // function.  Record contracts like `MediaPmStateV1` are applied with `|`
    // as usual.
    let validator = format!("validate_document_{version}");
    let application = if contract_name == validator {
        format!("{version}.{validator} document")
    } else {
        format!("document | {version}.{contract_name}")
    };
    std::fs::write(
        &wrapper_path,
        format!(
            "let {version} = import \"{version}.ncl\" in\n\
             let document = import \"document_input.ncl\" in\n\
             {application}\n",
        ),
    )
    .map_err(|err| MediaPmError::Io {
        operation: "write contract wrapper".to_string(),
        path: wrapper_path.clone(),
        source: err,
    })?;
    super::nickel_io::evaluate_nickel_source_to_json(&wrapper_path)
}

/// Applies one V1 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v1_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v1", contract_name, source)
}

/// Applies one V2 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v2_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v2", contract_name, source)
}

/// Validates one V1 mediapm document source against the embedded `v1.ncl`
/// `MediaPmDocumentV1` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v1_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v1_contract("validate_document_v1", source)
}

/// Validates one V2 mediapm document source against the embedded `v2.ncl`
/// `MediaPmDocumentV2` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v2_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v2_contract("validate_document_v2", source)
}

/// Applies one V3 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v3_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v3", contract_name, source)
}

/// Validates one V3 mediapm document source against the embedded `v3.ncl`
/// `MediaPmDocumentV3` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v3_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v3_contract("validate_document_v3", source)
}

/// Applies one V4 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v4_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v4", contract_name, source)
}

/// Validates one V4 mediapm document source against the embedded `v4.ncl`
/// `MediaPmDocumentV4` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v4_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v4_contract("validate_document_v4", source)
}

/// Applies one V5 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v5_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v5", contract_name, source)
}

/// Validates one V5 mediapm document source against the embedded `v5.ncl`
/// `MediaPmDocumentV5` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v5_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v5_contract("validate_document_v5", source)
}

/// Applies one V6 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v6_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v6", contract_name, source)
}

/// Validates one V6 mediapm document source against the embedded `v6.ncl`
/// `MediaPmDocumentV6` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v6_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v6_contract("validate_document_v6", source)
}

/// Applies one V7 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v7_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v7", contract_name, source)
}

/// Validates one V7 mediapm document source against the embedded `v7.ncl`
/// `MediaPmDocumentV7` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v7_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v7_contract("validate_document_v7", source)
}

/// Applies one V8 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v8_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v8", contract_name, source)
}

/// Validates one V8 mediapm document source against the embedded `v8.ncl`
/// `MediaPmDocumentV8` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v8_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v8_contract("validate_document_v8", source)
}

/// Applies one V9 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v9_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v9", contract_name, source)
}

/// Validates one V9 mediapm document source against the embedded `v9.ncl`
/// `MediaPmDocumentV9` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v9_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v9_contract("validate_document_v9", source)
}

/// Applies one V10 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v10_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v10", contract_name, source)
}

/// Validates one V10 mediapm document source against the embedded `v10.ncl`
/// `MediaPmDocumentV10` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v10_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v10_contract("validate_document_v10", source)
}

/// Applies one V11 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v11_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v11", contract_name, source)
}

/// Validates one V11 mediapm document source against the embedded `v11.ncl`
/// `MediaPmDocumentV11` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v11_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v11_contract("validate_document_v11", source)
}

/// Applies one V12 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v12_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v12", contract_name, source)
}

/// Validates one V12 mediapm document source against the embedded `v12.ncl`
/// `MediaPmDocumentV12` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v12_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v12_contract("validate_document_v12", source)
}

/// Applies one V13 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v13_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v13", contract_name, source)
}

/// Validates one V13 mediapm document source against the embedded `v13.ncl`
/// `MediaPmDocumentV13` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v13_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v13_contract("validate_document_v13", source)
}

/// Applies one V14 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v14_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v14", contract_name, source)
}

/// Validates one V14 mediapm document source against the embedded `v14.ncl`
/// `MediaPmDocumentV14` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v14_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v14_contract("validate_document_v14", source)
}

/// Evaluates one expression in the scope of the embedded `mod.ncl` registry
/// module (importing every file in `CONTRACT_SOURCES`).
///
/// # Errors
///
/// Returns [`MediaPmError`] when the temp workspace cannot be written or the
/// wrapper cannot be evaluated.
pub fn evaluate_mod_ncl_expression(expr: &str) -> Result<Value, MediaPmError> {
    let dir = mediapm_utils::temp::output_dir().map_err(|err| MediaPmError::Io {
        operation: "create mediapm registry validation temp dir".to_string(),
        path: std::env::temp_dir(),
        source: err,
    })?;
    for (name, source) in CONTRACT_SOURCES {
        let path = dir.path().join(name);
        std::fs::write(&path, source).map_err(|err| MediaPmError::Io {
            operation: format!("write embedded {name}"),
            path,
            source: err,
        })?;
    }
    let wrapper_path = dir.path().join("evaluate_expr.ncl");
    std::fs::write(&wrapper_path, format!("let shared = import \"mod.ncl\" in\n{expr}\n"))
        .map_err(|err| MediaPmError::Io {
            operation: "write registry expression wrapper".to_string(),
            path: wrapper_path.clone(),
            source: err,
        })?;
    super::nickel_io::evaluate_nickel_source_to_json(&wrapper_path)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};

    use super::v_latest::{
        AuthConfigLatest, MediaRuntimeStorageLatest, RuntimeLifecycleConfigLatest,
        RuntimePathsConfigLatest,
    };
    use super::{
        MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS, RuntimeBoundaryDeviations, V15_NCL_SOURCE,
        apply_v11_contract, apply_v12_contract, apply_v13_contract, evaluate_mod_ncl_expression,
        explicit_document, resolve_materialization_preference_order, resolve_runtime_storage,
        runtime_boundary, spelled_path, validate_v9_document, validate_v12_document,
        validate_v14_document,
    };
    use crate::config::{MediaPmDocument, MediaRuntimeStorage, RuntimeBasePaths};
    use crate::paths::MediaPmPaths;

    /// Verifies an unset boundary path resolves to an empty `PathBuf` rather
    /// than a fabricated one.
    ///
    /// The override machinery reads an empty path as "no override" so the
    /// `MediaPmPaths` defaults win. Populating a default here instead would
    /// silently redirect saves to a different path than the one `MediaPmPaths`
    /// exposes for reads.
    #[test]
    fn resolve_runtime_storage_leaves_unset_paths_empty() {
        let boundary = runtime_boundary(RuntimeBoundaryDeviations::default());
        let resolved = resolve_runtime_storage(
            &MediaRuntimeStorageLatest { paths: RuntimePathsConfigLatest::default(), ..boundary },
            &AuthConfigLatest::default(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        for path in [
            &resolved.paths.mediapm_dir,
            &resolved.paths.hierarchy_root_dir,
            &resolved.paths.mediapm_state_config,
            &resolved.paths.conductor_config,
            &resolved.paths.conductor_generated_config,
            &resolved.paths.conductor_state_config,
            &resolved.paths.conductor_schema_dir,
            &resolved.paths.mediapm_schema_dir,
            &resolved.paths.env_file,
            &resolved.paths.env_generated_file,
        ] {
            assert!(path.as_os_str().is_empty(), "unset boundary path must resolve to empty");
        }
        assert!(resolved.auth.file.as_os_str().is_empty(), "unset auth file must resolve to empty");
        assert!(
            resolved.paths.conductor.step_outputs.as_os_str().is_empty(),
            "unset step-outputs path must resolve to empty"
        );
    }

    /// Verifies a stated conductor path group resolves into the flattened
    /// conductor half instead of being dropped.
    #[test]
    fn resolve_runtime_storage_keeps_a_stated_step_outputs_path() {
        let boundary = MediaRuntimeStorageLatest {
            paths: RuntimePathsConfigLatest {
                step_outputs: Some("/out".to_string()),
                ..RuntimePathsConfigLatest::default()
            },
            ..runtime_boundary(RuntimeBoundaryDeviations::default())
        };
        let resolved = resolve_runtime_storage(
            &boundary,
            &AuthConfigLatest::default(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );
        assert_eq!(resolved.paths.conductor.step_outputs, PathBuf::from("/out"));
    }

    /// Verifies every scalar the boundary spells out resolves to the same
    /// value the resolved model documents.
    ///
    /// A boundary field left `None` and a field spelled out at its default must
    /// land on the same resolved value, or a document would resolve differently
    /// depending only on whether it spelled a default out.
    #[test]
    fn resolve_runtime_storage_agrees_with_defaults() {
        let resolved = resolve_runtime_storage(
            &runtime_boundary(RuntimeBoundaryDeviations::default()),
            &AuthConfigLatest::default(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            resolved.materialization.path_sanitization,
            crate::config::SanitizeNamesConfig::default()
        );
        assert_eq!(
            resolved.materialization.materialization_preference_order,
            crate::config::defaults::default_materialization_preference_order()
        );
        assert_eq!(
            resolved.cas.verify_on_read,
            mediapm_conductor::config::VerifyOnReadConfig::default()
        );
        assert_eq!(
            resolved.lifecycle.conductor.cas_reconstructed_cache_ttl_seconds,
            mediapm_conductor::defaults::DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS
        );
        assert_eq!(
            resolved.lifecycle.conductor.instance_ttl_seconds,
            crate::config::defaults::default_instance_ttl_seconds()
        );
        assert_eq!(
            resolved.lifecycle.conductor.conductor_maintenance_interval_seconds,
            mediapm_conductor::defaults::default_conductor_maintenance_interval_seconds()
        );
        assert_eq!(
            resolved.lifecycle.conductor.provisioned_tool_ttl_seconds,
            crate::config::defaults::default_provisioned_tool_ttl_seconds()
        );
        assert_eq!(resolved.step_outputs.save, crate::config::defaults::default_step_output_save());
        assert_eq!(
            resolved.step_outputs.retention_seconds,
            crate::config::defaults::default_step_output_retention_seconds()
        );
        assert_eq!(
            resolved.auth.auto_refresh,
            crate::config::defaults::default_auth_auto_refresh()
        );
        assert_eq!(
            resolved.auth.identity_cache_ttl_seconds,
            crate::config::defaults::default_auth_identity_cache_ttl_seconds()
        );
        assert!(
            resolved.auth.file.as_os_str().is_empty(),
            "unset auth file must resolve to the empty override path"
        );
        assert_ne!(
            resolved.paths.mediapm_dir,
            MediaRuntimeStorage::default().paths.mediapm_dir,
            "spelled-out paths must survive the round trip into the resolved model"
        );
    }

    /// Verifies a v5 document that states `auth.file` still
    /// reaches the resolved auth config after migration to the active version.
    ///
    /// v9 moved the setting to `auth.file`; the v8->v9 migration carries the
    /// legacy path forward.
    #[test]
    fn parity_v5_runtime_paths_auth_file_reaches_resolved_auth_config() {
        let source = r#"{
          version = 5,
          runtime = { paths = { auth_file = "/state/custom-auth.json" } },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to shared.current_version ({source})"
        ))
        .expect("v5 document with legacy auth_file must migrate to the active version");
        let document: MediaPmDocument =
            serde_json::from_value(value).expect("migrated document must deserialize");
        let resolved = resolve_runtime_storage(
            &document.runtime,
            &document.auth,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(resolved.auth.file, PathBuf::from("/state/custom-auth.json"));
    }

    /// Verifies the v9 auth block reaches the resolved config.
    #[test]
    fn parity_v9_auth_block_reaches_resolved_auth_config() {
        let source = r#"{
          version = 9,
          auth = {
            file = "/state/custom-auth.json",
            auto_refresh = false,
            identity_cache_ttl_seconds = 3600,
          },
        }"#;
        validate_v9_document(source).expect("the v9 Nickel contract must accept the auth block");
        let value = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to shared.current_version ({source})"
        ))
        .expect("the v9 document must migrate to the active version");
        assert_eq!(value["auth"]["file"], "/state/custom-auth.json");
        assert_eq!(value["auth"]["auto_refresh"], false);
        assert_eq!(value["auth"]["identity_cache_ttl_seconds"], 3600);

        let document: MediaPmDocument = serde_json::from_value(value)
            .expect("the strict Rust boundary must accept the auth block");
        let resolved = resolve_runtime_storage(
            &document.runtime,
            &document.auth,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(resolved.auth.file, PathBuf::from("/state/custom-auth.json"));
        assert!(!resolved.auth.auto_refresh);
        assert_eq!(resolved.auth.identity_cache_ttl_seconds, 3600);
    }

    /// Verifies `auth.file` wins when a migrated v8-shaped document carried both
    /// the legacy runtime path and the top-level auth block.
    #[test]
    fn migration_v8_to_v9_prefers_top_level_auth_file_over_legacy_runtime_path() {
        let source = r#"{
          version = 8,
          runtime = { paths = { auth_file = "/legacy/auth.json" } },
          auth = { file = "/preferred/auth.json" },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!("shared.migrate_to 9 ({source})"))
            .expect("v8-shaped document with both auth locations must migrate to v9");
        let document: MediaPmDocument =
            serde_json::from_value(value).expect("migrated document must deserialize");
        let resolved = resolve_runtime_storage(
            &document.runtime,
            &document.auth,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(resolved.auth.file, PathBuf::from("/preferred/auth.json"));
    }

    /// Verifies a document that states a background GC interval keeps it.
    ///
    /// The default assertion above proves the spelled-out default resolves;
    /// this one proves an explicit value is not overwritten on the way to the
    /// resolved model, which is the whole point of configuring the interval.
    #[test]
    fn resolve_runtime_storage_keeps_a_stated_background_gc_interval() {
        let boundary = runtime_boundary(RuntimeBoundaryDeviations::default());
        let stated = MediaRuntimeStorageLatest {
            lifecycle: RuntimeLifecycleConfigLatest {
                conductor_maintenance_interval_seconds: Some(42),
                ..RuntimeLifecycleConfigLatest::default()
            },
            ..boundary
        };

        let resolved = resolve_runtime_storage(
            &stated,
            &AuthConfigLatest::default(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            resolved.lifecycle.conductor.conductor_maintenance_interval_seconds, 42,
            "a stated interval must reach the resolved model unchanged"
        );
    }

    /// Verifies an empty preference order is refused where the document is
    /// parsed, not where the materializer would run it.
    ///
    /// Both Nickel contracts accept `[]` as an array of the enum, so nothing
    /// upstream of this check refuses it. A materializer that accepted it would
    /// have no method to attempt and would fail every entry, which reads as a
    /// broken library rather than as a broken document.
    #[test]
    fn strict_an_empty_materialization_preference_order_is_refused_at_the_boundary() {
        let boundary = serde_json::json!({
            "materialization": { "materialization_preference_order": [] }
        });
        let error = serde_json::from_value::<MediaRuntimeStorageLatest>(boundary)
            .expect_err("an empty order names no method to attempt, so it cannot load");
        assert!(
            error.to_string().contains("non-empty"),
            "the message has to say what is wrong with the list: {error}"
        );
    }

    /// Verifies a repeated method is refused at the boundary.
    ///
    /// A duplicate claims a second attempt that the list cannot deliver, and
    /// the second attempt would be the same call as the first.
    #[test]
    fn strict_a_duplicate_materialization_method_is_refused_at_the_boundary() {
        let boundary = serde_json::json!({
            "materialization": { "materialization_preference_order": ["copy", "copy"] }
        });
        let error = serde_json::from_value::<MediaRuntimeStorageLatest>(boundary)
            .expect_err("a repeated method is not a second chance");
        assert!(
            error.to_string().contains("duplicate"),
            "the message has to say the method repeats: {error}"
        );
    }

    /// Verifies a misspelt lifecycle key is refused at the boundary.
    ///
    /// The lifecycle group carries the conductor's fields, and serde does not
    /// enforce `deny_unknown_fields` across a flattened field: without the
    /// explicit field set a misspelt key would decode as the default instead
    /// of failing.
    #[test]
    fn strict_a_misspelt_lifecycle_key_is_refused_at_the_boundary() {
        let boundary = serde_json::json!({ "lifecycle": { "instance_ttl_second": 1 } });
        let error = serde_json::from_value::<MediaRuntimeStorageLatest>(boundary)
            .expect_err("a misspelt lifecycle key must not decode as the default");
        assert!(
            error.to_string().contains("instance_ttl_second"),
            "the message has to name the misspelt key: {error}"
        );
    }

    /// Verifies the materialization accessor resolves an unset knob to the
    /// default order and leaves a stated one alone.
    ///
    /// The materializer reads this accessor instead of the boundary field, so
    /// the `None`-means-default rule has to be the same rule
    /// [`resolve_runtime_storage`] applies; a run that disagreed with the
    /// resolved model would attempt a different order than the rest of the
    /// crate believes it did.
    #[test]
    fn resolve_materialization_preference_order_matches_the_resolved_model() {
        let unset = MediaRuntimeStorageLatest::default();
        assert_eq!(
            resolve_materialization_preference_order(&unset),
            crate::config::defaults::default_materialization_preference_order()
        );

        let stated = resolve_runtime_storage(
            &MediaRuntimeStorageLatest {
                materialization: super::v_latest::RuntimeMaterializationConfigLatest {
                    materialization_preference_order: Some(vec![
                        crate::config::MaterializationMethod::Copy,
                    ]),
                    verify_materialization: None,
                    path_sanitization: None,
                    payload_staging: mediapm_conductor::PayloadStaging::InPlace,
                },
                ..MediaRuntimeStorageLatest::default()
            },
            &AuthConfigLatest::default(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );
        assert_eq!(
            stated.materialization.materialization_preference_order,
            vec![crate::config::MaterializationMethod::Copy]
        );
    }

    /// Pins the spelled-out path table to the layout `MediaPmPaths` actually
    /// resolves.
    ///
    /// [`spelled_path_layout`] is the only place outside `paths.rs` that knows
    /// the runtime layout, so a layout change that updates one and not the
    /// other would emit a `mediapm.ncl` whose written paths disagree with the
    /// paths the runtime uses — a document that validates and then resolves
    /// somewhere else. Comparing the table against a real
    /// `MediaPmPaths::from_root` is what makes the second source of truth
    /// safe rather than merely tidy.
    #[test]
    fn runtime_boundary_spells_out_the_documented_path_layout() {
        let root = Path::new("/workspace");
        let paths = MediaPmPaths::from_root(root);

        assert_eq!(spelled_path("mediapm_dir"), ".mediapm");
        assert_eq!(
            spelled_path("hierarchy_root_dir"),
            ".",
            "the workspace root is the spelled-out hierarchy root"
        );
        assert_eq!(spelled_path("conductor_config"), "mediapm.conductor.ncl");
        assert_eq!(spelled_path("conductor_generated_config"), "mediapm.conductor.generated.ncl");

        for (knob, expected) in [
            ("mediapm_dir", &paths.runtime_root),
            ("mediapm_state_config", &paths.mediapm_state_json),
            ("conductor_config", &paths.conductor_user_ncl),
            ("conductor_generated_config", &paths.conductor_generated_ncl),
            ("conductor_state_config", &paths.conductor_state_config),
            ("conductor_schema_dir", &paths.conductor_schema_dir),
            (
                "mediapm_schema_dir",
                paths
                    .schema_export_dir
                    .as_ref()
                    .expect("the mediapm contract export is enabled by default"),
            ),
            ("env_file", &paths.env_file),
            ("env_generated_file", &paths.env_generated_file),
        ] {
            let relative = expected
                .strip_prefix(root)
                .unwrap_or_else(|_| panic!("{knob} is not under the workspace root"))
                .to_string_lossy()
                .replace('\\', "/");
            assert_eq!(spelled_path(knob), relative, "spelled-out {knob} must match MediaPmPaths");
        }
    }

    /// Verifies the boundary constructor spells out every knob, so a document
    /// built through it documents the whole runtime surface.
    ///
    /// This is the property the two demos depend on: their generated
    /// `mediapm.ncl` must keep listing every field regardless of which
    /// deviations the caller supplied.
    #[test]
    fn runtime_boundary_spells_out_every_knob() {
        let boundary = runtime_boundary(RuntimeBoundaryDeviations::default());

        assert_eq!(boundary.paths.mediapm_dir.as_deref(), Some(".mediapm"));
        assert_eq!(boundary.paths.hierarchy_root_dir.as_deref(), Some("."));
        assert_eq!(boundary.paths.mediapm_state_config.as_deref(), Some(".mediapm/state.json"));
        assert!(boundary.materialization.materialization_preference_order.is_some());
        assert!(boundary.materialization.verify_materialization.is_some());
        assert!(boundary.cas.is_some());
        assert_eq!(
            boundary.lifecycle.cas_reconstructed_cache_ttl_seconds,
            Some(mediapm_conductor::defaults::DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS)
        );
        assert_eq!(
            boundary.lifecycle.instance_ttl_seconds,
            Some(mediapm_conductor::defaults::DEFAULT_INSTANCE_TTL_SECONDS)
        );
        assert_eq!(
            boundary.lifecycle.provisioned_tool_ttl_seconds,
            Some(mediapm_conductor::defaults::DEFAULT_PROVISIONED_TOOL_TTL_SECONDS),
            "the write direction spells out the provisioned-tool TTL"
        );
        assert!(boundary.step_outputs.is_some());

        assert_eq!(
            boundary.materialization.payload_staging,
            mediapm_conductor::PayloadStaging::InPlace,
            "the staging default is the conductor's `in_place`"
        );
        assert!(
            boundary.materialization.path_sanitization.is_none(),
            "the boundary deviation carries no sanitization setting"
        );
    }

    /// Verifies a document built through the write-direction boundary omits an
    /// unset legacy `auth_file` and satisfies the v14 contract.
    #[test]
    fn parity_boundary_document_omits_unset_auth_file_and_validates_active() {
        let mut document = MediaPmDocument {
            runtime: runtime_boundary(RuntimeBoundaryDeviations::default()),
            ..MediaPmDocument::default()
        };
        // `path_sanitization` serializes as null through its enum shape in
        // some forms; keep this test focused on the auth/path surface.
        document.runtime.materialization.path_sanitization =
            Some(crate::config::SanitizeNamesConfig::Custom(std::collections::BTreeMap::from([(
                '<', '_',
            )])));

        let rendered =
            mediapm_utils::nickel::render_document_as_nickel(&document, "mediapm document")
                .expect("render boundary document");
        let source = String::from_utf8(rendered).expect("rendered Nickel source is UTF-8");
        assert!(
            !source.contains("auth_file"),
            "legacy auth_file must not be rendered by the v9 boundary:\n{source}"
        );

        let validated = validate_v14_document(&source)
            .expect("a boundary-built document must satisfy the v14 contract");
        assert!(
            validated["runtime"]["paths"].get("auth_file").is_none(),
            "validation must not invent an auth_file key: {validated}"
        );
    }

    /// Verifies `MEDIAPM_AUTH_FILE` is the environment lever for the auth-file
    /// override.
    ///
    /// Clap reads `env = "..."` from the process at parse time, so this pins
    /// the arg definition rather than setting a process-wide variable that
    /// would race sibling tests. The check lives here because this module owns
    /// the boundary whose `auth_file` key the lever overrides.
    #[cfg(feature = "cli")]
    #[test]
    fn auth_file_env_lever_is_mediapm_auth_file() {
        use clap::CommandFactory;

        let env = mediapm_cli::Cli::command()
            .get_arguments()
            .find(|arg| arg.get_id().as_str() == "auth_file")
            .expect("the CLI declares an auth-file argument")
            .get_env()
            .map(|name| name.to_string_lossy().into_owned());
        assert_eq!(env.as_deref(), Some("MEDIAPM_AUTH_FILE"));
    }

    /// Verifies the three-state `mediapm_state_config` deviation keeps its
    /// middle case distinct from the default.
    ///
    /// A document that means to demonstrate the unset state must serialize
    /// `mediapm_state_config = null`; collapsing `Some(None)` into the default
    /// would silently change what the document teaches.
    #[test]
    fn explicitly_unset_state_config_differs_from_the_default() {
        let unset = runtime_boundary(RuntimeBoundaryDeviations {
            mediapm_state_config: Some(None),
            ..Default::default()
        });
        let spelled = runtime_boundary(RuntimeBoundaryDeviations::default());

        assert_eq!(unset.paths.mediapm_state_config, None);
        assert_eq!(spelled.paths.mediapm_state_config.as_deref(), Some(".mediapm/state.json"));
        assert_ne!(unset.paths.mediapm_state_config, spelled.paths.mediapm_state_config);
    }

    /// T4 acceptance: v9 documents load and re-serialize as v10 with no
    /// `musicbrainz_identity`.
    #[test]
    fn migration_v9_to_v10_removes_musicbrainz_identity_and_reserializes_as_v10() {
        let source = r#"{
          version = 9,
          media = {
            m = {
              musicbrainz_identity = "acoustid",
              identifiers = {
                musicbrainz_release_id = "auto",
              },
              steps = [],
            },
          },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!("shared.migrate_to 10 ({source})"))
            .expect("v9 document must migrate to v10");
        assert_eq!(value["version"], 10);
        let source_obj = value["media"]["m"].as_object().expect("media source object");
        assert!(
            !source_obj.contains_key("musicbrainz_identity"),
            "v10 must not contain musicbrainz_identity: {value}"
        );
        let identifiers = &value["media"]["m"]["identifiers"];
        assert_eq!(identifiers["musicbrainz_recording_id"], "required");
        assert_eq!(identifiers["musicbrainz_release_id"], "infer");
        assert_eq!(identifiers["musicbrainz_release_group_id"], "infer");
        assert_eq!(identifiers["musicbrainz_track_id"], "infer");
        assert_eq!(identifiers["isrc"], "infer");
        assert_eq!(identifiers["discid"], "infer");
        assert_eq!(identifiers["iswc"], "infer");

        let document: MediaPmDocument =
            serde_json::from_value(value).expect("v10 doc must deserialize");
        let reserialized = serde_json::to_value(&document).expect("reserialize");
        let media = reserialized["media"]["m"].as_object().expect("media object");
        assert!(
            !media.contains_key("musicbrainz_identity"),
            "reserialized v10 must not contain musicbrainz_identity: {reserialized}"
        );
        assert_eq!(reserialized["version"], 10);
    }

    /// T4 acceptance: migration of all three legacy modes and of `auto`.
    #[test]
    fn migration_v9_to_v10_maps_legacy_modes_and_auto_release() {
        // explicit mode: explicit identifiers stay explicit; non-explicit become infer; release auto => infer.
        let explicit = r#"{
          version = 9,
          media = {
            m = {
              musicbrainz_identity = "explicit",
              identifiers = {
                musicbrainz_recording_id = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae",
                musicbrainz_release_id = "auto",
                isrc = "USRC17607839",
              },
            },
          },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!("shared.migrate_to 10 ({explicit})"))
            .expect("explicit migration");
        let ids = &value["media"]["m"]["identifiers"];
        assert_eq!(ids["musicbrainz_recording_id"], "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae");
        assert_eq!(ids["musicbrainz_release_id"], "infer");
        assert_eq!(ids["musicbrainz_release_group_id"], "infer");
        assert_eq!(ids["musicbrainz_track_id"], "infer");
        assert_eq!(ids["isrc"], "USRC17607839");
        assert_eq!(ids["discid"], "infer");
        assert_eq!(ids["iswc"], "infer");

        // acoustid mode: recording becomes required, others infer, explicit values preserved; auto => infer.
        let acoustid = r#"{
          version = 9,
          media = {
            m = {
              musicbrainz_identity = "acoustid",
              identifiers = {
                musicbrainz_release_id = "auto",
                musicbrainz_release_group_id = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae",
              },
            },
          },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!("shared.migrate_to 10 ({acoustid})"))
            .expect("acoustid migration");
        let ids = &value["media"]["m"]["identifiers"];
        assert_eq!(ids["musicbrainz_recording_id"], "required");
        assert_eq!(ids["musicbrainz_release_id"], "infer");
        assert_eq!(ids["musicbrainz_release_group_id"], "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae");
        assert_eq!(ids["musicbrainz_track_id"], "infer");
        assert_eq!(ids["isrc"], "infer");
        assert_eq!(ids["discid"], "infer");
        assert_eq!(ids["iswc"], "infer");

        // none mode: all become none; release auto => none.
        let none_mode = r#"{
          version = 9,
          media = {
            m = {
              musicbrainz_identity = "none",
              identifiers = {
                musicbrainz_release_id = "auto",
              },
            },
          },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!("shared.migrate_to 10 ({none_mode})"))
            .expect("none migration");
        let ids = &value["media"]["m"]["identifiers"];
        assert_eq!(ids["musicbrainz_recording_id"], "none");
        assert_eq!(ids["musicbrainz_release_id"], "none");
        assert_eq!(ids["musicbrainz_release_group_id"], "none");
        assert_eq!(ids["musicbrainz_track_id"], "none");
        assert_eq!(ids["isrc"], "none");
        assert_eq!(ids["discid"], "none");
        assert_eq!(ids["iswc"], "none");

        // defaulted mode (missing musicbrainz_identity defaults to acoustid) + explicit release auto.
        let defaulted = r#"{
          version = 9,
          media = {
            m = {
              identifiers = {
                musicbrainz_release_id = "auto",
              },
            },
          },
        }"#;
        let value = evaluate_mod_ncl_expression(&format!("shared.migrate_to 10 ({defaulted})"))
            .expect("defaulted migration");
        let ids = &value["media"]["m"]["identifiers"];
        assert_eq!(ids["musicbrainz_recording_id"], "required");
        assert_eq!(ids["musicbrainz_release_id"], "infer");
    }

    /// A v10 document migrates to v11 with the step-output group absent, so
    /// the documented defaults apply when the boundary resolves it.
    #[test]
    fn v10_to_v11_migration_leaves_step_output_absent() {
        let value = evaluate_mod_ncl_expression("shared.migrate_to 11 ({ version = 10 })")
            .expect("v10 document migrates to v11");
        assert_eq!(value["version"], 11);
        assert!(
            value["runtime"].get("step_output").is_none(),
            "the migration must not invent a policy: {value}"
        );

        let document: MediaPmDocument =
            serde_json::from_value(value).expect("v11 doc must deserialize");
        assert!(document.runtime.step_outputs.is_none(), "absent keeps the default policy");
        let resolved = resolve_runtime_storage(
            &document.runtime,
            &document.auth,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/w/.mediapm".into() },
        );
        assert!(resolved.step_outputs.save);
        assert_eq!(
            resolved.step_outputs.retention_seconds,
            Some(mediapm_conductor::defaults::DEFAULT_STEP_OUTPUT_RETENTION_SECONDS)
        );
    }

    /// The reverse hop drops the group, since v10 has no step-output policy.
    #[test]
    fn v11_to_v10_migration_drops_step_output() {
        let value = evaluate_mod_ncl_expression(
            "shared.migrate_to 10 ({ version = 11, runtime = { step_output = { save = false } } })",
        )
        .expect("v11 document migrates down");
        assert_eq!(value["version"], 10);
        assert!(
            value["runtime"].get("step_output").is_none(),
            "v10 has no step-output field: {value}"
        );
    }

    /// `null` retention means "never expire" and survives the boundary.
    #[test]
    fn v11_step_output_null_retention_resolves_to_never() {
        apply_v11_contract(
            "validate_document_v11",
            r"{ version = 11, runtime = { step_output = { save = false, retention_seconds = null } } }",
        )
        .expect("null retention is a valid policy");
        let value = evaluate_mod_ncl_expression(
            r"shared.migrate_to 14 ({ version = 11, runtime = { step_output = { save = false, retention_seconds = null } } })",
        )
        .expect("the v11 policy migrates to the active version");
        let document: MediaPmDocument =
            serde_json::from_value(value).expect("migrated doc must deserialize");
        let policy = document.runtime.step_outputs.expect("the policy survives the migration");
        assert!(!policy.save);
        assert_eq!(policy.retention_seconds, None, "null means never expire");
    }

    /// A negative or fractional retention is refused by the contract instead
    /// of being truncated or wrapped.
    #[test]
    fn v11_step_output_retention_must_be_a_whole_non_negative_number() {
        for bad in ["-1", "1.5"] {
            let error = apply_v11_contract(
                "validate_document_v11",
                &format!(
                    r"{{ version = 11, runtime = {{ step_output = {{ retention_seconds = {bad} }} }} }}"
                ),
            )
            .expect_err("a bad retention must be rejected");
            assert!(
                error.to_string().contains("retention_seconds"),
                "error must name the field: {error}"
            );
        }

        let zero = apply_v11_contract(
            "validate_document_v11",
            r"{ version = 11, runtime = { step_output = { retention_seconds = 0 } } }",
        )
        .expect("zero retention is a whole, non-negative number");
        assert_eq!(zero["runtime"]["step_output"]["retention_seconds"], 0);
    }

    /// The grouped policy is closed and typed: a misspelt field and a
    /// non-boolean `save` are refused instead of silently ignored.
    #[test]
    fn v11_step_output_rejects_unknown_fields_and_non_boolean_save() {
        let unknown = apply_v11_contract(
            "validate_document_v11",
            r"{ version = 11, runtime = { step_output = { save = true, bogus = 1 } } }",
        )
        .expect_err("an unknown step-output field must be rejected");
        assert!(unknown.to_string().contains("bogus"), "error must name the field: {unknown}");

        let wrong_type = apply_v11_contract(
            "validate_document_v11",
            r#"{ version = 11, runtime = { step_output = { save = "yes" } } }"#,
        )
        .expect_err("a non-boolean save must be rejected");
        assert!(wrong_type.to_string().contains("save"), "error must name the field: {wrong_type}");
    }

    /// A v11 document migrates to v12 by restamping: the path template
    /// language did not change, only its enforcement.
    #[test]
    fn v11_to_v12_migration_restamps_and_keeps_path_templates() {
        let value = evaluate_mod_ncl_expression(
            "shared.migrate_to 12 ({ version = 11, hierarchy = [{ kind = \"folder\", path = \"${media.metadata.title}\" }] })",
        )
        .expect("v11 document migrates to v12");
        assert_eq!(value["version"], 12);
        assert_eq!(value["hierarchy"][0]["path"], "${media.metadata.title}");

        let document: MediaPmDocument =
            serde_json::from_value(value).expect("v12 doc must deserialize");
        assert_eq!(document.hierarchy[0].path.components(), ["${media.metadata.title}"]);
    }

    /// The reverse hop keeps the template text: v11 accepts any string, so a
    /// valid v12 template is still valid there.
    #[test]
    fn v12_to_v11_migration_keeps_path_templates() {
        let value = evaluate_mod_ncl_expression(
            "shared.migrate_to 11 ({ version = 12, hierarchy = [{ kind = \"folder\", path = \"${media.id}\" }] })",
        )
        .expect("v12 document migrates down");
        assert_eq!(value["version"], 11);
        assert_eq!(value["hierarchy"][0]["path"], "${media.id}");
    }

    /// The v12 contract types the hierarchy template strings: supported
    /// placeholders pass, malformed ones fail at load, and no metadata key is
    /// required to exist.
    #[test]
    fn v12_path_template_contract_rejects_malformed_placeholders() {
        let valid = apply_v12_contract(
            "validate_document_v12",
            r#"{ version = 12, hierarchy = [{ kind = "folder", path = "${media.id}/${media.metadata.unresolved_key}", rename_files = [{ pattern = "a", replacement = "${media.metadata.title}" }] }] }"#,
        )
        .expect("a syntactically valid template passes without resolving its keys");
        assert_eq!(valid["hierarchy"][0]["path"], "${media.id}/${media.metadata.unresolved_key}");

        let capture = apply_v12_contract(
            "validate_document_v12",
            r#"{ version = 12, hierarchy = [{ kind = "folder", rename_files = [{ pattern = "a", replacement = "${title}-${1}" }] }] }"#,
        )
        .expect("a regex capture expansion in a rename replacement must keep loading");
        assert_eq!(capture["hierarchy"][0]["rename_files"][0]["replacement"], "${title}-${1}");

        for bad in [
            r#"{ version = 12, hierarchy = [{ kind = "folder", path = "${media.title}" }] }"#,
            r#"{ version = 12, hierarchy = [{ kind = "folder", path = "${media.metadata.}" }] }"#,
            r#"{ version = 12, hierarchy = [{ kind = "folder", path = "${media.id" }] }"#,
            r#"{ version = 12, hierarchy = [{ kind = "folder", rename_files = [{ pattern = "a", replacement = "${foo-bar}" }] }] }"#,
            r#"{ version = 12, hierarchy = [{ kind = "folder", path = "${1}" }] }"#,
        ] {
            apply_v12_contract("validate_document_v12", bad)
                .expect_err("a malformed path template must fail the v12 contract");
        }
    }

    /// `validate_v12_document` is the unversioned-name-free entry point onto
    /// the active contract.
    #[test]
    fn validate_v12_document_accepts_a_minimal_document() {
        let value = validate_v12_document("{ version = 12 }")
            .expect("a minimal v12 document satisfies the active contract");
        assert_eq!(value["version"], 12);
    }

    /// A v12 document migrates to v13 by restamping: the new lifecycle field is
    /// optional, so the migration neither invents a policy nor drops what the
    /// document stated.
    #[test]
    fn v12_to_v13_migration_restamps_and_keeps_the_record() {
        let value = evaluate_mod_ncl_expression(
            "shared.migrate_to 13 ({ version = 12, runtime = { lifecycle = { instance_ttl_seconds = 17 } } })",
        )
        .expect("v12 document migrates to v13");
        assert_eq!(value["version"], 13);
        assert_eq!(value["runtime"]["lifecycle"]["instance_ttl_seconds"], 17);
        assert!(
            value["runtime"]["lifecycle"].get("provisioned_tool_ttl_seconds").is_none(),
            "the migration must not invent a TTL: {value}"
        );
    }

    /// The reverse hop drops the v13-only field, because the v12 closed contract
    /// has no room for it, and keeps the rest of the lifecycle record.
    #[test]
    fn v13_to_v12_migration_drops_the_provisioned_tool_ttl() {
        let value = evaluate_mod_ncl_expression(
            "shared.migrate_to 12 ({ version = 13, runtime = { lifecycle = { instance_ttl_seconds = 17, provisioned_tool_ttl_seconds = 0 } } })",
        )
        .expect("v13 document migrates down");
        assert_eq!(value["version"], 12);
        assert_eq!(value["runtime"]["lifecycle"]["instance_ttl_seconds"], 17);
        assert!(
            value["runtime"]["lifecycle"].get("provisioned_tool_ttl_seconds").is_none(),
            "v12 has no provisioned-tool TTL: {value}"
        );

        // The migrated document satisfies the v12 closed contract, which is
        // what makes the down edge usable rather than merely shape-preserving.
        apply_v12_contract(
            "validate_document_v12",
            "{ version = 12, runtime = { lifecycle = { instance_ttl_seconds = 17 } } }",
        )
        .expect("the migrated shape is a valid v12 document");
    }

    /// A v12 document round-trips through v13 and back with its content intact.
    #[test]
    fn v12_document_round_trips_through_v13() {
        let source = r#"{
          version = 12,
          runtime = { lifecycle = { instance_ttl_seconds = 17, background_gc_interval_seconds = 5 } },
          hierarchy = [{ kind = "folder", path = "media" }],
        }"#;
        let up = evaluate_mod_ncl_expression(&format!("shared.migrate_to 13 ({source})"))
            .expect("migrate up");
        assert_eq!(up["version"], 13);
        // The active boundary reads the active version, so the v13 value is
        // carried one hop further before deserializing. Reading it as active
        // would only work if the boundary silently ignored v13-only keys.
        let active = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 14 (shared.migrate_to 13 ({source}))"
        ))
        .expect("migrate up to the active version");
        let document: MediaPmDocument = serde_json::from_value(active)
            .expect("the active boundary accepts the migrated document");
        let resolved = resolve_runtime_storage(
            &document.runtime,
            &document.auth,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );
        assert_eq!(resolved.lifecycle.conductor.instance_ttl_seconds, 17);
        assert_eq!(
            resolved.lifecycle.conductor.provisioned_tool_ttl_seconds,
            crate::config::defaults::default_provisioned_tool_ttl_seconds(),
            "an absent TTL resolves to the built-in default"
        );

        // The boundary document rendered back to Nickel is the down hop's
        // input: a raw JSON body would parse `"key": "value"` as an annotation.
        let rendered =
            mediapm_utils::nickel::render_document_as_nickel(&document, "mediapm document")
                .expect("render the migrated document");
        let source = String::from_utf8(rendered).expect("rendered Nickel source is UTF-8");
        let back = evaluate_mod_ncl_expression(&format!("shared.migrate_to 12 ({source})"))
            .expect("migrate down");
        assert_eq!(back["version"], 12);
        assert_eq!(back["runtime"]["lifecycle"]["instance_ttl_seconds"], 17);
        assert_eq!(back["hierarchy"][0]["path"], "media");
    }

    /// The v13 lifecycle field is a whole, non-negative number: zero is a real
    /// TTL, and a fraction, a negative, a string, or an unknown key is refused.
    #[test]
    fn v13_provisioned_tool_ttl_is_a_whole_non_negative_number() {
        for good in [0, 1, 86_400] {
            let value = apply_v13_contract(
                "validate_document_v13",
                &format!(
                    "{{ version = 13, runtime = {{ lifecycle = {{ provisioned_tool_ttl_seconds = {good} }} }} }}"
                ),
            )
            .expect("a whole, non-negative TTL is valid");
            assert_eq!(value["runtime"]["lifecycle"]["provisioned_tool_ttl_seconds"], good);
        }

        for bad in ["-1", "1.5", "\"60\""] {
            let error = apply_v13_contract(
                "validate_document_v13",
                &format!(
                    "{{ version = 13, runtime = {{ lifecycle = {{ provisioned_tool_ttl_seconds = {bad} }} }} }}"
                ),
            )
            .expect_err("a bad TTL must be rejected");
            assert!(
                error.to_string().contains("provisioned_tool_ttl_seconds"),
                "the error must name the field: {error}"
            );
        }

        let unknown = apply_v13_contract(
            "validate_document_v13",
            "{ version = 13, runtime = { lifecycle = { provisioned_tool_ttl = 60 } } }",
        )
        .expect_err("an unknown lifecycle key must be rejected");
        assert!(
            unknown.to_string().contains("provisioned_tool_ttl"),
            "the error must name the unknown field: {unknown}"
        );
    }

    /// Every runtime value a V13 document states survives the V14 round trip.
    #[test]
    fn v13_runtime_round_trips_through_v14_losslessly() {
        let source = r#"{
          version = 13,
          runtime = {
            paths = { mediapm_dir = "/m" },
            materialization = {
              materialization_preference_order = ["hardlink"],
              verify_materialization = false,
              payload_staging = "in_place",
            },
            verification = {
              verify_on_read = ["always", "sample", "stale"],
              verify_on_read_sample_denominator = 7,
              verify_on_read_stale_timeout_secs = 60,
            },
            caching = { reconstructed_cache_ttl_seconds = 42 },
            lifecycle = {
              instance_ttl_seconds = 17,
              background_gc_interval_seconds = 5,
              provisioned_tool_ttl_seconds = 9,
            },
            environment = { profiler_enabled = true },
            step_output = { save = false, retention_seconds = null },
            path_sanitization = "inherit",
            instance_key_secret = { use_secret = false },
          },
        }"#;
        let original = evaluate_mod_ncl_expression(&format!("shared.migrate_to 13 ({source})"))
            .expect("a v13 document is the identity migration's fixed point");
        let upgraded = evaluate_mod_ncl_expression(&format!("shared.migrate_to 14 ({source})"))
            .expect("a v13 document migrates up");
        assert_eq!(
            upgraded["runtime"]["cas"]["verify_on_read"]["sample"]["denominator"], 7,
            "the sample denominator moves into the strategy object unchanged"
        );
        let downgraded = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 13 (shared.migrate_to 14 ({source}))"
        ))
        .expect("the v14 document migrates down");
        assert_eq!(
            downgraded["runtime"], original["runtime"],
            "the round trip must preserve every stated runtime value"
        );
    }

    /// V15 drops the unused profiler knob, and the down migration restores
    /// its documented default without disturbing the rest of the group.
    #[test]
    fn v15_drops_the_unused_profiler_setting() {
        let source = r#"{
          version = 14,
          runtime = {
            environment = {
              profiler_enabled = true,
              platform_inherited_env_vars = { windows = ["PATH"] },
            },
          },
        }"#;
        let upgraded = evaluate_mod_ncl_expression(&format!("shared.migrate_to 15 ({source})"))
            .expect("a v14 document migrates up");
        assert_eq!(
            upgraded["runtime"]["environment"],
            serde_json::json!({ "platform_inherited_env_vars": { "windows": ["PATH"] } }),
            "the dead profiler knob is removed and the rest of the group survives"
        );

        let downgraded = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 14 (shared.migrate_to 15 ({source}))"
        ))
        .expect("the v15 document migrates down");
        assert_eq!(
            downgraded["runtime"]["environment"]["profiler_enabled"], false,
            "the down migration restores the old default"
        );
        assert_eq!(
            downgraded["runtime"]["environment"]["platform_inherited_env_vars"],
            serde_json::json!({ "windows": ["PATH"] }),
            "the down migration keeps the rest of the group"
        );
    }

    /// A group the document omits stays omitted through the round trip.
    ///
    /// The recursive merge is the risk here: a V14-only child left beside its
    /// V13 replacement would show up as a materialized empty group the source
    /// never stated.
    #[test]
    fn v13_round_trip_covers_omitted_groups() {
        for source in [
            r"{ version = 13, runtime = { environment = { profiler_enabled = true } } }",
            r"{ version = 13, runtime = { lifecycle = { instance_ttl_seconds = 17 } } }",
        ] {
            let original = evaluate_mod_ncl_expression(&format!("shared.migrate_to 13 ({source})"))
                .expect("a v13 document is the identity migration's fixed point");
            let downgraded = evaluate_mod_ncl_expression(&format!(
                "shared.migrate_to 13 (shared.migrate_to 14 ({source}))"
            ))
            .expect("the v14 document migrates down");
            assert_eq!(
                downgraded["runtime"], original["runtime"],
                "the round trip must preserve runtime for {source}"
            );
        }
    }

    /// Boolean and partial verify-on-read policies fold into the V13 list with
    /// the V14 meaning.
    ///
    /// `true` is the V14 default object (stale included), not the old mediapm
    /// two-strategy default; a partial object keeps the defaults of the
    /// strategies it omits.
    #[test]
    fn verify_on_read_booleans_and_partials_fold_into_the_v13_list() {
        let cases = [
            ("true", serde_json::json!(["modified", "sample", "stale"]), 1024, 2_592_000),
            ("false", serde_json::json!([]), 1024, 2_592_000),
            (
                "{ always = true, modified = false, sample = { denominator = 5 } }",
                serde_json::json!(["always", "sample", "stale"]),
                5,
                2_592_000,
            ),
        ];
        for (policy, strategies, denominator, stale_timeout) in cases {
            let down = evaluate_mod_ncl_expression(&format!(
                "shared.migrate_to 13 ({{ version = 14, runtime = {{ cas = {{ verify_on_read = {policy} }} }} }})"
            ))
            .expect("a verify policy migrates down");
            let verification = &down["runtime"]["verification"];
            assert_eq!(verification["verify_on_read"], strategies, "policy {policy}");
            assert_eq!(
                verification["verify_on_read_sample_denominator"], denominator,
                "policy {policy}"
            );
            assert_eq!(
                verification["verify_on_read_stale_timeout_secs"], stale_timeout,
                "policy {policy}"
            );
        }

        // A `true` policy survives the round trip as the V14 default object.
        let back = evaluate_mod_ncl_expression(
            "shared.migrate_to 14 (shared.migrate_to 13 ({ version = 14, runtime = { cas = { verify_on_read = true } } }))",
        )
        .expect("the folded list migrates back up");
        let policy = &back["runtime"]["cas"]["verify_on_read"];
        assert_eq!(policy["sample"]["denominator"], 1024);
        assert_eq!(policy["stale"]["timeout_seconds"], 2_592_000);
    }

    /// `validate_v14_document` still accepts a minimal V14 document: the
    /// migration chain keeps every supported version as a fixed point.
    #[test]
    fn validate_v14_document_accepts_a_minimal_document() {
        let value = validate_v14_document("{ version = 14 }")
            .expect("a minimal v14 document satisfies the v14 contract");
        assert_eq!(value["version"], 14);
    }

    /// The unversioned registry aliases resolve to the active V15 contract.
    #[test]
    fn active_registry_aliases_resolve_to_v15() {
        let current = evaluate_mod_ncl_expression("shared.current_version")
            .expect("the registry states its current version");
        assert_eq!(current, 15);
        let validated = evaluate_mod_ncl_expression("shared.validate_document { version = 15 }")
            .expect("the active alias validates a v15 document");
        assert_eq!(validated["version"], 15);
    }

    /// The mediapm serde default delegates to the conductor's sweep constant,
    /// so a document that says nothing and a default-built conductor agree.
    #[test]
    fn provisioned_tool_ttl_default_agrees_with_the_conductor() {
        assert_eq!(
            crate::config::defaults::default_provisioned_tool_ttl_seconds(),
            mediapm_conductor::provision::DEFAULT_PROVISION_TTL_SECONDS
        );
    }

    /// The full `mediapm.ncl` schema surface the all-explicit writer must cover.
    ///
    /// Pinned to the V15 contract (`v15.ncl`): top-level fields, the runtime
    /// groups and their leaves, and the auth block. Entries of `media`,
    /// `hierarchy`, and `tools` are user content written as stated, so the
    /// groups themselves are the leaves listed here. The contract's
    /// optional-only leaf records cannot be enumerated through Nickel
    /// (`std.record.fields` does not see an optional field with no value), so
    /// this list is the schema's readable form and
    /// [`schema_field_list_matches_the_v15_contract`] derives the same surface
    /// from the contract source and fails when the two drift.
    const MEDIAPM_DOCUMENT_SCHEMA_FIELDS: &[&str] = &[
        "version",
        "media",
        "hierarchy",
        "tools",
        "runtime",
        "runtime.paths",
        "runtime.paths.step_outputs",
        "runtime.paths.mediapm_dir",
        "runtime.paths.hierarchy_root_dir",
        "runtime.paths.mediapm_state_config",
        "runtime.paths.conductor_config",
        "runtime.paths.conductor_generated_config",
        "runtime.paths.conductor_state_config",
        "runtime.paths.conductor_schema_dir",
        "runtime.paths.mediapm_schema_dir",
        "runtime.paths.env_file",
        "runtime.paths.env_generated_file",
        "runtime.materialization",
        "runtime.materialization.payload_staging",
        "runtime.materialization.materialization_preference_order",
        "runtime.materialization.verify_materialization",
        "runtime.materialization.path_sanitization",
        "runtime.lifecycle",
        "runtime.lifecycle.instance_ttl_seconds",
        "runtime.lifecycle.conductor_maintenance_interval_seconds",
        "runtime.lifecycle.cas_maintenance_interval_seconds",
        "runtime.lifecycle.provisioned_tool_ttl_seconds",
        "runtime.lifecycle.cas_reconstructed_cache_ttl_seconds",
        "runtime.lifecycle.mediapm_metadata_cache_ttl_seconds",
        "runtime.environment",
        "runtime.environment.platform_inherited_env_vars",
        "runtime.environment.platform_inherited_env_vars.windows",
        "runtime.environment.platform_inherited_env_vars.linux",
        "runtime.environment.platform_inherited_env_vars.macos",
        "runtime.cas",
        "runtime.cas.verify_on_read",
        "runtime.cas.verify_on_read.always",
        "runtime.cas.verify_on_read.modified",
        "runtime.cas.verify_on_read.sample",
        "runtime.cas.verify_on_read.sample.denominator",
        "runtime.cas.verify_on_read.stale",
        "runtime.cas.verify_on_read.stale.timeout_seconds",
        "runtime.step_outputs",
        "runtime.step_outputs.save",
        "runtime.step_outputs.retention_seconds",
        "runtime.instance_key_secret",
        "runtime.instance_key_secret.use_secret",
        "runtime.instance_key_secret.require_generated_format",
        "runtime.tools",
        "auth",
        "auth.file",
        "auth.auto_refresh",
        "auth.identity_cache_ttl_seconds",
    ];

    /// Collects the dotted paths of one JSON value, groups included.
    fn collect_leaf_paths(value: &serde_json::Value, prefix: &str, out: &mut BTreeSet<String>) {
        out.insert(prefix.to_string());
        if let serde_json::Value::Object(entries) = value {
            for (key, entry) in entries {
                collect_leaf_paths(entry, &format!("{prefix}.{key}"), out);
            }
        }
    }

    /// The field paths the V15 document contract declares, derived from its
    /// source.
    ///
    /// The walk starts at `MediaPmDocumentV15` and follows only what the
    /// document can hold as a value: a named record contract is expanded, an
    /// array or an open record (`{ _ : T }`) stops at the group, and an inline
    /// closed record (or a union alias reaching one) contributes its own
    /// fields. Stopping at arrays matters most: `hierarchy` is a recursive
    /// user-content tree, not runtime schema.
    fn v15_document_field_paths() -> BTreeSet<String> {
        let definitions = nickel_definitions(V15_NCL_SOURCE);
        let mut paths = BTreeSet::new();
        expand_contract(&definitions, "MediaPmDocumentV15", "", &mut paths, &mut Vec::new());
        paths
    }

    /// Every column-0 `let NAME = ...` definition in one Nickel source, as
    /// `NAME -> body` text.
    fn nickel_definitions(source: &str) -> BTreeMap<String, String> {
        let lines: Vec<&str> = source.lines().collect();
        let mut definitions = BTreeMap::new();
        let mut index = 0;
        while index < lines.len() {
            if let Some(rest) = lines[index].strip_prefix("let ") {
                let rest = rest.strip_prefix("rec ").unwrap_or(rest);
                // A definition may put nothing after `=` when its body starts
                // on the next line.
                let parsed = rest
                    .split_once(" = ")
                    .map(|(name, after_equal)| (name, after_equal.trim_end().to_string()))
                    .or_else(|| rest.strip_suffix(" =").map(|name| (name, String::new())));
                if let Some((name, mut body)) = parsed {
                    index += 1;
                    if let Some(single_line) = body.strip_suffix(" in") {
                        body = single_line.to_string();
                    } else {
                        while index < lines.len() && lines[index] != "in" {
                            body.push('\n');
                            body.push_str(lines[index]);
                            index += 1;
                        }
                    }
                    definitions.insert(name.trim().to_string(), body);
                }
            }
            index += 1;
        }
        definitions
    }

    /// Expands one named contract at `prefix`.
    fn expand_contract(
        definitions: &BTreeMap<String, String>,
        name: &str,
        prefix: &str,
        out: &mut BTreeSet<String>,
        stack: &mut Vec<String>,
    ) {
        if stack.iter().any(|entry| entry == name) {
            return;
        }
        let Some(body) = definitions.get(name) else {
            return;
        };
        stack.push(name.to_string());
        let text = strip_nickel_comments(body);
        let trimmed = text.trim();
        if trimmed.starts_with('{') {
            let close =
                matching_delimiter(trimmed, '{', '}').expect("a contract record literal is closed");
            for entry in split_top_level_commas(&trimmed[1..close]) {
                expand_record_entry(definitions, &entry, prefix, out, stack);
            }
        } else {
            expand_type(definitions, trimmed, prefix, out, stack);
        }
        stack.pop();
    }

    /// Expands whatever one field type can hold at `prefix`.
    fn expand_type(
        definitions: &BTreeMap<String, String>,
        type_text: &str,
        prefix: &str,
        out: &mut BTreeSet<String>,
        stack: &mut Vec<String>,
    ) {
        let text = strip_nickel_comments(type_text);
        if text.trim_start().starts_with("Array") {
            return;
        }
        let (records, outside) = split_record_literals(&text);
        for record in records {
            for entry in split_top_level_commas(&record) {
                expand_record_entry(definitions, &entry, prefix, out, stack);
            }
        }
        for token in identifier_tokens(&outside) {
            if definitions.contains_key(&token) {
                expand_contract(definitions, &token, prefix, out, stack);
            }
        }
    }

    /// Records one `name | type` record entry and expands its type.
    fn expand_record_entry(
        definitions: &BTreeMap<String, String>,
        entry: &str,
        prefix: &str,
        out: &mut BTreeSet<String>,
        stack: &mut Vec<String>,
    ) {
        let Some((name, type_text)) = entry.split_once('|') else {
            return;
        };
        let name = name.trim();
        // `_` is an open record's value field: the record is a map, not a
        // statically enumerable group.
        if name.is_empty() || name == "_" {
            return;
        }
        let path = if prefix.is_empty() { name.to_string() } else { format!("{prefix}.{name}") };
        out.insert(path.clone());
        expand_type(definitions, type_text, &path, out, stack);
    }

    /// Splits a record body into its top-level comma-separated entries.
    fn split_top_level_commas(body: &str) -> Vec<String> {
        let mut entries = Vec::new();
        let mut current = String::new();
        let mut depth = 0isize;
        let mut in_string = false;
        let mut escaped = false;
        for ch in body.chars() {
            if in_string {
                current.push(ch);
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    in_string = false;
                }
                continue;
            }
            match ch {
                '"' => {
                    in_string = true;
                    current.push(ch);
                }
                '{' | '[' | '(' => {
                    depth += 1;
                    current.push(ch);
                }
                '}' | ']' | ')' => {
                    depth -= 1;
                    current.push(ch);
                }
                ',' if depth == 0 => entries.push(std::mem::take(&mut current)),
                _ => current.push(ch),
            }
        }
        if !current.trim().is_empty() {
            entries.push(current);
        }
        entries
    }

    /// Splits `text` into its inline record bodies and the text around them.
    fn split_record_literals(text: &str) -> (Vec<String>, String) {
        let mut records = Vec::new();
        let mut outside = String::new();
        let mut rest = text;
        while let Some(open) = rest.find('{') {
            outside.push_str(&rest[..open]);
            let Some(close) = matching_delimiter(&rest[open..], '{', '}') else {
                break;
            };
            records.push(rest[open + 1..open + close].to_string());
            rest = &rest[open + close + 1..];
        }
        outside.push_str(rest);
        (records, outside)
    }

    /// Returns the byte index of the delimiter closing the one at the start.
    fn matching_delimiter(text: &str, open: char, close: char) -> Option<usize> {
        let mut depth = 0usize;
        let mut in_string = false;
        let mut escaped = false;
        for (index, ch) in text.char_indices() {
            if in_string {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    in_string = false;
                }
                continue;
            }
            match ch {
                '"' => in_string = true,
                ch if ch == open => depth += 1,
                ch if ch == close => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(index);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// Drops Nickel comment lines and trailing comments from a source fragment.
    fn strip_nickel_comments(text: &str) -> String {
        let mut result = String::new();
        for line in text.lines() {
            if line.trim_start().starts_with('#') {
                continue;
            }
            let code = match line.find('#') {
                Some(index) => &line[..index],
                None => line,
            };
            result.push_str(code);
            result.push('\n');
        }
        result
    }

    /// Splits text into identifier-shaped tokens.
    fn identifier_tokens(text: &str) -> Vec<String> {
        text.split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            .filter(|token| !token.is_empty())
            .map(str::to_string)
            .collect()
    }

    /// The hand list is the readable schema, but the contract is the source of
    /// truth: a field added to `v15.ncl` fails this guard instead of silently
    /// escaping the coverage test.
    #[test]
    fn schema_field_list_matches_the_v15_contract() {
        let listed: BTreeSet<String> =
            MEDIAPM_DOCUMENT_SCHEMA_FIELDS.iter().map(|field| (*field).to_string()).collect();
        assert_eq!(
            listed,
            v15_document_field_paths(),
            "the hand list and the V15 document contract must declare the same surface"
        );
    }

    /// The explicit form writes every schema field except the documented
    /// exceptions, and each exception is a real schema field with a reason.
    #[test]
    fn explicit_document_covers_every_schema_field_except_documented_exceptions() {
        let explicit = explicit_document(&MediaPmDocument::default(), Path::new("/workspace"))
            .expect("the explicit document is spellable");
        let value = serde_json::to_value(&explicit).expect("the explicit document serializes");

        let mut emitted = BTreeSet::new();
        for (key, entry) in value.as_object().expect("the document is an object") {
            if key == "runtime" || key == "auth" {
                collect_leaf_paths(entry, key, &mut emitted);
            } else {
                emitted.insert(key.clone());
            }
        }

        let exceptions: BTreeSet<String> = MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS
            .iter()
            .map(|exception| exception.field.to_string())
            .collect();
        let schema: BTreeSet<String> =
            MEDIAPM_DOCUMENT_SCHEMA_FIELDS.iter().map(|field| (*field).to_string()).collect();

        let uncovered: Vec<&String> =
            schema.difference(&emitted).filter(|field| !exceptions.contains(*field)).collect();
        assert!(
            uncovered.is_empty(),
            "schema fields missing from the explicit document: {uncovered:?}"
        );

        let emitted_by_exception: Vec<&String> = exceptions.intersection(&emitted).collect();
        assert!(
            emitted_by_exception.is_empty(),
            "fields listed as exceptions but still emitted: {emitted_by_exception:?}"
        );

        let undocumented: Vec<&String> = emitted.difference(&schema).collect();
        assert!(
            undocumented.is_empty(),
            "emitted fields absent from the schema list: {undocumented:?}"
        );

        for exception in MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS {
            assert!(
                !exception.reason.trim().is_empty(),
                "exception '{}' needs an owner justification",
                exception.field
            );
            assert!(
                schema.contains(exception.field),
                "exception '{}' is not a schema field",
                exception.field
            );
        }
    }

    /// The generated default spells the documented layout relative to the
    /// config directory, including the dynamically resolved step-output and
    /// auth defaults.
    #[test]
    fn explicit_document_spells_the_default_layout_relative_to_the_config_dir() {
        let config_dir = Path::new("/workspace/mediapm");
        let explicit = explicit_document(&MediaPmDocument::default(), config_dir)
            .expect("the explicit document is spellable");
        let paths = &explicit.runtime.paths;

        assert_eq!(paths.mediapm_dir.as_deref(), Some(".mediapm"));
        assert_eq!(paths.hierarchy_root_dir.as_deref(), Some("."));
        assert_eq!(paths.mediapm_state_config.as_deref(), Some(".mediapm/state.json"));
        assert_eq!(paths.conductor_config.as_deref(), Some("mediapm.conductor.ncl"));
        assert_eq!(
            paths.conductor_generated_config.as_deref(),
            Some("mediapm.conductor.generated.ncl")
        );
        assert_eq!(paths.conductor_state_config.as_deref(), Some(".mediapm/state.conductor.json"));
        assert_eq!(paths.conductor_schema_dir.as_deref(), Some(".mediapm/config/conductor"));
        assert_eq!(paths.mediapm_schema_dir.as_deref(), Some(".mediapm/config/mediapm"));
        assert_eq!(paths.env_file.as_deref(), Some(".mediapm/.env"));
        assert_eq!(paths.env_generated_file.as_deref(), Some(".mediapm/.env.generated"));
        assert_eq!(
            paths.step_outputs.as_deref(),
            Some(".mediapm/outputs"),
            "an omitted step-outputs root defaults under the mediapm dir"
        );
        assert_eq!(
            explicit.auth.file.as_deref(),
            Some(".mediapm/auth.json"),
            "the auth file default follows the effective mediapm dir"
        );
    }

    /// A stated path survives resolution, and the defaults that hang off it
    /// follow it instead of the root layout.
    #[test]
    fn explicit_document_computes_dynamic_defaults_from_the_stated_layout() {
        let mut document = MediaPmDocument::default();
        document.runtime.paths.mediapm_dir = Some("custom-runtime".to_string());
        let explicit = explicit_document(&document, Path::new("/workspace"))
            .expect("the explicit document is spellable");

        let paths = &explicit.runtime.paths;
        assert_eq!(paths.mediapm_dir.as_deref(), Some("custom-runtime"));
        assert_eq!(paths.mediapm_state_config.as_deref(), Some("custom-runtime/state.json"));
        assert_eq!(paths.env_file.as_deref(), Some("custom-runtime/.env"));
        assert_eq!(paths.step_outputs.as_deref(), Some("custom-runtime/outputs"));
        assert_eq!(explicit.auth.file.as_deref(), Some("custom-runtime/auth.json"));
        assert_eq!(
            paths.conductor_config.as_deref(),
            Some("mediapm.conductor.ncl"),
            "a path stated independently keeps its own value"
        );
    }

    /// A stated relative step-outputs root is anchored on the outermost
    /// conductor config directory, exactly as the runtime resolves it, not on
    /// mediapm's document directory.
    #[test]
    fn explicit_document_anchors_step_outputs_on_the_conductor_config_dir() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let config_dir = tmp.path().join("workspace");
        std::fs::create_dir_all(&config_dir).expect("create config dir");
        let conductor_dir = tmp.path().join("conductor-config");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor config dir");
        let conductor_document = conductor_dir.join("mediapm.conductor.ncl");
        std::fs::write(&conductor_document, "{ version = 12 }")
            .expect("write the conductor document");

        let mut document = MediaPmDocument::default();
        document.runtime.paths.conductor_config =
            Some(conductor_document.to_string_lossy().into_owned());
        document.runtime.paths.step_outputs = Some("custom/outputs".to_string());

        let explicit =
            explicit_document(&document, &config_dir).expect("the explicit document is spellable");

        assert_eq!(
            explicit.runtime.paths.step_outputs.as_deref(),
            Some("custom/outputs"),
            "the stated path is spelled relative to the conductor config dir it resolves against"
        );
    }

    /// An omitted step-outputs root is still propagated when the conductor config
    /// is overridden to an absent path: the default `<runtime_root>/outputs` is
    /// spelled relative to the conductor config's base dir, not dropped and not
    /// anchored to the generated-doc dir.
    #[test]
    fn explicit_document_propagates_omitted_step_outputs_when_conductor_config_is_absent() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let config_dir = tmp.path().join("workspace");
        std::fs::create_dir_all(&config_dir).expect("create config dir");
        // The conductor config path is overridden but intentionally absent (no
        // parent, no file) — the edge named by the plan.
        let conductor_document = config_dir.join("nope/conductor/mediapm.conductor.ncl");
        assert!(
            !conductor_document.exists(),
            "precondition: the overridden conductor config must be absent"
        );

        let mut document = MediaPmDocument::default();
        document.runtime.paths.conductor_config =
            Some(conductor_document.to_string_lossy().into_owned());
        document.runtime.paths.step_outputs = None;

        let explicit =
            explicit_document(&document, &config_dir).expect("the explicit document is spellable");

        assert_eq!(
            explicit.runtime.paths.step_outputs.as_deref(),
            Some("../../.mediapm/outputs"),
            "an omitted step_outputs must resolve to <runtime_root>/outputs spelled relative to \
             the absent overridden conductor config dir, not as an absolute path"
        );
    }

    /// A path the text document cannot spell is refused, never written
    /// lossily.
    #[cfg(unix)]
    #[test]
    fn document_path_string_refuses_a_non_utf8_path() {
        use std::os::unix::ffi::OsStringExt;

        let path = PathBuf::from(std::ffi::OsString::from_vec(vec![b'/', b'a', 0xff]));
        let error = super::document_path_string(&path, Path::new("/a"))
            .expect_err("a non-UTF-8 path must be refused");
        assert!(
            matches!(error, crate::error::MediaPmError::Workflow(_)),
            "the refusal names the unspellable path, got {error}"
        );
    }
}
