//! Nickel schema registry for persisted `mediapm.ncl` documents.
//!
//! ## Where the version ladder lives
//!
//! The migration ladder for `mediapm.ncl` is **Nickel**, not Rust. The
//! versioned contracts are `v1.ncl` through `v<N>.ncl`, where `N` is
//! `mod.ncl`'s `current_version` (21 today); `mod.ncl` is the registry that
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
//! - [`resolve_strategy_order`] — read direction for the one
//!   knob a caller needs without resolving the whole storage model.
//! - [`resolve_sanitize_paths`] — read direction for the one sanitization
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
use std::path::Path;

use serde_json::Value;

use crate::error::MediaPmError;

pub use document::MediaPmDocument;
pub use v_latest::MediaRuntimeStorageLatest;

use super::{MediaRuntimeStorage, RuntimeBasePaths, defaults};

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
/// The `v15.ncl` contract, which owns the migration up from `v14` and down
/// from `v16`.
pub(crate) const V15_NCL_SOURCE: &str = include_str!("v15.ncl");
/// The `v16.ncl` contract, which owns the migration up from `v15` and down
/// from `v17`.
pub(crate) const V16_NCL_SOURCE: &str = include_str!("v16.ncl");
/// The `v17.ncl` contract, which owns the migrations up from `v16` and down
/// from `v18`.
pub(crate) const V17_NCL_SOURCE: &str = include_str!("v17.ncl");
/// The `v18.ncl` contract, which owns the migrations up from `v17` and down
/// from `v19`.
pub(crate) const V18_NCL_SOURCE: &str = include_str!("v18.ncl");
/// The `v19.ncl` contract, which owns the migrations up from `v18` and down
/// from `v20`.
pub(crate) const V19_NCL_SOURCE: &str = include_str!("v19.ncl");
/// The `v20.ncl` contract, which owns the migrations up from `v19` and down
/// from `v21`.
pub(crate) const V20_NCL_SOURCE: &str = include_str!("v20.ncl");
/// The `v21.ncl` contract, the active version, which owns the migration up
/// from `v20`.
pub(crate) const V21_NCL_SOURCE: &str = include_str!("v21.ncl");

/// Every contract source above, under the relative path used by scratch
/// evaluation and schema export.
///
/// This is what [`export_config_contracts`](crate::export_config_contracts)
/// writes, so the export names no file that the evaluation path does not
/// compile in. The layout is shared by scratch evaluation and export.
pub(crate) const CONTRACT_SOURCES: &[(&str, &str)] = &[
    ("config/mod.ncl", MOD_NCL_SOURCE),
    ("config/v1.ncl", V1_NCL_SOURCE),
    ("config/v2.ncl", V2_NCL_SOURCE),
    ("config/v3.ncl", V3_NCL_SOURCE),
    ("config/v4.ncl", V4_NCL_SOURCE),
    ("config/v5.ncl", V5_NCL_SOURCE),
    ("config/v6.ncl", V6_NCL_SOURCE),
    ("config/v7.ncl", V7_NCL_SOURCE),
    ("config/v8.ncl", V8_NCL_SOURCE),
    ("config/v9.ncl", V9_NCL_SOURCE),
    ("config/v10.ncl", V10_NCL_SOURCE),
    ("config/v11.ncl", V11_NCL_SOURCE),
    ("config/v12.ncl", V12_NCL_SOURCE),
    ("config/v13.ncl", V13_NCL_SOURCE),
    ("config/v14.ncl", V14_NCL_SOURCE),
    ("config/v15.ncl", V15_NCL_SOURCE),
    ("config/v16.ncl", V16_NCL_SOURCE),
    ("config/v17.ncl", V17_NCL_SOURCE),
    ("config/v18.ncl", V18_NCL_SOURCE),
    ("config/v19.ncl", V19_NCL_SOURCE),
    ("config/v20.ncl", V20_NCL_SOURCE),
    ("config/v21.ncl", V21_NCL_SOURCE),
];

/// Resolves a boundary runtime-storage value into the option-free model.
///
/// This is the read-direction boundary entry point. Its parameter is named
/// here, inside `versions/`, precisely so a caller outside never has to name
/// it: the usual source of a boundary value is
/// [`MediaPmDocument::runtime`](document::MediaPmDocument::runtime), which the
/// caller reaches as a field of a type it may name.
///
/// Unset boundary paths resolve to the effective default path and keep
/// their default origin, so callers can tell an explicit override apart from
/// the derived default.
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
///     versions::resolve_runtime_storage(&document.runtime_value(), &base);
/// assert!(resolved.paths.mediapm_dir.is_default());
/// assert_eq!(resolved.paths.mediapm_dir.value().as_path(), base.mediapm_dir.as_path());
/// # Ok(())
/// # }
/// ```
#[must_use]
pub fn resolve_runtime_storage(
    latest: &MediaRuntimeStorageLatest,
    base: &RuntimeBasePaths,
) -> MediaRuntimeStorage {
    v_latest::resolve_runtime_storage(latest, base)
}

/// Resolves the `auth` block into the option-free model.
///
/// This is the read-direction boundary entry point for auth settings.
#[must_use]
pub fn resolve_auth_config(
    latest: &MediaRuntimeStorageLatest,
    base: &RuntimeBasePaths,
) -> super::AuthConfig {
    let raw_path_overrides = v_latest::path_overrides_from_raw(&latest.paths_value());
    let layout = crate::paths::MediaPmPaths::from_root(&base.workspace_root)
        .with_overrides(&raw_path_overrides);
    v_latest::resolve_auth_config(latest, layout.auth_file)
}

/// Resolves the materialization strategy order a document asks for.
///
/// Unset means [`defaults::default_strategy_order`].
#[must_use]
pub fn resolve_strategy_order(
    latest: &MediaRuntimeStorageLatest,
) -> Vec<super::MaterializationMethod> {
    v_latest::resolved_strategy_order(&latest.mediapm_value().materialization)
}

/// Resolves the global path-sanitization policy a document asks for.
///
/// Unset means [`defaults::default_sanitize_paths`] (`"default"` = built-in map).
#[must_use]
pub fn resolve_sanitize_paths(latest: &MediaRuntimeStorageLatest) -> super::SanitizePathsConfig {
    latest
        .mediapm_value()
        .materialization
        .sanitize_paths
        .clone()
        .resolve(defaults::default_sanitize_paths)
        .into_value()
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

    /// Value for `paths.mediapm_state_config_file`.
    ///
    /// `None` writes the spelled-out default (`.mediapm/state.json`).
    /// `Some(path)` writes that path explicitly.
    pub mediapm_state_config: Option<String>,

    /// Value for `lifecycle.instance_ttl_seconds`.
    ///
    /// The spelled-out default is the one-day
    /// [`DEFAULT_INSTANCE_TTL_SECONDS`](crate::config::defaults::DEFAULT_INSTANCE_TTL_SECONDS).
    pub instance_ttl_seconds: Option<u64>,

    /// Value for `materialization.sanitize_paths`.
    ///
    /// Unset leaves the default (`"default"`) in effect.
    pub sanitize_paths: Option<super::SanitizePathsConfig>,

    /// Value for `environment.platform_inherited_env_vars`.
    ///
    /// The spelled-out default is unset, which leaves the host's own
    /// environment in charge. A caller that wants the document to record an
    /// explicit platform map supplies one here.
    pub platform_inherited_env_vars: Option<mediapm_conductor::config::PlatformInheritedEnvVars>,
}

/// The standard workspace-relative runtime layout, spelled out in full.
mod spelled_path_layout {
    pub(super) const PATHS: [(&str, &str); 17] = [
        ("cas_store_dir", ".mediapm/store"),
        ("conductor_cache_dir", ".mediapm/cache"),
        ("conductor_config_file", "mediapm.conductor.ncl"),
        ("conductor_env_example_file", ".mediapm/.env.example"),
        ("conductor_env_file", ".mediapm/.env"),
        ("conductor_gitignore_file", ".mediapm/.gitignore"),
        ("conductor_provisioned_tools_dir", ".mediapm/tools"),
        ("conductor_schemas_dir", ".mediapm/schemas/conductor"),
        ("conductor_state_config_file", ".mediapm/state.conductor.json"),
        ("conductor_step_outputs_dir", ".mediapm/outputs"),
        ("mediapm_cache_dir", ".mediapm/cache"),
        ("mediapm_dir", ".mediapm"),
        ("mediapm_env_generated_file", ".mediapm/.env.generated"),
        ("mediapm_generated_conductor_config_file", "mediapm.conductor.generated.ncl"),
        ("mediapm_hierarchy_root_dir", "."),
        ("mediapm_schemas_dir", ".mediapm/schemas/mediapm"),
        ("mediapm_state_config_file", ".mediapm/state.json"),
    ];
}

fn spelled_path(knob: &str) -> String {
    spelled_path_layout::PATHS.iter().find(|(name, _)| *name == knob).map_or_else(
        || panic!("`{knob}` is not a spelled-out runtime path knob"),
        |(_, value)| (*value).to_string(),
    )
}

/// Builds a fully spelled-out runtime-storage boundary value for the active
/// schema version.
#[must_use]
pub fn runtime_boundary(deviations: RuntimeBoundaryDeviations) -> MediaRuntimeStorageLatest {
    use super::defaults;
    let RuntimeBoundaryDeviations {
        hierarchy_root_dir,
        mediapm_state_config,
        instance_ttl_seconds,
        sanitize_paths,
        platform_inherited_env_vars,
    } = deviations;

    let mut conductor = mediapm_conductor::config::RuntimeConductorConfig::default();
    if let Some(seconds) = instance_ttl_seconds {
        conductor.instance_ttl_seconds = mediapm_utils::Value::Resolved::Explicit(seconds);
    }
    if let Some(vars) = platform_inherited_env_vars {
        conductor.environment.platform_inherited_env_vars =
            mediapm_utils::Value::Resolved::Explicit(vars);
    }

    MediaRuntimeStorageLatest {
        cas: mediapm_utils::Value::Raw::Stated(
            mediapm_conductor::config::RuntimeCasConfig::default(),
        ),
        conductor: mediapm_utils::Value::Raw::Stated(conductor),
        mediapm: mediapm_utils::Value::Raw::Stated(v_latest::RuntimeMediapmConfigLatest {
            auth: v_latest::RuntimeMediapmAuthConfigLatest {
                cache_ttl_seconds: mediapm_utils::Value::Raw::Stated(
                    defaults::default_auth_cache_ttl_seconds(),
                ),
                refresh_expired_login: mediapm_utils::Value::Raw::Stated(
                    defaults::default_auth_refresh_expired_login(),
                ),
            },
            materialization: v_latest::RuntimeMaterializationConfigLatest {
                strategy_order: mediapm_utils::Value::Raw::Stated(
                    defaults::default_strategy_order(),
                ),
                sanitize_paths: mediapm_utils::Value::Raw::Stated(
                    sanitize_paths.unwrap_or_else(defaults::default_sanitize_paths),
                ),
            },
            metadata_cache_ttl_seconds: mediapm_utils::Value::Raw::Stated(
                defaults::default_mediapm_metadata_cache_ttl_seconds(),
            ),
        }),
        paths: mediapm_utils::Value::Raw::Stated(v_latest::RuntimePathsConfigLatest {
            cas_store_dir: mediapm_utils::Value::Raw::Stated(spelled_path("cas_store_dir")),
            conductor_cache_dir: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_cache_dir",
            )),
            conductor_config_file: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_config_file",
            )),
            conductor_env_example_file: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_env_example_file",
            )),
            conductor_env_file: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_env_file",
            )),
            conductor_gitignore_file: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_gitignore_file",
            )),
            conductor_provisioned_tools_dir: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_provisioned_tools_dir",
            )),
            conductor_schemas_dir: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_schemas_dir",
            )),
            conductor_state_config_file: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_state_config_file",
            )),
            conductor_step_outputs_dir: mediapm_utils::Value::Raw::Stated(spelled_path(
                "conductor_step_outputs_dir",
            )),
            mediapm_auth_file: mediapm_utils::Value::Raw::Stated(".mediapm/auth.json".to_string()),
            mediapm_cache_dir: mediapm_utils::Value::Raw::Stated(spelled_path("mediapm_cache_dir")),
            mediapm_dir: mediapm_utils::Value::Raw::Stated(spelled_path("mediapm_dir")),
            mediapm_env_generated_file: mediapm_utils::Value::Raw::Stated(spelled_path(
                "mediapm_env_generated_file",
            )),
            mediapm_generated_conductor_config_file: mediapm_utils::Value::Raw::Stated(
                spelled_path("mediapm_generated_conductor_config_file"),
            ),
            mediapm_hierarchy_root_dir: mediapm_utils::Value::Raw::Stated(
                hierarchy_root_dir.unwrap_or_else(|| spelled_path("mediapm_hierarchy_root_dir")),
            ),
            mediapm_schemas_dir: mediapm_utils::Value::Raw::Stated(spelled_path(
                "mediapm_schemas_dir",
            )),
            mediapm_state_config_file: mediapm_utils::Value::Raw::Stated(
                mediapm_state_config.unwrap_or_else(|| spelled_path("mediapm_state_config_file")),
            ),
        }),
        tools: BTreeMap::new(),
    }
}

pub struct ExplicitFieldException {
    pub field: &'static str,
    pub reason: &'static str,
}

pub const MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] = &[];

pub const CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] =
    &[ExplicitFieldException {
        field: "*",
        reason: "user-owned intent: a missing file is generated as the minimal schema-valid \
                 document, because an all-explicit user footing would outrank the generated \
                 document in the ranked merge for values the user never chose",
    }];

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

/// Materializes one document into its fully explicit, schema-complete form.
///
/// The result carries every effective value, including defaults, so it can be
/// written back as a self-contained config document.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when a resolved path cannot be spelled as
/// UTF-8 in the config document.
pub fn explicit_document(
    document: &MediaPmDocument,
    config_dir: &Path,
) -> Result<MediaPmDocument, MediaPmError> {
    let base = RuntimeBasePaths {
        workspace_root: config_dir.to_path_buf(),
        mediapm_dir: config_dir.join(".mediapm"),
    };
    let runtime_value = document.runtime_value();
    let resolved = resolve_runtime_storage(&runtime_value, &base);
    let paths = explicit_runtime_paths(&resolved, config_dir)?;

    let mut cas = resolved.cas.clone();
    cas.verify_on_read = mediapm_utils::Value::Resolved::Explicit(
        cas.verify_on_read.into_value().explicitized(),
    );
    let mut conductor = resolved.conductor.clone();
    let vars = conductor.environment.platform_inherited_env_vars.clone().into_value();
    conductor.environment.platform_inherited_env_vars = mediapm_utils::Value::Resolved::Explicit(
        mediapm_conductor::config::PlatformInheritedEnvVars {
            windows: mediapm_utils::Value::Resolved::Explicit(vars.windows.into_value()),
            linux: mediapm_utils::Value::Resolved::Explicit(vars.linux.into_value()),
            macos: mediapm_utils::Value::Resolved::Explicit(vars.macos.into_value()),
        },
    );

    let runtime = MediaRuntimeStorageLatest {
        cas: mediapm_utils::Value::Raw::Stated(cas),
        conductor: mediapm_utils::Value::Raw::Stated(conductor),
        mediapm: mediapm_utils::Value::Raw::Stated(v_latest::RuntimeMediapmConfigLatest {
            auth: v_latest::RuntimeMediapmAuthConfigLatest {
                cache_ttl_seconds: mediapm_utils::Value::Raw::Stated(
                    *resolved.auth.cache_ttl_seconds.value(),
                ),
                refresh_expired_login: mediapm_utils::Value::Raw::Stated(
                    *resolved.auth.refresh_expired_login.value(),
                ),
            },
            materialization: v_latest::RuntimeMaterializationConfigLatest {
                strategy_order: mediapm_utils::Value::Raw::Stated(
                    resolved.materialization.strategy_order.value().clone(),
                ),
                sanitize_paths: mediapm_utils::Value::Raw::Stated(
                    resolved.materialization.sanitize_paths.value().clone(),
                ),
            },
            metadata_cache_ttl_seconds: mediapm_utils::Value::Raw::Stated(
                *resolved.mediapm.metadata_cache_ttl_seconds.value(),
            ),
        }),
        paths: mediapm_utils::Value::Raw::Stated(paths),
        tools: BTreeMap::new(),
    };

    Ok(MediaPmDocument {
        version: document.version,
        media: match &document.media {
            mediapm_utils::Value::Raw::Missing => {
                mediapm_utils::Value::Raw::Stated(BTreeMap::new())
            }
            mediapm_utils::Value::Raw::Stated(v) => mediapm_utils::Value::Raw::Stated(v.clone()),
        },
        hierarchy: match &document.hierarchy {
            mediapm_utils::Value::Raw::Missing => mediapm_utils::Value::Raw::Stated(Vec::new()),
            mediapm_utils::Value::Raw::Stated(v) => mediapm_utils::Value::Raw::Stated(v.clone()),
        },
        tools: match &document.tools {
            mediapm_utils::Value::Raw::Missing => {
                mediapm_utils::Value::Raw::Stated(BTreeMap::new())
            }
            mediapm_utils::Value::Raw::Stated(v) => mediapm_utils::Value::Raw::Stated(v.clone()),
        },
        runtime: mediapm_utils::Value::Raw::Stated(runtime),
        state: None,
    })
}

fn explicit_runtime_paths(
    resolved: &MediaRuntimeStorage,
    config_dir: &Path,
) -> Result<v_latest::RuntimePathsConfigLatest, MediaPmError> {
    Ok(v_latest::RuntimePathsConfigLatest {
        cas_store_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.cas_store_dir.value(),
            config_dir,
        )?),
        conductor_cache_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_cache_dir.value(),
            config_dir,
        )?),
        conductor_config_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_config_file.value(),
            config_dir,
        )?),
        conductor_env_example_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_env_example_file.value(),
            config_dir,
        )?),
        conductor_env_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_env_file.value(),
            config_dir,
        )?),
        conductor_gitignore_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_gitignore_file.value(),
            config_dir,
        )?),
        conductor_provisioned_tools_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_provisioned_tools_dir.value(),
            config_dir,
        )?),
        conductor_schemas_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_schemas_dir.value(),
            config_dir,
        )?),
        conductor_state_config_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_state_config_file.value(),
            config_dir,
        )?),
        conductor_step_outputs_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.conductor_step_outputs_dir.value(),
            config_dir,
        )?),
        mediapm_auth_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.auth.file.value(),
            config_dir,
        )?),
        mediapm_cache_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.mediapm_cache_dir.value(),
            config_dir,
        )?),
        mediapm_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.mediapm_dir.value(),
            config_dir,
        )?),
        mediapm_env_generated_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.mediapm_env_generated_file.value(),
            config_dir,
        )?),
        mediapm_generated_conductor_config_file: mediapm_utils::Value::Raw::Stated(
            document_path_string(
                resolved.paths.mediapm_generated_conductor_config_file.value(),
                config_dir,
            )?,
        ),
        mediapm_hierarchy_root_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.mediapm_hierarchy_root_dir.value(),
            config_dir,
        )?),
        mediapm_schemas_dir: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.mediapm_schemas_dir.value(),
            config_dir,
        )?),
        mediapm_state_config_file: mediapm_utils::Value::Raw::Stated(document_path_string(
            resolved.paths.mediapm_state_config_file.value(),
            config_dir,
        )?),
    })
}

/// Spells one path for a config document, relative to the document's own
/// directory when the two share a root.
///
/// A relative spelling keeps the document portable across hosts; a path that
/// shares no root with the config directory is written absolute, which the
/// schema accepts. When the paths are equal the relative spelling is empty, so
/// the function returns `.`.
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

/// Writes the full contract source tree and a `document | v{version}.<contract_name>`
/// wrapper into a fresh temp workspace, then evaluates the wrapper against the
/// embedded versioned contract, returning the validated JSON value.
///
/// Contract failures surface as `MediaPmError::Workflow`.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the temp workspace cannot be written or the
/// wrapper cannot be evaluated.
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
    for (name, content) in CONTRACT_SOURCES {
        let path = dir.path().join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| MediaPmError::Io {
                operation: format!("create contract dir for {name}"),
                path: parent.to_path_buf(),
                source: err,
            })?;
        }
        std::fs::write(&path, content).map_err(|err| MediaPmError::Io {
            operation: format!("write embedded {name}"),
            path,
            source: err,
        })?;
    }
    let input_path = dir.path().join("document_input.ncl");
    std::fs::write(&input_path, source).map_err(|err| MediaPmError::Io {
        operation: "write document input".to_string(),
        path: input_path.clone(),
        source: err,
    })?;
    let wrapper_path = dir.path().join("apply_contract.ncl");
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
            "let {version} = import \"config/{version}.ncl\" in\n\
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

/// Applies one V15 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v15_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v15", contract_name, source)
}

/// Validates one V15 mediapm document source against the embedded `v15.ncl`
/// `MediaPmDocumentV15` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v15_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v15_contract("validate_document_v15", source)
}

/// Applies one V16 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v16_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v16", contract_name, source)
}

/// Validates one V16 mediapm document source against the embedded `v16.ncl`
/// `MediaPmDocumentV16` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v16_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v16_contract("validate_document_v16", source)
}

/// Applies one V17 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v17_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v17", contract_name, source)
}

/// Validates one V17 mediapm document source against the embedded `v17.ncl`
/// `MediaPmDocumentV17` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v17_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v17_contract("validate_document_v17", source)
}

/// Applies one V18 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v18_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v18", contract_name, source)
}

/// Validates one V18 mediapm document source against the `v18.ncl` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v18_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v18_contract("validate_document_v18", source)
}

/// Applies one V19 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v19_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v19", contract_name, source)
}

/// Validates one V19 mediapm document source against the `v19.ncl` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v19_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v19_contract("validate_document_v19", source)
}

/// Applies one V20 schema contract to a document source.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn apply_v20_contract(contract_name: &str, source: &str) -> Result<Value, MediaPmError> {
    apply_version_contract("v20", contract_name, source)
}

/// Validates one V20 mediapm document source against the active `v20.ncl` contract.
///
/// # Errors
///
/// Returns [`MediaPmError`] when the document source fails contract
/// validation or cannot be evaluated.
pub fn validate_v20_document(source: &str) -> Result<Value, MediaPmError> {
    apply_v20_contract("validate_document_v20", source)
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
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| MediaPmError::Io {
                operation: format!("create contract dir for {name}"),
                path: parent.to_path_buf(),
                source: err,
            })?;
        }
        std::fs::write(&path, source).map_err(|err| MediaPmError::Io {
            operation: format!("write embedded {name}"),
            path,
            source: err,
        })?;
    }
    let wrapper_path = dir.path().join("evaluate_expr.ncl");
    std::fs::write(&wrapper_path, format!("let shared = import \"config/mod.ncl\" in\n{expr}\n"))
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

    use super::v_latest::{MediaRuntimeStorageLatest, RuntimePathsConfigLatest};
    use super::{
        MEDIAPM_DOCUMENT_EXPLICIT_EXCEPTIONS, RuntimeBoundaryDeviations, V21_NCL_SOURCE,
        apply_v11_contract, apply_v12_contract, apply_v13_contract, evaluate_mod_ncl_expression,
        explicit_document, resolve_runtime_storage, resolve_strategy_order, runtime_boundary,
        spelled_path, validate_v9_document, validate_v12_document, validate_v14_document,
    };
    use crate::config::{MediaPmDocument, RuntimeBasePaths};
    use crate::paths::MediaPmPaths;

    /// Verifies an unset boundary path resolves to an empty `PathBuf` rather
    /// than a fabricated one.
    ///
    /// The override machinery reads an empty path as "no override" so the
    /// `MediaPmPaths` defaults win. Populating a default here instead would
    /// silently redirect saves to a different path than the one `MediaPmPaths`
    /// exposes for reads.
    #[test]
    fn resolve_runtime_storage_resolves_unset_paths_to_effective_defaults() {
        let boundary = runtime_boundary(RuntimeBoundaryDeviations::default());
        let resolved = resolve_runtime_storage(
            &MediaRuntimeStorageLatest {
                paths: mediapm_utils::Value::Raw::Stated(RuntimePathsConfigLatest::default()),
                ..boundary
            },
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        for (name, path) in [
            ("mediapm_dir", &resolved.paths.mediapm_dir),
            ("mediapm_hierarchy_root_dir", &resolved.paths.mediapm_hierarchy_root_dir),
            ("mediapm_state_config_file", &resolved.paths.mediapm_state_config_file),
            ("conductor_config_file", &resolved.paths.conductor_config_file),
            (
                "mediapm_generated_conductor_config_file",
                &resolved.paths.mediapm_generated_conductor_config_file,
            ),
            ("conductor_state_config_file", &resolved.paths.conductor_state_config_file),
            ("conductor_schemas_dir", &resolved.paths.conductor_schemas_dir),
            ("mediapm_schemas_dir", &resolved.paths.mediapm_schemas_dir),
            ("conductor_env_file", &resolved.paths.conductor_env_file),
            ("mediapm_env_generated_file", &resolved.paths.mediapm_env_generated_file),
            ("conductor_step_outputs_dir", &resolved.paths.conductor_step_outputs_dir),
        ] {
            assert!(path.is_default(), "{name} must be defaulted when unset");
            assert!(!path.value().as_os_str().is_empty(), "{name} default must not be empty");
        }
        assert!(resolved.auth.file.is_default(), "unset auth file must be defaulted");
        assert_eq!(resolved.auth.file.value(), &PathBuf::from("/w/.mediapm/auth.json"));
        assert_eq!(resolved.paths.mediapm_dir.value(), &PathBuf::from("/w/.mediapm"));
        assert_eq!(resolved.paths.mediapm_hierarchy_root_dir.value(), &PathBuf::from("/w"));
        assert_eq!(
            resolved.paths.conductor_step_outputs_dir.value(),
            &PathBuf::from("/w/.mediapm/outputs")
        );
    }

    /// Verifies a stated conductor path group resolves into the flattened
    /// conductor half instead of being dropped.
    #[test]
    fn resolve_runtime_storage_keeps_a_stated_step_outputs_path() {
        let boundary = MediaRuntimeStorageLatest {
            paths: mediapm_utils::Value::Raw::Stated(RuntimePathsConfigLatest {
                conductor_step_outputs_dir: mediapm_utils::Value::Raw::Stated("/out".to_string()),
                ..RuntimePathsConfigLatest::default()
            }),
            ..runtime_boundary(RuntimeBoundaryDeviations::default())
        };
        let resolved = resolve_runtime_storage(
            &boundary,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );
        assert_eq!(
            resolved.paths.conductor_step_outputs_dir,
            mediapm_utils::Value::Resolved::Explicit(PathBuf::from("/out"))
        );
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
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            *resolved.materialization.sanitize_paths.value(),
            crate::config::SanitizePathsConfig::default()
        );
        assert_eq!(
            resolved.materialization.strategy_order.value(),
            &crate::config::defaults::default_strategy_order()
        );
        assert_eq!(
            resolved.cas.verify_on_read,
            mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::config::VerifyOnReadConfig::default()
            )
        );
        assert_eq!(
            resolved.cas.reconstructed_cache_ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::defaults::DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS
            )
        );
        assert_eq!(
            resolved.conductor.instance_ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                crate::config::defaults::default_instance_ttl_seconds()
            )
        );
        assert_eq!(
            resolved.conductor.maintenance_interval_seconds,
            mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::defaults::default_conductor_maintenance_interval_seconds()
            )
        );
        assert_eq!(
            resolved.conductor.provisioned_tools.ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                crate::config::defaults::default_provisioned_tool_ttl_seconds()
            )
        );
        assert_eq!(
            resolved.conductor.step_outputs.enabled,
            mediapm_utils::Value::Resolved::Default(
                crate::config::defaults::default_step_outputs_enabled()
            )
        );
        assert_eq!(
            resolved.conductor.step_outputs.retention_seconds,
            mediapm_utils::Value::Resolved::Default(
                crate::config::defaults::default_step_output_retention_seconds()
            )
        );
        assert_eq!(
            *resolved.auth.refresh_expired_login.value(),
            crate::config::defaults::default_auth_refresh_expired_login()
        );
        assert_eq!(
            *resolved.auth.cache_ttl_seconds.value(),
            crate::config::defaults::default_auth_cache_ttl_seconds()
        );
        assert_eq!(
            resolved.auth.file.value(),
            &std::path::PathBuf::from("/w/.mediapm/auth.json"),
            "the spelled-out default auth file path must resolve"
        );
        assert!(
            resolved.paths.mediapm_dir.is_explicit(),
            "spelled-out paths must survive the round trip into the resolved model as explicit values"
        );
        assert_eq!(resolved.paths.mediapm_dir.value(), &PathBuf::from("/w/.mediapm"));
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
            &document.runtime_value(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            resolved.auth.file,
            mediapm_utils::Value::Resolved::Explicit(PathBuf::from("/state/custom-auth.json"))
        );
    }

    /// Verifies the v9 auth block reaches the resolved config after migration.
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
        assert_eq!(value["runtime"]["paths"]["mediapm_auth_file"], "/state/custom-auth.json");
        assert_eq!(value["runtime"]["mediapm"]["auth"]["refresh_expired_login"], false);
        assert_eq!(value["runtime"]["mediapm"]["auth"]["cache_ttl_seconds"], 3600);

        let document: MediaPmDocument = serde_json::from_value(value)
            .expect("the strict Rust boundary must accept the auth block");
        let resolved = resolve_runtime_storage(
            &document.runtime_value(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            resolved.auth.file,
            mediapm_utils::Value::Resolved::Explicit(PathBuf::from("/state/custom-auth.json"))
        );
        assert_eq!(
            resolved.auth.refresh_expired_login,
            mediapm_utils::Value::Resolved::Explicit(false)
        );
        assert_eq!(resolved.auth.cache_ttl_seconds, mediapm_utils::Value::Resolved::Explicit(3600));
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
        let value = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to shared.current_version ({source})"
        ))
        .expect("v8-shaped document with both auth locations must migrate to the active version");
        let document: MediaPmDocument =
            serde_json::from_value(value).expect("migrated document must deserialize");
        let resolved = resolve_runtime_storage(
            &document.runtime_value(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            resolved.auth.file,
            mediapm_utils::Value::Resolved::Explicit(PathBuf::from("/preferred/auth.json"))
        );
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
            conductor: mediapm_utils::Value::Raw::Stated(
                mediapm_conductor::config::RuntimeConductorConfig {
                    maintenance_interval_seconds: mediapm_utils::Value::Resolved::Explicit(42),
                    ..mediapm_conductor::config::RuntimeConductorConfig::default()
                },
            ),
            ..boundary
        };

        let resolved = resolve_runtime_storage(
            &stated,
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );

        assert_eq!(
            resolved.conductor.maintenance_interval_seconds,
            mediapm_utils::Value::Resolved::Explicit(42),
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
    fn strict_an_empty_strategy_order_is_refused_at_the_boundary() {
        let boundary = serde_json::json!({
            "mediapm": { "materialization": { "strategy_order": [] } }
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
            "mediapm": { "materialization": { "strategy_order": ["copy", "copy"] } }
        });
        let error = serde_json::from_value::<MediaRuntimeStorageLatest>(boundary)
            .expect_err("a repeated method is not a second chance");
        assert!(
            error.to_string().contains("duplicate"),
            "the message has to say the method repeats: {error}"
        );
    }

    /// Verifies a misspelt conductor key is refused at the boundary.
    ///
    /// The conductor group is closed, so a misspelt key must fail at the
    /// boundary rather than decoding as the default.
    #[test]
    fn strict_a_misspelt_conductor_key_is_refused_at_the_boundary() {
        let boundary = serde_json::json!({ "conductor": { "instance_ttl_second": 1 } });
        let error = serde_json::from_value::<MediaRuntimeStorageLatest>(boundary)
            .expect_err("a misspelt conductor key must not decode as the default");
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
    fn resolve_strategy_order_matches_the_resolved_model() {
        let unset = MediaRuntimeStorageLatest::default();
        assert_eq!(
            resolve_strategy_order(&unset),
            crate::config::defaults::default_strategy_order()
        );

        let stated = resolve_runtime_storage(
            &MediaRuntimeStorageLatest {
                mediapm: mediapm_utils::Value::Raw::Stated(
                    super::v_latest::RuntimeMediapmConfigLatest {
                        materialization: super::v_latest::RuntimeMaterializationConfigLatest {
                            strategy_order: mediapm_utils::Value::Raw::Stated(vec![
                                crate::config::MaterializationMethod::Copy,
                            ]),
                            sanitize_paths: mediapm_utils::Value::Raw::Missing,
                        },
                        ..Default::default()
                    },
                ),
                ..MediaRuntimeStorageLatest::default()
            },
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );
        assert_eq!(
            stated.materialization.strategy_order,
            mediapm_utils::Value::Resolved::Explicit(vec![
                crate::config::MaterializationMethod::Copy
            ])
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
            spelled_path("mediapm_hierarchy_root_dir"),
            ".",
            "the workspace root is the spelled-out hierarchy root"
        );
        assert_eq!(spelled_path("conductor_config_file"), "mediapm.conductor.ncl");
        assert_eq!(
            spelled_path("mediapm_generated_conductor_config_file"),
            "mediapm.conductor.generated.ncl"
        );

        for (knob, expected) in [
            ("mediapm_dir", &paths.runtime_root),
            ("mediapm_state_config_file", &paths.mediapm_state_json),
            ("conductor_config_file", &paths.conductor_user_ncl),
            ("mediapm_generated_conductor_config_file", &paths.conductor_generated_ncl),
            ("conductor_state_config_file", &paths.conductor_state_config),
            ("conductor_schemas_dir", &paths.conductor_schemas_dir),
            (
                "mediapm_schemas_dir",
                paths
                    .schema_export_dir
                    .as_ref()
                    .expect("the mediapm contract export is enabled by default"),
            ),
            ("conductor_env_file", &paths.env_file),
            ("mediapm_env_generated_file", &paths.env_generated_file),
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

        let paths = boundary.paths_value();
        assert_eq!(paths.mediapm_dir.as_stated().map(String::as_str), Some(".mediapm"));
        assert_eq!(paths.mediapm_hierarchy_root_dir.as_stated().map(String::as_str), Some("."));
        assert_eq!(
            paths.mediapm_state_config_file.as_stated().map(String::as_str),
            Some(".mediapm/state.json")
        );
        let mediapm = boundary.mediapm_value();
        assert!(mediapm.materialization.strategy_order.is_stated());
        let cas = boundary
            .cas
            .clone()
            .resolve(mediapm_conductor::config::RuntimeCasConfig::default)
            .into_value();
        assert!(cas.verify_on_read.value().sample.value().is_some());
        assert_eq!(
            cas.reconstructed_cache_ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::defaults::DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS
            )
        );
        let conductor = boundary
            .conductor
            .clone()
            .resolve(mediapm_conductor::config::RuntimeConductorConfig::default)
            .into_value();
        assert_eq!(
            conductor.instance_ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::defaults::DEFAULT_INSTANCE_TTL_SECONDS
            )
        );
        assert_eq!(
            conductor.provisioned_tools.ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::defaults::DEFAULT_PROVISIONED_TOOL_TTL_SECONDS
            ),
            "the write direction spells out the provisioned-tool TTL"
        );
        assert!(*conductor.step_outputs.enabled.value());

        assert_eq!(
            conductor.provisioned_tools.payload_staging_strategy,
            mediapm_utils::Value::Resolved::Default(mediapm_conductor::PayloadStaging::InPlace),
            "the staging default is the conductor's `in_place`"
        );
        assert!(
            mediapm.materialization.sanitize_paths.is_stated(),
            "the boundary spells out the default sanitization setting"
        );
    }

    /// Verifies a boundary-built document uses the v18 auth path field and
    /// satisfies the active contract.
    #[test]
    fn parity_boundary_document_omits_unset_auth_file_and_validates_active() {
        let mut document = MediaPmDocument {
            runtime: mediapm_utils::Value::Raw::Stated(runtime_boundary(
                RuntimeBoundaryDeviations::default(),
            )),
            ..MediaPmDocument::default()
        };
        // Keep this test focused on the auth/path surface.
        document.runtime_mut().mediapm_mut().materialization.sanitize_paths =
            mediapm_utils::Value::Raw::Stated(crate::config::SanitizePathsConfig::Custom(
                std::collections::BTreeMap::from([('<', '_')]),
            ));

        let rendered =
            mediapm_utils::nickel::render_document_as_nickel(&document, "mediapm document")
                .expect("render boundary document");
        let source = String::from_utf8(rendered).expect("rendered Nickel source is UTF-8");
        assert!(
            !source.lines().any(|line| line.trim_start().starts_with("auth_file =")),
            "legacy bare auth_file must not be rendered by the v18 boundary:\n{source}"
        );
        assert!(
            source.contains("mediapm_auth_file ="),
            "v18 boundary must spell out mediapm_auth_file:\n{source}"
        );

        let validated =
            evaluate_mod_ncl_expression(&format!("shared.validate_document ({source})"))
                .expect("a boundary-built document must satisfy the active contract");
        assert!(
            validated["runtime"]["paths"].get("auth_file").is_none(),
            "validation must not invent a legacy auth_file key: {validated}"
        );
        assert_eq!(validated["runtime"]["paths"]["mediapm_auth_file"], ".mediapm/auth.json");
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

    /// The boundary spells out every path explicitly, including the state
    /// config path; an explicit value is preserved rather than silently
    /// taking the default.
    #[test]
    fn boundary_spells_out_state_config_path_and_preserves_explicit_override() {
        let default_boundary = runtime_boundary(RuntimeBoundaryDeviations::default());
        let custom = runtime_boundary(RuntimeBoundaryDeviations {
            mediapm_state_config: Some("custom/state.json".to_string()),
            ..Default::default()
        });

        assert_eq!(
            default_boundary
                .paths_value()
                .mediapm_state_config_file
                .as_stated()
                .map(String::as_str),
            Some(".mediapm/state.json"),
            "the default boundary spells out the state config path"
        );
        assert_eq!(
            custom.paths_value().mediapm_state_config_file.as_stated().map(String::as_str),
            Some("custom/state.json"),
            "an explicit state config path is preserved"
        );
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
        let identifiers_obj = identifiers.as_object().expect("identifiers object");
        assert!(
            !identifiers_obj.contains_key("musicbrainz_recording_id"),
            "acoustid/default migration must omit recording_id so the v10 schema default applies: {value}"
        );
        assert_eq!(identifiers["musicbrainz_release_id"], "infer");
        for key in
            ["musicbrainz_release_group_id", "musicbrainz_track_id", "isrc", "discid", "iswc"]
        {
            assert!(
                !identifiers_obj.contains_key(key),
                "acoustid/default migration must omit absent `{key}` so the v10 schema default applies: {value}"
            );
        }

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

        // acoustid mode: absent recording becomes omitted (v10 default applies), others infer, explicit values preserved; auto => infer.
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
        let ids_obj = ids.as_object().expect("identifiers object");
        assert!(
            !ids_obj.contains_key("musicbrainz_recording_id"),
            "acoustid/default migration must omit recording_id so the v10 schema default applies: {value}"
        );
        assert_eq!(ids["musicbrainz_release_id"], "infer");
        assert_eq!(ids["musicbrainz_release_group_id"], "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae");
        for key in ["musicbrainz_track_id", "isrc", "discid", "iswc"] {
            assert!(
                !ids_obj.contains_key(key),
                "acoustid/default migration must omit absent `{key}` so the v10 schema default applies: {value}"
            );
        }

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
        let ids_obj = ids.as_object().expect("identifiers object");
        assert!(
            !ids_obj.contains_key("musicbrainz_recording_id"),
            "defaulted acoustid migration must omit recording_id so the v10 schema default applies: {value}"
        );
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
            value["runtime"]["conductor"].get("step_outputs").is_none()
                || value["runtime"].get("step_output").is_none(),
            "the migration must not invent a policy: {value}"
        );

        let document: MediaPmDocument =
            serde_json::from_value(value).expect("v11 doc must deserialize");
        assert!(
            *document.runtime_value().conductor_value().step_outputs.enabled.value(),
            "absent keeps the default policy"
        );
        let resolved = resolve_runtime_storage(
            &document.runtime_value(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/w/.mediapm".into() },
        );
        assert!(*resolved.conductor.step_outputs.enabled.value());
        assert_eq!(
            resolved.conductor.step_outputs.retention_seconds,
            mediapm_utils::Value::Resolved::Default(Some(
                mediapm_conductor::defaults::DEFAULT_STEP_OUTPUT_RETENTION_SECONDS
            ))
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
            value["runtime"]["conductor"].get("step_outputs").is_none()
                || value["runtime"].get("step_output").is_none(),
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
            r"shared.migrate_to shared.current_version ({ version = 11, runtime = { step_output = { save = false, retention_seconds = null } } })",
        )
        .expect("the v11 policy migrates to the active version");
        let document: MediaPmDocument =
            serde_json::from_value(value).expect("migrated doc must deserialize");
        let policy = document.runtime_value().conductor_value().step_outputs;
        assert!(!*policy.enabled.value());
        assert_eq!(*policy.retention_seconds.value(), None, "null means never expire");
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
        assert_eq!(
            document.hierarchy_list()[0].path_value().components(),
            ["${media.metadata.title}"]
        );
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
        // carried to the active version before deserializing.
        let active = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to shared.current_version (shared.migrate_to 13 ({source}))"
        ))
        .expect("migrate up to the active version");
        let document: MediaPmDocument = serde_json::from_value(active)
            .expect("the active boundary accepts the migrated document");
        let resolved = resolve_runtime_storage(
            &document.runtime_value(),
            &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/m".into() },
        );
        assert_eq!(
            resolved.conductor.instance_ttl_seconds,
            mediapm_utils::Value::Resolved::Explicit(17)
        );
        assert_eq!(
            resolved.conductor.provisioned_tools.ttl_seconds,
            mediapm_utils::Value::Resolved::Default(
                crate::config::defaults::default_provisioned_tool_ttl_seconds()
            ),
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
              strategy_order = ["hardlink"],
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
            sanitize_paths = "inherit",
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

    /// V15 drops the unused profiler knob, and the down migration does not
    /// re-inject it. Presence carries across: a field absent in v15 stays
    /// absent after the down hop, even if the original v14 stated it.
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
        assert!(
            downgraded["runtime"]["environment"].get("profiler_enabled").is_none(),
            "down migration must not re-inject profiler_enabled (presence carries across): {downgraded}"
        );
        assert_eq!(
            downgraded["runtime"]["environment"]["platform_inherited_env_vars"],
            serde_json::json!({ "windows": ["PATH"] }),
            "the down migration keeps the rest of the group"
        );

        // Absence also carries across when the v14 source never stated it.
        let source_without = r#"{
          version = 14,
          runtime = {
            environment = {
              platform_inherited_env_vars = { windows = ["PATH"] },
            },
          },
        }"#;
        let round_tripped = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 14 (shared.migrate_to 15 ({source_without}))"
        ))
        .expect("a v14 document without profiler_enabled migrates round trip");
        assert!(
            round_tripped["runtime"]["environment"].get("profiler_enabled").is_none(),
            "down migration must not inject profiler_enabled when it was never stated: {round_tripped}"
        );
        assert_eq!(
            round_tripped["runtime"]["environment"]["platform_inherited_env_vars"],
            serde_json::json!({ "windows": ["PATH"] }),
            "the round trip keeps the rest of the group"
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

    /// v13<->v14 preserves `verify_on_read` knob presence: an unstated
    /// denominator/stale-timeout stays unstated across the list/object reshape.
    #[test]
    fn v13_v14_round_trip_preserves_verify_on_read_flag_presence() {
        // List stated, but no denominator and no stale_timeout scalars.
        let source = r#"{
          version = 13,
          runtime = {
            verification = {
              verify_on_read = ["always", "sample", "stale"],
            },
          },
        }"#;
        let up = evaluate_mod_ncl_expression(&format!("shared.migrate_to 14 ({source})"))
            .expect("v13 migrates up");
        assert_eq!(up["runtime"]["cas"]["verify_on_read"]["always"], true);
        assert_eq!(up["runtime"]["cas"]["verify_on_read"]["modified"], false);
        // sample/stale are enabled but no knob was stated: keep as booleans.
        assert_eq!(up["runtime"]["cas"]["verify_on_read"]["sample"], true);
        assert_eq!(up["runtime"]["cas"]["verify_on_read"]["stale"], true);

        let down = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 13 (shared.migrate_to 14 ({source}))"
        ))
        .expect("round trip");
        assert_eq!(
            down["runtime"]["verification"]["verify_on_read"],
            serde_json::json!(["always", "sample", "stale"])
        );
        assert!(
            down["runtime"]["verification"].get("verify_on_read_sample_denominator").is_none(),
            "unstated denominator must not be injected: {down}"
        );
        assert!(
            down["runtime"]["verification"].get("verify_on_read_stale_timeout_secs").is_none(),
            "unstated stale timeout must not be injected: {down}"
        );

        // Explicit knobs are preserved.
        let with_knobs = r#"{
          version = 13,
          runtime = {
            verification = {
              verify_on_read = ["sample"],
              verify_on_read_sample_denominator = 7,
            },
          },
        }"#;
        let up_knobs = evaluate_mod_ncl_expression(&format!("shared.migrate_to 14 ({with_knobs})"))
            .expect("v13 migrates up");
        assert_eq!(up_knobs["runtime"]["cas"]["verify_on_read"]["sample"]["denominator"], 7);
        assert_eq!(up_knobs["runtime"]["cas"]["verify_on_read"]["stale"], false);
        let down_knobs = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 13 (shared.migrate_to 14 ({with_knobs}))"
        ))
        .expect("round trip");
        assert_eq!(down_knobs["runtime"]["verification"]["verify_on_read_sample_denominator"], 7);
        assert!(
            down_knobs["runtime"]["verification"]
                .get("verify_on_read_stale_timeout_secs")
                .is_none(),
            "unstated stale timeout must stay absent: {down_knobs}"
        );

        // v14 explicit bool strategy (enabled, no knob) down-migrates without
        // injecting the knob.
        let v14_bool = r"{
          version = 14,
          runtime = {
            cas = {
              verify_on_read = { always = false, modified = false, sample = true, stale = false },
            },
          },
        }";
        let down_bool = evaluate_mod_ncl_expression(&format!("shared.migrate_to 13 ({v14_bool})"))
            .expect("v14 migrates down");
        assert_eq!(
            down_bool["runtime"]["verification"]["verify_on_read"],
            serde_json::json!(["sample"])
        );
        assert!(
            down_bool["runtime"]["verification"].get("verify_on_read_sample_denominator").is_none(),
            "bool-true sample must not inject denominator: {down_bool}"
        );
    }

    /// `validate_v14_document` still accepts a minimal V14 document: the
    /// migration chain keeps every supported version as a fixed point.
    #[test]
    fn validate_v14_document_accepts_a_minimal_document() {
        let value = validate_v14_document("{ version = 14 }")
            .expect("a minimal v14 document satisfies the v14 contract");
        assert_eq!(value["version"], 14);
    }

    /// The unversioned registry aliases resolve to the active V21 contract.
    #[test]
    fn active_registry_aliases_resolve_to_v21() {
        let current = evaluate_mod_ncl_expression("shared.current_version")
            .expect("the registry states its current version");
        assert_eq!(current, 21);
        let validated = evaluate_mod_ncl_expression("shared.validate_document { version = 21 }")
            .expect("the active alias validates a v21 document");
        assert_eq!(validated["version"], 21);
    }

    /// v19 -> v20 renames step-output policy `save` to `enabled` and migrates
    /// back losslessly.
    #[test]
    fn v19_v20_round_trip_preserves_step_output_enabled() {
        let up = evaluate_mod_ncl_expression(
            r"shared.migrate_to 20 {
  version = 19,
  runtime = {
    conductor = {
      step_outputs = { save = false, retention_seconds = null },
    },
  },
}",
        )
        .expect("v19 step_outputs.save migrates to v20 enabled");
        assert_eq!(up["version"], 20);
        assert_eq!(up["runtime"]["conductor"]["step_outputs"]["enabled"], false);
        assert!(up["runtime"]["conductor"]["step_outputs"]["retention_seconds"].is_null());
        assert!(up["runtime"]["conductor"]["step_outputs"].get("save").is_none());

        let down = evaluate_mod_ncl_expression(
            r"shared.migrate_to 19 {
  version = 20,
  runtime = {
    conductor = {
      step_outputs = { enabled = true, retention_seconds = 30 },
    },
  },
}",
        )
        .expect("v20 enabled migrates back to v19 save");
        assert_eq!(down["version"], 19);
        assert_eq!(down["runtime"]["conductor"]["step_outputs"]["save"], true);
        assert_eq!(down["runtime"]["conductor"]["step_outputs"]["retention_seconds"], 30);
        assert!(down["runtime"]["conductor"]["step_outputs"].get("enabled").is_none());
    }

    /// Every adjacent hop preserves a minimal document's omission in both
    /// directions: no fields are injected when the source states only `version`.
    ///
    /// Known non-preserving cases are pinned explicitly as evidence (not fixed
    /// here; historical migration contracts). Any new injection fails this test.
    #[test]
    fn adjacent_hop_migrations_preserve_minimal_document_omission() {
        let mut unexpected: Vec<String> = Vec::new();
        for version in 1u32..=20 {
            let next = version + 1;
            let up = evaluate_mod_ncl_expression(&format!(
                "shared.migrate_to {next} {{ version = {version} }}"
            ))
            .unwrap_or_else(|e| panic!("v{version} -> v{next} minimal doc must migrate: {e}"));
            let down = evaluate_mod_ncl_expression(&format!(
                "shared.migrate_to {version} {{ version = {next} }}"
            ))
            .unwrap_or_else(|e| panic!("v{next} -> v{version} minimal doc must migrate: {e}"));

            let (expected_up, expected_down): (serde_json::Value, serde_json::Value) =
                match (version, next) {
                    // v5->v6 injects restrictive instance_key_secret defaults.
                    (5, 6) => (
                        serde_json::json!({
                            "version": 6,
                            "runtime": {
                                "instance_key_secret": {
                                    "use_secret": true,
                                    "require_generated_format": true,
                                }
                            }
                        }),
                        serde_json::json!({ "version": 5 }),
                    ),
                    // v13<->v14 rebuilds runtime and injects an empty group.
                    (13, 14) => (
                        serde_json::json!({ "version": 14, "runtime": {} }),
                        serde_json::json!({ "version": 13, "runtime": {} }),
                    ),
                    // v14<->v15 rebuilds runtime and injects an empty group.
                    (14, 15) => (
                        serde_json::json!({ "version": 15, "runtime": {} }),
                        serde_json::json!({ "version": 14, "runtime": {} }),
                    ),
                    // v15<->v16 injects empty runtime groups.
                    (15, 16) => (
                        serde_json::json!({
                            "version": 16,
                            "runtime": { "conductor": {}, "materialization": {} }
                        }),
                        serde_json::json!({
                            "version": 15,
                            "runtime": { "materialization": {} }
                        }),
                    ),
                    // v16<->v17 preserves/injects materialization group.
                    (16, 17) => (
                        serde_json::json!({
                            "version": 17,
                            "runtime": { "materialization": {} }
                        }),
                        serde_json::json!({
                            "version": 16,
                            "runtime": { "materialization": {} }
                        }),
                    ),
                    // v17<->v18 injects an empty runtime group.
                    (17, 18) => (
                        serde_json::json!({ "version": 18, "runtime": {} }),
                        serde_json::json!({ "version": 17, "runtime": {} }),
                    ),
                    _ => (
                        serde_json::json!({ "version": next }),
                        serde_json::json!({ "version": version }),
                    ),
                };

            if up != expected_up {
                unexpected.push(format!("v{version}->v{next} up: {up} (expected {expected_up})"));
            }
            if down != expected_down {
                unexpected
                    .push(format!("v{next}->v{version} down: {down} (expected {expected_down})"));
            }
        }
        assert!(
            unexpected.is_empty(),
            "unexpected minimal-document migration shape changes (update known-exception list with evidence if intentional):\n{}",
            unexpected.join("\n")
        );
    }

    /// v14<->v15 preserves omission/explicit presence for the removed fields
    /// (`environment.profiler_enabled`, `runtime.retry_impure`), including
    /// explicit values equal to the old defaults. The version-only document
    /// injected-group shape is pinned by
    /// `adjacent_hop_migrations_preserve_minimal_document_omission`; this test
    /// pins explicit/omitted field presence on the raw migration output.
    #[test]
    fn v14_v15_migration_preserves_presence_for_removed_fields_and_old_default_values() {
        // Explicit false equals the old profiler_enabled default and must still
        // be dropped on up, not re-injected on down.
        let up_false_default = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 15 {
  version = 14,
  runtime = {
    environment = {
      profiler_enabled = false,
      platform_inherited_env_vars = { windows = ["PATH"] },
    },
    retry_impure = false,
    lifecycle = { instance_ttl_seconds = 17 },
  },
}"#,
        )
        .expect("v14 with old-default profiler_enabled migrates up");
        assert_eq!(up_false_default["version"], 15);
        let up_false_env = &up_false_default["runtime"]["environment"];
        assert!(
            up_false_env.get("profiler_enabled").is_none(),
            "profiler_enabled=false (old default) must be dropped on v14->v15: {up_false_default}"
        );
        assert!(
            up_false_default["runtime"].get("retry_impure").is_none(),
            "retry_impure=false must be dropped on v14->v15: {up_false_default}"
        );
        assert_eq!(
            up_false_env["platform_inherited_env_vars"],
            serde_json::json!({ "windows": ["PATH"] }),
            "sibling environment fields must survive v14->v15: {up_false_default}"
        );
        assert_eq!(
            up_false_default["runtime"]["lifecycle"]["instance_ttl_seconds"], 17,
            "sibling runtime fields must survive v14->v15: {up_false_default}"
        );

        // Explicit true is also dropped on up.
        let up_true = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 15 {
  version = 14,
  runtime = {
    environment = { profiler_enabled = true },
    retry_impure = true,
  },
}"#,
        )
        .expect("v14 with explicit true removed fields migrates up");
        assert!(
            up_true["runtime"]["environment"].get("profiler_enabled").is_none(),
            "profiler_enabled=true must be dropped on v14->v15: {up_true}"
        );
        assert!(
            up_true["runtime"].get("retry_impure").is_none(),
            "retry_impure=true must be dropped on v14->v15: {up_true}"
        );

        // Down migration must not re-inject removed fields when they were absent.
        let down = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 14 {
  version = 15,
  runtime = {
    environment = {
      platform_inherited_env_vars = { windows = ["PATH"] },
    },
    lifecycle = { instance_ttl_seconds = 17 },
  },
}"#,
        )
        .expect("v15 without removed fields migrates down");
        assert_eq!(down["version"], 14);
        assert!(
            down["runtime"]["environment"].get("profiler_enabled").is_none(),
            "v15->v14 must not inject profiler_enabled when absent: {down}"
        );
        assert!(
            down["runtime"].get("retry_impure").is_none(),
            "v15->v14 must not inject retry_impure when absent: {down}"
        );
        assert_eq!(
            down["runtime"]["environment"]["platform_inherited_env_vars"],
            serde_json::json!({ "windows": ["PATH"] }),
            "sibling environment fields must survive v15->v14: {down}"
        );
        assert_eq!(
            down["runtime"]["lifecycle"]["instance_ttl_seconds"], 17,
            "sibling runtime fields must survive v15->v14: {down}"
        );

        // Known injected-group behavior (current contract): a version-only v14
        // document migrates up to v15 with an empty runtime group injected, and
        // a version-only v15 document migrates down to v14 with an empty runtime
        // group injected.
        let up_minimal = evaluate_mod_ncl_expression("shared.migrate_to 15 { version = 14 }")
            .expect("minimal v14 migrates up");
        assert_eq!(up_minimal, serde_json::json!({ "version": 15, "runtime": {} }));
        let down_minimal = evaluate_mod_ncl_expression("shared.migrate_to 14 { version = 15 }")
            .expect("minimal v15 migrates down");
        assert_eq!(down_minimal, serde_json::json!({ "version": 14, "runtime": {} }));
    }

    /// v15<->v16 preserves explicit/omitted presence across the runtime
    /// materialization/conductor field reshuffle. Explicit values (including
    /// false/explicit booleans and values equal to old defaults) are preserved;
    /// omitted fields remain omitted. Known injected-group behavior (current
    /// contract): v15->v16 injects empty `runtime.materialization` and
    /// `runtime.conductor`; v16->v15 injects an empty `runtime.materialization`.
    #[test]
    fn v15_v16_migration_preserves_presence_and_injected_group_behavior() {
        let up = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 16 {
  version = 15,
  runtime = {
    materialization = {
      materialization_preference_order = ["copy", "hardlink"],
      path_sanitization = false,
      verify_materialization = false,
      payload_staging = "copy",
    },
  },
}"#,
        )
        .expect("v15 materialization migrates up to v16");
        assert_eq!(up["version"], 16);
        assert_eq!(
            up["runtime"]["materialization"]["strategy_order"],
            serde_json::json!(["copy", "hardlink"]),
            "materialization_preference_order must become strategy_order: {up}"
        );
        // Current contract (raw migration output): v15->v16 keeps the
        // `path_sanitization` field name when the source used it (it does not
        // rename to `sanitize_paths`), while still preserving the explicit
        // value. The v16 schema expects `sanitize_paths`; this name mismatch is
        // pinned here as observed historical behavior (no ncl contract change).
        assert_eq!(
            up["runtime"]["materialization"]["path_sanitization"],
            serde_json::json!(false),
            "explicit false path_sanitization value must be preserved on v15->v16 (name preserved by current migration): {up}"
        );
        assert!(
            up["runtime"]["materialization"].get("sanitize_paths").is_none(),
            "current v15->v16 migration does not rename path_sanitization to sanitize_paths: {up}"
        );
        assert!(
            up["runtime"]["materialization"].get("verify_materialization").is_none(),
            "current v15->v16 migration drops verify_materialization (field absent from v16 materialization contract): {up}"
        );
        assert!(
            up["runtime"]["materialization"].get("materialization_preference_order").is_none(),
            "old field name must not remain: {up}"
        );
        assert!(
            up["runtime"]["materialization"].get("payload_staging").is_none(),
            "payload_staging must move out of materialization: {up}"
        );
        assert_eq!(
            up["runtime"]["conductor"]["provisioned_tool_payload_staging"],
            serde_json::json!("copy"),
            "payload_staging must move to conductor.provisioned_tool_payload_staging: {up}"
        );

        // Explicit true path_sanitization (old default/inherit-global value) is
        // preserved by the v15->v16 migration (name preserved by current contract).
        let up_true_default = evaluate_mod_ncl_expression(
            r"shared.migrate_to 16 { version = 15, runtime = { materialization = { path_sanitization = true } } }",
        )
        .expect("v15 true path_sanitization migrates up");
        assert_eq!(
            up_true_default["runtime"]["materialization"]["path_sanitization"],
            serde_json::json!(true),
            "explicit true path_sanitization (old default) must be preserved: {up_true_default}"
        );

        // Omitted fields stay omitted; the injected empty groups are the only
        // groups present (known injected-group behavior).
        let up_omitted = evaluate_mod_ncl_expression(
            r"shared.migrate_to 16 { version = 15, runtime = { materialization = {} } }",
        )
        .expect("v15 empty materialization migrates up");
        assert_eq!(
            up_omitted["runtime"]["materialization"],
            serde_json::json!({}),
            "no v16 materialization fields must be injected when v15 had none: {up_omitted}"
        );
        assert_eq!(
            up_omitted["runtime"]["conductor"],
            serde_json::json!({}),
            "known injected-group behavior: v15->v16 injects empty conductor: {up_omitted}"
        );

        // Known injected-group behavior for version-only docs.
        let up_minimal = evaluate_mod_ncl_expression("shared.migrate_to 16 { version = 15 }")
            .expect("minimal v15 migrates up");
        assert_eq!(
            up_minimal,
            serde_json::json!({
                "version": 16,
                "runtime": { "conductor": {}, "materialization": {} }
            })
        );

        let down = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 15 {
  version = 16,
  runtime = {
    materialization = {
      strategy_order = ["copy", "hardlink"],
      sanitize_paths = false,
      verify_materialization = false,
    },
    conductor = {
      provisioned_tool_payload_staging = "copy",
    },
  },
}"#,
        )
        .expect("v16 migrates down to v15");
        assert_eq!(down["version"], 15);
        assert_eq!(
            down["runtime"]["materialization"]["materialization_preference_order"],
            serde_json::json!(["copy", "hardlink"]),
            "strategy_order must become materialization_preference_order: {down}"
        );
        assert_eq!(
            down["runtime"]["materialization"]["path_sanitization"],
            serde_json::json!(false),
            "sanitize_paths must become path_sanitization: {down}"
        );
        assert_eq!(
            down["runtime"]["materialization"]["payload_staging"],
            serde_json::json!("copy"),
            "provisioned_tool_payload_staging must move to materialization.payload_staging: {down}"
        );
        assert!(
            down["runtime"]["materialization"].get("verify_materialization").is_none(),
            "current v16->v15 migration drops verify_materialization (not carried through): {down}"
        );
        assert!(
            down["runtime"].get("conductor").is_none(),
            "v16 conductor group must not survive as a v15 field: {down}"
        );

        let down_true_default = evaluate_mod_ncl_expression(
            r"shared.migrate_to 15 { version = 16, runtime = { materialization = { sanitize_paths = true }, conductor = {} } }",
        )
        .expect("v16 true sanitize_paths migrates down");
        assert_eq!(
            down_true_default["runtime"]["materialization"]["path_sanitization"],
            serde_json::json!(true),
            "explicit true sanitize_paths must be preserved as path_sanitization: {down_true_default}"
        );

        // Omitted fields stay omitted; only the known injected materialization
        // group appears on down-migration.
        let down_omitted = evaluate_mod_ncl_expression(
            r"shared.migrate_to 15 { version = 16, runtime = { materialization = {}, conductor = {} } }",
        )
        .expect("v16 empty groups migrate down");
        assert_eq!(
            down_omitted["runtime"]["materialization"],
            serde_json::json!({}),
            "no v15 materialization fields must be injected when v16 had none: {down_omitted}"
        );
        assert!(
            down_omitted["runtime"].get("conductor").is_none(),
            "empty conductor must be dropped on v16->v15: {down_omitted}"
        );

        let down_minimal = evaluate_mod_ncl_expression("shared.migrate_to 15 { version = 16 }")
            .expect("minimal v16 migrates down");
        assert_eq!(
            down_minimal,
            serde_json::json!({ "version": 15, "runtime": { "materialization": {} } })
        );
    }

    /// v16<->v17 preserves explicit/omitted presence for sanitize path/name
    /// settings, including explicit values equal to old defaults and the known
    /// sanitize_names="default" expansion on down-migration. Known
    /// injected-group behavior (current contract): both directions inject an
    /// empty `runtime.materialization` for a version-only document.
    #[test]
    fn v16_v17_migration_preserves_sanitize_presence_and_known_injected_group_behavior() {
        // Up: explicit true (v16 default/inherit-global) becomes "default";
        // explicit false stays false; omitted stays omitted.
        let up = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 17 {
  version = 16,
  runtime = { materialization = { sanitize_paths = true, verify_materialization = false } },
  hierarchy = [
    { name = "a", sanitize_names = true, children = [
      { name = "b", sanitize_names = false },
      { name = "c" }
    ] }
  ],
}"#,
        )
        .expect("v16 migrates up to v17");
        assert_eq!(up["version"], 17);
        assert_eq!(
            up["runtime"]["materialization"]["sanitize_paths"],
            serde_json::json!("default"),
            "v16 sanitize_paths=true (old default) must become v17 \"default\": {up}"
        );
        assert_eq!(
            up["runtime"]["materialization"]["verify_materialization"],
            serde_json::json!(false),
            "explicit false verify_materialization must be preserved: {up}"
        );
        assert_eq!(
            up["hierarchy"][0]["sanitize_names"],
            serde_json::json!("inherit"),
            "v16 node sanitize_names=true must become v17 \"inherit\": {up}"
        );
        assert_eq!(
            up["hierarchy"][0]["children"][0]["sanitize_names"],
            serde_json::json!(false),
            "explicit false node sanitize_names must be preserved: {up}"
        );
        assert!(
            up["hierarchy"][0]["children"][1].get("sanitize_names").is_none(),
            "omitted node sanitize_names must stay omitted: {up}"
        );

        // Omitted sanitize_paths stays omitted.
        let up_omitted = evaluate_mod_ncl_expression(
            r"shared.migrate_to 17 { version = 16, runtime = { materialization = {} } }",
        )
        .expect("v16 omitted sanitize_paths migrates up");
        assert!(
            up_omitted["runtime"]["materialization"].get("sanitize_paths").is_none(),
            "omitted sanitize_paths must not be injected on v16->v17: {up_omitted}"
        );

        // Known injected-group behavior: version-only doc gets empty materialization.
        let up_minimal = evaluate_mod_ncl_expression("shared.migrate_to 17 { version = 16 }")
            .expect("minimal v16 migrates up");
        assert_eq!(
            up_minimal,
            serde_json::json!({ "version": 17, "runtime": { "materialization": {} } })
        );

        // Down: "default" becomes true; "inherit" becomes true for nodes;
        // "default" on nodes expands to the built-in map (known injection/expansion
        // contract, pinned here as current behavior).
        let down = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 16 {
  version = 17,
  runtime = { materialization = { sanitize_paths = "default", verify_materialization = true } },
  hierarchy = [
    { name = "a", sanitize_names = "inherit", children = [
      { name = "b", sanitize_names = "default" },
      { name = "c", sanitize_names = false },
      { name = "d" }
    ] }
  ],
}"#,
        )
        .expect("v17 migrates down to v16");
        assert_eq!(down["version"], 16);
        assert_eq!(
            down["runtime"]["materialization"]["sanitize_paths"],
            serde_json::json!(true),
            "v17 sanitize_paths=\"default\" must become v16 true: {down}"
        );
        assert_eq!(
            down["runtime"]["materialization"]["verify_materialization"],
            serde_json::json!(true),
            "explicit true verify_materialization must be preserved: {down}"
        );
        assert_eq!(
            down["hierarchy"][0]["sanitize_names"],
            serde_json::json!(true),
            "v17 node sanitize_names=\"inherit\" must become v16 true: {down}"
        );
        assert_eq!(
            down["hierarchy"][0]["children"][0]["sanitize_names"],
            serde_json::json!({
                "<": "_", ">": "_", ":": "_", "\"": "_", "|": "_",
                "?": "_", "*": "_", "/": "_", "\\": "_"
            }),
            "v17 node sanitize_names=\"default\" must expand to the v16 built-in map on down migration (known contract): {down}"
        );
        assert_eq!(
            down["hierarchy"][0]["children"][1]["sanitize_names"],
            serde_json::json!(false),
            "explicit false node sanitize_names must be preserved down: {down}"
        );
        assert!(
            down["hierarchy"][0]["children"][2].get("sanitize_names").is_none(),
            "omitted node sanitize_names must stay omitted down: {down}"
        );

        let down_omitted = evaluate_mod_ncl_expression(
            r"shared.migrate_to 16 { version = 17, runtime = { materialization = {} } }",
        )
        .expect("v17 omitted sanitize_paths migrates down");
        assert!(
            down_omitted["runtime"]["materialization"].get("sanitize_paths").is_none(),
            "omitted sanitize_paths must not be injected on v17->v16: {down_omitted}"
        );

        let down_minimal = evaluate_mod_ncl_expression("shared.migrate_to 16 { version = 17 }")
            .expect("minimal v17 migrates down");
        assert_eq!(
            down_minimal,
            serde_json::json!({ "version": 16, "runtime": { "materialization": {} } })
        );
    }

    /// v20<->v21 preserves explicit/omitted presence for the renamed schema-dir
    /// path fields, including explicit values equal to the old defaults. No
    /// runtime/paths group is injected when absent (omission preserved).
    #[test]
    fn v20_v21_migration_preserves_schema_dir_presence_and_old_default_values() {
        // Explicit custom values are renamed and preserved verbatim.
        let up = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 21 {
  version = 20,
  runtime = {
    paths = {
      conductor_schema_dir = "custom/conductor-schemas",
      mediapm_schema_dir = "custom/mediapm-schemas",
      conductor_config_file = "custom/conductor.ncl",
    },
  },
}"#,
        )
        .expect("v20 migrates up to v21");
        assert_eq!(up["version"], 21);
        assert_eq!(
            up["runtime"]["paths"]["conductor_schemas_dir"],
            serde_json::json!("custom/conductor-schemas"),
            "conductor_schema_dir must be renamed to conductor_schemas_dir: {up}"
        );
        assert_eq!(
            up["runtime"]["paths"]["mediapm_schemas_dir"],
            serde_json::json!("custom/mediapm-schemas"),
            "mediapm_schema_dir must be renamed to mediapm_schemas_dir: {up}"
        );
        assert!(
            up["runtime"]["paths"].get("conductor_schema_dir").is_none(),
            "old key must not remain after up migration: {up}"
        );
        assert!(
            up["runtime"]["paths"].get("mediapm_schema_dir").is_none(),
            "old key must not remain after up migration: {up}"
        );
        assert_eq!(
            up["runtime"]["paths"]["conductor_config_file"],
            serde_json::json!("custom/conductor.ncl"),
            "unrelated path fields must be preserved: {up}"
        );

        // Explicit values equal to the old defaults are preserved verbatim.
        let up_defaults = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 21 {
  version = 20,
  runtime = {
    paths = {
      conductor_schema_dir = ".mediapm/schemas/conductor",
      mediapm_schema_dir = ".mediapm/schemas/mediapm",
    },
  },
}"#,
        )
        .expect("v20 explicit old-default schema dirs migrate up");
        assert_eq!(
            up_defaults["runtime"]["paths"]["conductor_schemas_dir"],
            serde_json::json!(".mediapm/schemas/conductor"),
            "explicit old-default conductor schema dir must be preserved: {up_defaults}"
        );
        assert_eq!(
            up_defaults["runtime"]["paths"]["mediapm_schemas_dir"],
            serde_json::json!(".mediapm/schemas/mediapm"),
            "explicit old-default mediapm schema dir must be preserved: {up_defaults}"
        );

        // Omitted schema dir keys stay omitted (no injection).
        let up_omitted = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 21 {
  version = 20,
  runtime = { paths = { conductor_config_file = "custom/conductor.ncl" } },
}"#,
        )
        .expect("v20 without schema dir keys migrates up");
        assert!(
            up_omitted["runtime"]["paths"].get("conductor_schemas_dir").is_none(),
            "omitted conductor_schema_dir must not be injected: {up_omitted}"
        );
        assert!(
            up_omitted["runtime"]["paths"].get("mediapm_schemas_dir").is_none(),
            "omitted mediapm_schema_dir must not be injected: {up_omitted}"
        );

        // Absent runtime/paths: no injection.
        let up_no_paths =
            evaluate_mod_ncl_expression("shared.migrate_to 21 { version = 20, runtime = {} }")
                .expect("v20 with empty runtime migrates up");
        assert_eq!(up_no_paths, serde_json::json!({ "version": 21, "runtime": {} }));

        // Down migration.
        let down = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 20 {
  version = 21,
  runtime = {
    paths = {
      conductor_schemas_dir = "custom/conductor-schemas",
      mediapm_schemas_dir = "custom/mediapm-schemas",
      conductor_config_file = "custom/conductor.ncl",
    },
  },
}"#,
        )
        .expect("v21 migrates down to v20");
        assert_eq!(down["version"], 20);
        assert_eq!(
            down["runtime"]["paths"]["conductor_schema_dir"],
            serde_json::json!("custom/conductor-schemas"),
            "conductor_schemas_dir must be renamed back to conductor_schema_dir: {down}"
        );
        assert_eq!(
            down["runtime"]["paths"]["mediapm_schema_dir"],
            serde_json::json!("custom/mediapm-schemas"),
            "mediapm_schemas_dir must be renamed back to mediapm_schema_dir: {down}"
        );
        assert!(
            down["runtime"]["paths"].get("conductor_schemas_dir").is_none(),
            "new key must not remain after down migration: {down}"
        );
        assert!(
            down["runtime"]["paths"].get("mediapm_schemas_dir").is_none(),
            "new key must not remain after down migration: {down}"
        );

        let down_defaults = evaluate_mod_ncl_expression(
            r#"shared.migrate_to 20 {
  version = 21,
  runtime = {
    paths = {
      conductor_schemas_dir = ".mediapm/schemas/conductor",
      mediapm_schemas_dir = ".mediapm/schemas/mediapm",
    },
  },
}"#,
        )
        .expect("v21 explicit old-default schema dirs migrate down");
        assert_eq!(
            down_defaults["runtime"]["paths"]["conductor_schema_dir"],
            serde_json::json!(".mediapm/schemas/conductor"),
        );
        assert_eq!(
            down_defaults["runtime"]["paths"]["mediapm_schema_dir"],
            serde_json::json!(".mediapm/schemas/mediapm"),
        );

        let down_omitted = evaluate_mod_ncl_expression(
            r"shared.migrate_to 20 { version = 21, runtime = { paths = {} } }",
        )
        .expect("v21 empty paths migrate down");
        assert!(
            down_omitted["runtime"]["paths"].get("conductor_schema_dir").is_none(),
            "omitted conductor_schemas_dir must not be injected on down: {down_omitted}"
        );
        assert!(
            down_omitted["runtime"]["paths"].get("mediapm_schemas_dir").is_none(),
            "omitted mediapm_schemas_dir must not be injected on down: {down_omitted}"
        );
    }

    /// v17<->v18 preserves empty runtime/paths group presence without injecting
    /// fields that were absent inside the group.
    #[test]
    fn v17_v18_round_trip_preserves_empty_runtime_and_paths_groups() {
        // Empty runtime: stated, but no paths/cas/conductor/mediapm inside.
        let empty_runtime = r"{ version = 17, runtime = {} }";
        let up = evaluate_mod_ncl_expression(&format!("shared.migrate_to 18 ({empty_runtime})"))
            .expect("empty v17 runtime migrates up");
        assert_eq!(up["version"], 18);
        assert_eq!(
            up["runtime"],
            serde_json::json!({}),
            "v17->v18 must not inject paths/groups into an empty runtime: {up}"
        );

        let down = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 17 (shared.migrate_to 18 ({empty_runtime}))"
        ))
        .expect("empty runtime round trips");
        assert_eq!(
            down["runtime"],
            serde_json::json!({}),
            "v17->v18->v17 must preserve an empty runtime: {down}"
        );

        // Empty paths: group is stated but has no fields.
        let empty_paths = r"{ version = 17, runtime = { paths = {} } }";
        let up_paths =
            evaluate_mod_ncl_expression(&format!("shared.migrate_to 18 ({empty_paths})"))
                .expect("empty v17 paths migrate up");
        assert_eq!(
            up_paths["runtime"]["paths"],
            serde_json::json!({}),
            "v17->v18 must keep an empty paths group empty: {up_paths}"
        );
        assert!(up_paths["runtime"].get("cas").is_none(), "no cas injected: {up_paths}");
        assert!(
            up_paths["runtime"].get("conductor").is_none(),
            "no conductor injected: {up_paths}"
        );
        assert!(up_paths["runtime"].get("mediapm").is_none(), "no mediapm injected: {up_paths}");

        let down_paths = evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to 17 (shared.migrate_to 18 ({empty_paths}))"
        ))
        .expect("empty paths round trips");
        assert_eq!(
            down_paths["runtime"]["paths"],
            serde_json::json!({}),
            "v17->v18->v17 must keep an empty paths group empty: {down_paths}"
        );
        assert!(
            down_paths["runtime"].get("cas").is_none(),
            "no cas injected on round trip: {down_paths}"
        );
        assert!(
            down_paths["runtime"].get("conductor").is_none(),
            "no conductor injected on round trip: {down_paths}"
        );

        // Down direction: v18 empty runtime/paths must not gain v17 fields.
        let v18_empty_runtime = r"{ version = 18, runtime = {} }";
        let down_empty =
            evaluate_mod_ncl_expression(&format!("shared.migrate_to 17 ({v18_empty_runtime})"))
                .expect("empty v18 runtime migrates down");
        assert_eq!(
            down_empty["runtime"],
            serde_json::json!({}),
            "v18->v17 must not inject paths/groups into an empty runtime: {down_empty}"
        );

        let v18_empty_paths = r"{ version = 18, runtime = { paths = {} } }";
        let down_empty_paths =
            evaluate_mod_ncl_expression(&format!("shared.migrate_to 17 ({v18_empty_paths})"))
                .expect("empty v18 paths migrate down");
        assert_eq!(
            down_empty_paths["runtime"]["paths"],
            serde_json::json!({}),
            "v18->v17 must keep an empty paths group empty: {down_empty_paths}"
        );
    }

    /// v18 -> v19 renames tool runtime `impure` to `pure` (inverted) and v19 -> v18
    /// restores `impure`; absence is preserved on both hops.
    #[test]
    fn v18_v19_round_trip_preserves_tool_runtime_purity() {
        let up = evaluate_mod_ncl_expression(
            r"shared.migrate_to 19 {
  version = 18,
  tools = {
    impure_tool = { runtime = { impure = true } },
    pure_tool = { runtime = { impure = false } },
    inherited_tool = { runtime = {} },
    no_runtime_tool = {},
  },
}",
        )
        .expect("v18 tool runtime impure migrates to v19 pure");
        assert_eq!(up["version"], 19);
        assert_eq!(up["tools"]["impure_tool"]["runtime"]["pure"], serde_json::json!(false));
        assert_eq!(up["tools"]["pure_tool"]["runtime"]["pure"], serde_json::json!(true));
        assert!(
            up["tools"]["inherited_tool"]["runtime"].get("pure").is_none(),
            "absent impure must remain absent: {}",
            up["tools"]["inherited_tool"]["runtime"]
        );
        assert!(
            up["tools"]["inherited_tool"]["runtime"].get("impure").is_none(),
            "old field must not remain: {}",
            up["tools"]["inherited_tool"]["runtime"]
        );
        assert!(up["tools"]["no_runtime_tool"].get("runtime").is_none());

        let down = evaluate_mod_ncl_expression(
            r"shared.migrate_to 18 (shared.migrate_to 19 {
  version = 18,
  tools = {
    impure_tool = { runtime = { impure = true } },
    pure_tool = { runtime = { impure = false } },
    inherited_tool = { runtime = {} },
  },
})",
        )
        .expect("v19 pure migrates back to v18 impure");
        assert_eq!(down["version"], 18);
        assert_eq!(down["tools"]["impure_tool"]["runtime"]["impure"], serde_json::json!(true));
        assert_eq!(down["tools"]["pure_tool"]["runtime"]["impure"], serde_json::json!(false));
        assert!(down["tools"]["impure_tool"]["runtime"].get("pure").is_none());
        assert!(
            down["tools"]["inherited_tool"]["runtime"].get("impure").is_none(),
            "absent pure must remain absent on down migration: {}",
            down["tools"]["inherited_tool"]["runtime"]
        );

        let err = super::validate_v19_document(
            r"{
  version = 19,
  tools = { t = { runtime = { impure = true } } },
}",
        )
        .expect_err("v19 must reject tool runtime impure");
        let msg = err.to_string();
        assert!(
            msg.contains("impure") || msg.contains("extra field") || msg.contains("unexpected"),
            "error should mention impure/extra field: {msg}"
        );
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
    /// Pinned to the V19 contract (`v19.ncl`): top-level fields, the runtime
    /// groups and their leaves. Entries of `media`, `hierarchy`, and `tools`
    /// are user content written as stated, so the groups themselves are the
    /// leaves listed here. The contract's optional-only leaf records cannot be
    /// enumerated through Nickel (`std.record.fields` does not see an optional
    /// field with no value), so this list is the schema's readable form and
    /// [`schema_field_list_matches_the_v21_contract`] derives the same surface
    /// from the contract source and fails when the two drift.
    const MEDIAPM_DOCUMENT_SCHEMA_FIELDS: &[&str] = &[
        "version",
        "media",
        "hierarchy",
        "tools",
        "runtime",
        "runtime.cas",
        "runtime.cas.maintenance_interval_seconds",
        "runtime.cas.reconstructed_cache_ttl_seconds",
        "runtime.cas.verify_on_read",
        "runtime.cas.verify_on_read.always",
        "runtime.cas.verify_on_read.modified",
        "runtime.cas.verify_on_read.sample",
        "runtime.cas.verify_on_read.sample.denominator",
        "runtime.cas.verify_on_read.stale",
        "runtime.cas.verify_on_read.stale.timeout_seconds",
        "runtime.conductor",
        "runtime.conductor.environment",
        "runtime.conductor.environment.platform_inherited_env_vars",
        "runtime.conductor.environment.platform_inherited_env_vars.windows",
        "runtime.conductor.environment.platform_inherited_env_vars.linux",
        "runtime.conductor.environment.platform_inherited_env_vars.macos",
        "runtime.conductor.instance_key_secret",
        "runtime.conductor.instance_key_secret.use_secret",
        "runtime.conductor.instance_key_secret.require_generated_format",
        "runtime.conductor.instance_ttl_seconds",
        "runtime.conductor.maintenance_interval_seconds",
        "runtime.conductor.provisioned_tools",
        "runtime.conductor.provisioned_tools.payload_staging_strategy",
        "runtime.conductor.provisioned_tools.ttl_seconds",
        "runtime.conductor.step_outputs",
        "runtime.conductor.step_outputs.enabled",
        "runtime.conductor.step_outputs.retention_seconds",
        "runtime.mediapm",
        "runtime.mediapm.auth",
        "runtime.mediapm.auth.refresh_expired_login",
        "runtime.mediapm.auth.cache_ttl_seconds",
        "runtime.mediapm.materialization",
        "runtime.mediapm.materialization.strategy_order",
        "runtime.mediapm.materialization.sanitize_paths",
        "runtime.mediapm.metadata_cache_ttl_seconds",
        "runtime.paths",
        "runtime.paths.cas_store_dir",
        "runtime.paths.conductor_cache_dir",
        "runtime.paths.conductor_config_file",
        "runtime.paths.conductor_env_example_file",
        "runtime.paths.conductor_env_file",
        "runtime.paths.conductor_gitignore_file",
        "runtime.paths.conductor_provisioned_tools_dir",
        "runtime.paths.conductor_schemas_dir",
        "runtime.paths.conductor_state_config_file",
        "runtime.paths.conductor_step_outputs_dir",
        "runtime.paths.mediapm_auth_file",
        "runtime.paths.mediapm_cache_dir",
        "runtime.paths.mediapm_dir",
        "runtime.paths.mediapm_env_generated_file",
        "runtime.paths.mediapm_generated_conductor_config_file",
        "runtime.paths.mediapm_hierarchy_root_dir",
        "runtime.paths.mediapm_schemas_dir",
        "runtime.paths.mediapm_state_config_file",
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

    /// The field paths the V21 document contract declares, derived from its
    /// source.
    ///
    /// The walk starts at `MediaPmDocumentV21` and follows only what the
    /// document can hold as a value: a named record contract is expanded, an
    /// array or an open record (`{ _ : T }`) stops at the group, and an inline
    /// closed record (or a union alias reaching one) contributes its own
    /// fields. Stopping at arrays matters most: `hierarchy` is a recursive
    /// user-content tree, not runtime schema.
    fn v21_document_field_paths() -> BTreeSet<String> {
        let mut definitions = BTreeMap::new();
        for (name, body) in nickel_definitions(V21_NCL_SOURCE) {
            definitions.entry(name).or_insert(body);
        }
        let mut paths = BTreeSet::new();
        expand_contract(&definitions, "MediaPmDocumentV21", "", &mut paths, &mut Vec::new());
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
    /// truth: a field added to `v21.ncl` fails this guard instead of silently
    /// escaping the coverage test.
    #[test]
    fn schema_field_list_matches_the_v21_contract() {
        let listed: BTreeSet<String> =
            MEDIAPM_DOCUMENT_SCHEMA_FIELDS.iter().map(|field| (*field).to_string()).collect();
        assert_eq!(
            listed,
            v21_document_field_paths(),
            "the hand list and the V21 document contract must declare the same surface"
        );
    }

    /// `explicit_document()` materializes omitted top-level media/hierarchy/tools
    /// groups as stated empty values, while an ordinary default document keeps
    /// those groups missing so a normal save does not invent them.
    #[test]
    fn explicit_document_materializes_missing_top_level_groups_as_empty_and_save_keeps_them_missing()
     {
        let default_document = MediaPmDocument::default();
        let explicit = explicit_document(&default_document, Path::new("/workspace"))
            .expect("the explicit document is spellable");

        assert_eq!(
            explicit.media,
            mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            "explicit document must materialize a missing media group as an empty stated map"
        );
        assert_eq!(
            explicit.hierarchy,
            mediapm_utils::Value::Raw::Stated(Vec::new()),
            "explicit document must materialize a missing hierarchy group as an empty stated list"
        );
        assert_eq!(
            explicit.tools,
            mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            "explicit document must materialize a missing tools group as an empty stated map"
        );

        let saved = serde_json::to_value(&default_document).expect("default document serializes");
        let saved = saved.as_object().expect("document is an object");
        for key in ["media", "hierarchy", "tools", "runtime"] {
            assert!(
                !saved.contains_key(key),
                "ordinary save must keep omitted top-level group `{key}` missing: {saved:?}"
            );
        }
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
        let paths = explicit.runtime_value().paths_value();

        assert_eq!(paths.mediapm_dir.as_stated().map(String::as_str), Some(".mediapm"));
        assert_eq!(paths.mediapm_hierarchy_root_dir.as_stated().map(String::as_str), Some("."));
        assert_eq!(
            paths.mediapm_state_config_file.as_stated().map(String::as_str),
            Some(".mediapm/state.json")
        );
        assert_eq!(
            paths.conductor_config_file.as_stated().map(String::as_str),
            Some("mediapm.conductor.ncl")
        );
        assert_eq!(
            paths.mediapm_generated_conductor_config_file.as_stated().map(String::as_str),
            Some("mediapm.conductor.generated.ncl")
        );
        assert_eq!(
            paths.conductor_state_config_file.as_stated().map(String::as_str),
            Some(".mediapm/state.conductor.json")
        );
        assert_eq!(
            paths.conductor_schemas_dir.as_stated().map(String::as_str),
            Some(".mediapm/schemas/conductor")
        );
        assert_eq!(
            paths.mediapm_schemas_dir.as_stated().map(String::as_str),
            Some(".mediapm/schemas/mediapm")
        );
        assert_eq!(paths.conductor_env_file.as_stated().map(String::as_str), Some(".mediapm/.env"));
        assert_eq!(
            paths.mediapm_env_generated_file.as_stated().map(String::as_str),
            Some(".mediapm/.env.generated")
        );
        assert_eq!(
            paths.conductor_step_outputs_dir.as_stated().map(String::as_str),
            Some(".mediapm/outputs"),
            "an omitted step-outputs root defaults under the mediapm dir"
        );
        assert_eq!(
            paths.mediapm_auth_file.as_stated().map(String::as_str),
            Some(".mediapm/auth.json"),
            "the auth file default follows the effective mediapm dir"
        );
    }

    /// A stated path survives resolution, and the defaults that hang off it
    /// follow it instead of the root layout.
    #[test]
    fn explicit_document_computes_dynamic_defaults_from_the_stated_layout() {
        let mut document = MediaPmDocument::default();
        document.runtime_mut().paths_mut().mediapm_dir =
            mediapm_utils::Value::Raw::Stated("custom-runtime".to_string());
        let explicit = explicit_document(&document, Path::new("/workspace"))
            .expect("the explicit document is spellable");

        let paths = explicit.runtime_value().paths_value();
        assert_eq!(paths.mediapm_dir.as_stated().map(String::as_str), Some("custom-runtime"));
        assert_eq!(
            paths.mediapm_state_config_file.as_stated().map(String::as_str),
            Some("custom-runtime/state.json")
        );
        assert_eq!(
            paths.conductor_env_file.as_stated().map(String::as_str),
            Some("custom-runtime/.env")
        );
        assert_eq!(
            paths.conductor_step_outputs_dir.as_stated().map(String::as_str),
            Some("custom-runtime/outputs")
        );
        assert_eq!(
            paths.mediapm_auth_file.as_stated().map(String::as_str),
            Some("custom-runtime/auth.json")
        );
        assert_eq!(
            paths.conductor_config_file.as_stated().map(String::as_str),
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
        document.runtime_mut().paths_mut().conductor_config_file =
            mediapm_utils::Value::Raw::Stated(conductor_document.to_string_lossy().into_owned());
        document.runtime_mut().paths_mut().conductor_step_outputs_dir =
            mediapm_utils::Value::Raw::Stated("custom/outputs".to_string());

        let explicit =
            explicit_document(&document, &config_dir).expect("the explicit document is spellable");

        assert_eq!(
            explicit
                .runtime_value()
                .paths_value()
                .conductor_step_outputs_dir
                .as_stated()
                .map(String::as_str),
            Some("custom/outputs"),
            "the stated path is spelled relative to the conductor config dir it resolves against"
        );
    }

    /// An omitted step-outputs path is propagated as the default layout value.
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
        document.runtime_mut().paths_mut().conductor_config_file =
            mediapm_utils::Value::Raw::Stated(conductor_document.to_string_lossy().into_owned());
        // conductor_step_outputs_dir is intentionally omitted (Raw::Missing).

        let explicit =
            explicit_document(&document, &config_dir).expect("the explicit document is spellable");

        assert_eq!(
            explicit
                .runtime_value()
                .paths
                .as_stated()
                .and_then(|p| p.conductor_step_outputs_dir.as_stated())
                .map(String::as_str),
            Some(".mediapm/outputs"),
            "an omitted step_outputs must resolve to the default mediapm outputs path"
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
