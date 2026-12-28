//! CAS configuration — storage locators, integrity settings, and the
//! [`ConfiguredCas`] dispatcher enum.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use bytes::Bytes;
use std::collections::BTreeSet;
use std::ops::Deref;

use crate::api::{
    CasApi, CasConvergenceApi, CasDurability, CasMaintenanceApi, ConstraintApi, ConstraintPatch,
    ConvergenceReport, ConvergenceStatus, ObjectMeta, OptimizeReport, PruneReport,
    VerifyTriggerStrategy,
};
use crate::error::CasError;
use crate::hash::Hash;
use crate::storage::file_system::FileSystemCas;
use crate::storage::in_memory::InMemoryCas;

/// Options for opening a file-system CAS store.
///
/// Every field has a default, so a caller names only what it configures. This
/// is the boundary type for policy that the runtime document owns: the cache
/// TTL, the verify-on-read strategies, and the maintenance interval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CasOpenOptions {
    /// Ordered verify-on-read trigger strategies.
    pub verify_strategies: Vec<VerifyTriggerStrategy>,
    /// Reconstructed-bytes cache TTL; zero disables the cache.
    pub cache_ttl: std::time::Duration,
    /// Interval between scheduled full maintenance passes, counted after a
    /// pass completes. Zero disables the scheduled pass; an explicit
    /// [`request_maintenance`](crate::storage::file_system::FileSystemCas::request_maintenance)
    /// still runs one.
    pub maintenance_interval: std::time::Duration,
    /// Exported CAS maintenance cursor schema file used to compute the cursor
    /// document's relative `$schema` reference. `None` omits `$schema`.
    pub maintenance_cursor_schema_file: Option<PathBuf>,
}

impl Default for CasOpenOptions {
    fn default() -> Self {
        Self {
            verify_strategies: Vec::new(),
            cache_ttl: crate::defaults::CACHE_TTL,
            maintenance_interval: crate::defaults::MAINTENANCE_INTERVAL,
            maintenance_cursor_schema_file: None,
        }
    }
}

/// Configuration for CAS integrity verification.
///
/// Default is no verification (empty strategy list).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CasIntegrityConfig {
    /// Ordered list of trigger strategies.
    pub verify_on_read: Vec<crate::api::VerifyTriggerStrategy>,
}

impl CasIntegrityConfig {
    /// Returns `true` when at least one verify-on-read strategy is
    /// configured.
    #[must_use]
    pub fn should_verify_on_read(&self) -> bool {
        !self.verify_on_read.is_empty()
    }
}

/// Resolved storage location for a CAS backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasStorageLocator {
    /// In-memory (ephemeral) store.
    InMemory,
    /// File-system-backed store at the given path.
    FileSystem { path: PathBuf },
}

/// Options for parsing CAS locator strings.
///
/// Default allows plain filesystem paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CasLocatorParseOptions {
    /// When true, a plain filesystem path (not prefixed with a scheme) is
    /// accepted as a [`CasStorageLocator::FileSystem`].
    pub allow_plain_filesystem_path: bool,
}

impl Default for CasLocatorParseOptions {
    fn default() -> Self {
        Self { allow_plain_filesystem_path: true }
    }
}

/// A single CAS configuration object.
///
/// Construct via [`from_locator_with_options`](Self::from_locator_with_options) or
/// [`from_locator`](Self::from_locator).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CasConfig {
    /// Which storage backend to use.
    pub storage_locator: CasStorageLocator,
    /// Integrity verification settings.
    pub integrity: CasIntegrityConfig,
    /// Reconstructed-bytes cache TTL for the file-system backend.
    pub cache_ttl: std::time::Duration,
    /// Interval between scheduled full maintenance passes for the file-system
    /// backend, counted after a pass completes. Zero disables the scheduled
    /// pass.
    pub maintenance_interval: std::time::Duration,
}

impl CasConfig {
    /// Parse a locator string into a [`CasConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`CasError::InvalidArgument`] if the locator string is not a
    /// recognized scheme.
    ///
    /// Recognized schemes:
    /// - `"memory"` → [`CasStorageLocator::InMemory`]
    /// - A filesystem path (when `opts.allow_plain_filesystem_path` is true)
    ///   → [`CasStorageLocator::FileSystem`]
    pub fn from_locator_with_options(
        locator: &str,
        opts: &CasLocatorParseOptions,
        integrity: CasIntegrityConfig,
    ) -> Result<Self, CasError> {
        if locator == "memory" {
            return Ok(Self {
                storage_locator: CasStorageLocator::InMemory,
                integrity,
                cache_ttl: crate::defaults::CACHE_TTL,
                maintenance_interval: crate::defaults::MAINTENANCE_INTERVAL,
            });
        }

        if opts.allow_plain_filesystem_path && !locator.is_empty() && !locator.contains("://") {
            return Ok(Self {
                storage_locator: CasStorageLocator::FileSystem {
                    path: Path::new(locator).to_path_buf(),
                },
                integrity,
                cache_ttl: crate::defaults::CACHE_TTL,
                maintenance_interval: crate::defaults::MAINTENANCE_INTERVAL,
            });
        }

        Err(CasError::InvalidArgument(format!("unsupported CAS locator: {locator}")))
    }

    /// Parse a locator string with default options and empty integrity config.
    ///
    /// # Errors
    ///
    /// See [`from_locator_with_options`](Self::from_locator_with_options).
    pub fn from_locator(locator: &str) -> Result<Self, CasError> {
        Self::from_locator_with_options(
            locator,
            &CasLocatorParseOptions::default(),
            CasIntegrityConfig::default(),
        )
    }

    /// Open the configured CAS backend.
    ///
    /// # Errors
    ///
    /// Delegates to the underlying backend's open implementation.
    pub async fn open(&self) -> Result<ConfiguredCas, CasError> {
        match &self.storage_locator {
            CasStorageLocator::InMemory => Ok(ConfiguredCas::InMemory(Box::default())),
            CasStorageLocator::FileSystem { path } => Ok(ConfiguredCas::FileSystem(
                FileSystemCas::open_with_options(
                    path,
                    &CasOpenOptions {
                        verify_strategies: self.integrity.verify_on_read.clone(),
                        cache_ttl: self.cache_ttl,
                        maintenance_interval: self.maintenance_interval,
                        maintenance_cursor_schema_file: None,
                    },
                )
                .await?,
            )),
        }
    }
}

/// Enum over all configured CAS backends.
///
/// Implements [`CasApi`], [`CasMaintenanceApi`], [`CasConvergenceApi`], and
/// [`ConstraintApi`] by forwarding to the inner variant.
#[derive(Clone)]
pub enum ConfiguredCas {
    /// In-memory (ephemeral) backend.
    InMemory(Box<InMemoryCas>),
    /// File-system-backed backend.
    FileSystem(FileSystemCas),
}

impl ConfiguredCas {
    /// Request one full maintenance pass from the file-system backend.
    ///
    /// A no-op for the in-memory backend, which has no background loop and
    /// nothing to maintain on disk.
    pub fn request_maintenance(&self) {
        match self {
            Self::InMemory(_) => {}
            Self::FileSystem(cas) => cas.request_maintenance(),
        }
    }

    /// Return the on-disk path for a hash's full blob, if this backend
    /// exposes filesystem paths. In-memory stores return `None`.
    #[must_use]
    pub fn object_path_for_hash(&self, hash: Hash) -> Option<PathBuf> {
        match self {
            Self::InMemory(_) => None,
            Self::FileSystem(cas) => cas.object_path_for_hash(hash),
        }
    }

    /// Return the on-disk path for a hash's delta blob, if this backend
    /// exposes filesystem paths. In-memory stores return `None`.
    ///
    /// Symmetric with [`object_path_for_hash`](Self::object_path_for_hash): it
    /// answers where this form would live, not whether the file exists.
    #[must_use]
    pub fn delta_path_for_hash(&self, hash: Hash) -> Option<PathBuf> {
        match self {
            Self::InMemory(_) => None,
            Self::FileSystem(cas) => cas.delta_path_for_hash(hash),
        }
    }
}

/// Forwards a method call to each variant of [`ConfiguredCas`].
macro_rules! forward {
    ($self:ident.$method:ident($($arg:ident),*).await) => {
        match $self {
            Self::InMemory(cas) => cas.deref().$method($($arg),*).await,
            Self::FileSystem(cas) => cas.deref().$method($($arg),*).await,
        }
    };
}

#[async_trait]
impl CasApi for ConfiguredCas {
    async fn put(&self, data: Bytes) -> Result<Hash, CasError> {
        forward!(self.put(data).await)
    }

    async fn get(&self, hash: Hash) -> Result<Bytes, CasError> {
        forward!(self.get(hash).await)
    }

    async fn stat(&self, hash: Hash) -> Result<ObjectMeta, CasError> {
        forward!(self.stat(hash).await)
    }

    async fn delete(&self, hash: Hash) -> Result<(), CasError> {
        forward!(self.delete(hash).await)
    }

    async fn flush(&self) -> Result<u64, CasError> {
        forward!(self.flush().await)
    }

    async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
        &self,
        reader: R,
    ) -> Result<Hash, CasError> {
        match self {
            Self::InMemory(cas) => cas.deref().put_stream(reader).await,
            Self::FileSystem(cas) => cas.deref().put_stream(reader).await,
        }
    }

    async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
        &self,
        hash: Hash,
        writer: W,
    ) -> Result<(), CasError> {
        match self {
            Self::InMemory(cas) => cas.deref().get_to_writer(hash, writer).await,
            Self::FileSystem(cas) => cas.deref().get_to_writer(hash, writer).await,
        }
    }
}

#[async_trait]
impl CasMaintenanceApi for ConfiguredCas {
    async fn run_maintenance_cycle(&self) -> Result<OptimizeReport, CasError> {
        forward!(self.run_maintenance_cycle().await)
    }

    async fn prune_constraints(&self) -> Result<PruneReport, CasError> {
        forward!(self.prune_constraints().await)
    }

    async fn list_hashes(&self) -> Result<Vec<Hash>, CasError> {
        forward!(self.list_hashes().await)
    }

    async fn list_corrupted_objects(&self) -> Result<Vec<Hash>, CasError> {
        forward!(self.list_corrupted_objects().await)
    }
}

#[async_trait]
impl CasConvergenceApi for ConfiguredCas {
    async fn convergence_status(&self) -> ConvergenceStatus {
        forward!(self.convergence_status().await)
    }

    async fn drain_convergence(&self) -> Result<ConvergenceReport, CasError> {
        forward!(self.drain_convergence().await)
    }
}

#[async_trait]
impl ConstraintApi for ConfiguredCas {
    async fn set_constraint_with(
        &self,
        target: Hash,
        bases: BTreeSet<Hash>,
        durability: CasDurability,
    ) -> Result<(), CasError> {
        forward!(self.set_constraint_with(target, bases, durability).await)
    }

    async fn get_constraint(&self, target: Hash) -> Result<BTreeSet<Hash>, CasError> {
        forward!(self.get_constraint(target).await)
    }

    async fn patch_constraint(&self, target: Hash, patch: ConstraintPatch) -> Result<(), CasError> {
        forward!(self.patch_constraint(target, patch).await)
    }
}

#[cfg(test)]
mod tests {
    use super::ConfiguredCas;
    use crate::api::CasApi;

    /// A configured CAS must forward `flush` to its inner backend instead of
    /// hitting the trait default, which is an explicit error.
    #[tokio::test]
    async fn configured_cas_flush_forwards_to_the_inner_backend() {
        let cas = ConfiguredCas::InMemory(Box::default());
        let flushed =
            cas.flush().await.expect("configured CAS flush must forward to the inner backend");
        assert_eq!(flushed, 0, "an empty in-memory CAS has no WAL entries to materialize");
    }
}
