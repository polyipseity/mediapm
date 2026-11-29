//! Patch codec seam for CAS deltas.
//!
//! [`DeltaCodec`] owns patch production and application. Storage call sites
//! work through [`DeltaPatch`](super::patch::DeltaPatch), which delegates to a
//! codec defined here, so a second codec does not require changes to the
//! optimizer.

use oxidelta::compress::encoder::{CompressOptions, encode_all};
use oxidelta::vcdiff::decoder::decode_memory;

use crate::{CasError, Hash};

/// Produces and applies one kind of encoded delta patch.
pub(crate) trait DeltaCodec {
    /// Produces patch bytes that turn `base` into `target`.
    fn diff(&self, base: &[u8], target: &[u8]) -> Result<Vec<u8>, CasError>;

    /// Reconstructs target bytes from `patch` and `base`.
    ///
    /// The hash arguments carry context for corrupt-object errors only.
    fn apply(
        &self,
        patch: &[u8],
        base: &[u8],
        target: Hash,
        current: Hash,
        base_hash: Hash,
    ) -> Result<Vec<u8>, CasError>;
}

/// VCDIFF codec used by the existing delta envelopes.
pub(crate) struct VcdiffCodec;

impl DeltaCodec for VcdiffCodec {
    fn diff(&self, base: &[u8], target: &[u8]) -> Result<Vec<u8>, CasError> {
        let mut output = Vec::new();
        encode_all(&mut output, base, target, CompressOptions::default())
            .map_err(|err| CasError::codec(format!("vcdiff encode failed: {err}")))?;
        Ok(output)
    }

    fn apply(
        &self,
        patch: &[u8],
        base: &[u8],
        target: Hash,
        current: Hash,
        base_hash: Hash,
    ) -> Result<Vec<u8>, CasError> {
        decode_memory(patch, base).map_err(|err| {
            CasError::corrupt_reconstruction(
                target,
                current,
                base_hash,
                format!("vcdiff decode failed: {err}"),
            )
        })
    }
}
