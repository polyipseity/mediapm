//! Patch wrapper and delta-chain application for CAS objects.
//!
//! Patch bytes are produced and applied through the codec seam in [`codec`];
//! existing delta envelopes carry VCDIFF payloads.

use bytes::Bytes;

use crate::{CasError, Hash};

use super::codec::{DeltaCodec, VcdiffCodec};
use super::object::StoredObject;

/// Encoded patch bytes produced by one codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeltaPatch {
    payload: Vec<u8>,
}

/// Owned-builder helpers for constructing new delta payloads.
impl DeltaPatch {
    /// Computes a VCDIFF patch from `base` to `target`.
    pub(crate) fn diff(base: &[u8], target: &[u8]) -> Result<Self, CasError> {
        let payload = VcdiffCodec.diff(base, target)?;
        Ok(Self { payload })
    }

    /// Returns encoded patch bytes.
    pub(crate) fn encode(&self) -> &[u8] {
        &self.payload
    }

    /// Reconstructs a patch wrapper from encoded payload bytes.
    pub(crate) fn decode(bytes: &[u8]) -> Self {
        Self { payload: bytes.to_vec() }
    }

    /// Applies this patch to `base` and returns reconstructed target bytes.
    ///
    /// The `target`, `current`, and `base_hash` parameters provide hash context
    /// for error reporting when delta decode fails during reconstruction.
    ///
    /// # Errors
    /// Returns [`CasError::CorruptObject`] when patch decoding/apply fails,
    /// indicating the encoded delta payload is invalid for the provided base.
    pub(crate) fn apply(
        &self,
        base: &[u8],
        target: Hash,
        current: Hash,
        base_hash: Hash,
    ) -> Result<Vec<u8>, CasError> {
        VcdiffCodec.apply(&self.payload, base, target, current, base_hash)
    }
}
/// Apply collected delta envelopes in reverse order (innermost-first) to
/// reconstruct the original full payload from a delta chain.
///
/// `base_data` is the full-encoded root bytes found at the base of the chain.
/// `chain` is consumed from innermost delta outward.
///
/// Returns the fully reconstructed bytes or a [`CasError::CorruptObject`] if
/// any delta envelope or VCDIFF patch is invalid.
pub(crate) fn apply_delta_chain(
    mut base_data: Bytes,
    chain: &mut Vec<(Hash, Bytes)>,
    mut current: Hash,
) -> Result<Bytes, CasError> {
    while let Some((dep_hash, dep_data)) = chain.pop() {
        let stored_obj =
            StoredObject::decode_delta(&dep_data).map_err(|e| CasError::CorruptObject {
                hash: Some(dep_hash),
                details: format!("failed to decode delta envelope during chain resolution: {e}"),
            })?;
        let vcdiff = stored_obj.payload();
        let patch = DeltaPatch::decode(vcdiff);
        base_data =
            Bytes::from(patch.apply(&base_data, dep_hash, dep_hash, current).map_err(|e| {
                CasError::CorruptObject {
                    hash: Some(dep_hash),
                    details: format!("failed to apply delta chain step: {e}"),
                }
            })?);
        current = dep_hash;
    }
    Ok(base_data)
}
#[cfg(test)]
mod tests {
    use super::DeltaPatch;
    use crate::Hash;

    #[test]
    fn vcdiff_patch_roundtrip_reconstructs_target() {
        let base = b"hello base";
        let target = b"hello evolved target payload";

        let patch = DeltaPatch::diff(base, target).expect("diff should encode");
        let encoded = patch.encode();
        let decoded = DeltaPatch::decode(encoded);
        let restored = decoded
            .apply(
                base,
                Hash::from_content(b"target"),
                Hash::from_content(b"current"),
                Hash::from_content(b"base"),
            )
            .expect("apply should reconstruct target");

        assert_eq!(restored, target);
    }

    #[test]
    fn vcdiff_codec_round_trips_a_patch_through_the_trait() {
        use crate::delta::codec::{DeltaCodec, VcdiffCodec};

        let base = b"base for the codec seam";
        let target = b"target reached through the codec trait";
        let patch = VcdiffCodec.diff(base, target).expect("codec should produce a patch");
        let restored = VcdiffCodec
            .apply(
                &patch,
                base,
                Hash::from_content(target),
                Hash::from_content(target),
                Hash::from_content(base),
            )
            .expect("codec should reconstruct target");

        assert_eq!(restored, target);
    }

    #[test]
    fn delta_patch_applies_a_payload_produced_by_the_codec_trait() {
        use crate::delta::codec::{DeltaCodec, VcdiffCodec};

        let base = b"shared base for both patch paths";
        let target = b"target produced by the codec trait";
        let patch_bytes = VcdiffCodec.diff(base, target).expect("codec should produce a patch");
        let patch = DeltaPatch::decode(&patch_bytes);
        let restored = patch
            .apply(
                base,
                Hash::from_content(target),
                Hash::from_content(target),
                Hash::from_content(base),
            )
            .expect("patch wrapper should apply a codec-produced payload");

        assert_eq!(restored, target);
    }
}
