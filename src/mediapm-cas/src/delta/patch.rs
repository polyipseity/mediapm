//! Patch wrapper and delta-chain application for CAS objects.
//!
//! Patch bytes are produced and applied through the codec seam in [`super::codec`].
//! A decoded envelope supplies the codec identity for its payload.

use bytes::Bytes;

use crate::{CasError, Hash};

use super::codec::DeltaCodecId;
use super::object::StoredObject;

/// Encoded patch bytes produced by one codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeltaPatch {
    payload: Vec<u8>,
    codec: DeltaCodecId,
}

/// Owned-builder helpers for constructing new delta payloads.
impl DeltaPatch {
    /// Computes a patch with the current writer codec from `base` to `target`.
    pub(crate) fn diff(base: &[u8], target: &[u8]) -> Result<Self, CasError> {
        Self::diff_with_codec(base, target, DeltaCodecId::ReferencePrefixZstd)
    }

    /// Computes a patch with an explicitly named codec.
    pub(crate) fn diff_with_codec(
        base: &[u8],
        target: &[u8],
        codec: DeltaCodecId,
    ) -> Result<Self, CasError> {
        let payload = codec.codec().diff(base, target)?;
        Ok(Self { payload, codec })
    }

    /// Returns encoded patch bytes.
    pub(crate) fn encode(&self) -> &[u8] {
        &self.payload
    }

    /// Returns the codec that produced the payload.
    pub(crate) fn codec(&self) -> DeltaCodecId {
        self.codec
    }

    /// Reconstructs a patch wrapper from encoded payload bytes and codec identity.
    pub(crate) fn decode(bytes: &[u8], codec: DeltaCodecId) -> Self {
        Self { payload: bytes.to_vec(), codec }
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
        self.codec.codec().apply(&self.payload, base, target, current, base_hash)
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
        let patch = DeltaPatch::decode(stored_obj.payload(), stored_obj.state().codec);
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
    use crate::delta::codec::{DeltaCodec, DeltaCodecId, VcdiffCodec};
    use crate::delta::object::{DeltaState, StoredObject};
    use crate::delta::versions::legacy_v3_wire_for_tests;

    #[test]
    fn v3_vcdiff_envelope_decodes_and_reconstructs() {
        let base = b"legacy base for VCDIFF delta";
        let target = b"legacy target reconstructed with VCDIFF";
        let base_hash = Hash::from_content(base);
        let payload = VcdiffCodec.diff(base, target).expect("VCDIFF diff should encode");
        let state = DeltaState {
            base_hash,
            content_len: target.len() as u64,
            payload,
            codec: DeltaCodecId::Vcdiff,
        };
        let legacy_bytes = legacy_v3_wire_for_tests(&state);

        let stored =
            StoredObject::decode_delta(&legacy_bytes).expect("V3 envelope must remain readable");
        assert_eq!(stored.state().codec, DeltaCodecId::Vcdiff);
        let restored = DeltaPatch::decode(stored.payload(), stored.state().codec)
            .apply(base, Hash::from_content(target), Hash::from_content(target), base_hash)
            .expect("VCDIFF payload must reconstruct the target");

        assert_eq!(restored, target);
    }

    #[test]
    fn vcdiff_patch_roundtrip_reconstructs_target() {
        let base = b"hello base";
        let target = b"hello evolved target payload";

        let patch = DeltaPatch::diff_with_codec(base, target, DeltaCodecId::Vcdiff)
            .expect("diff should encode");
        let encoded = patch.encode();
        let decoded = DeltaPatch::decode(encoded, DeltaCodecId::Vcdiff);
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
        let patch = DeltaPatch::decode(&patch_bytes, DeltaCodecId::Vcdiff);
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
