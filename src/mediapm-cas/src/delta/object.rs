//! On-disk object encoding helpers for CAS entries.
//!
//! Full objects are raw bytes with no headers. Delta objects are stored in
//! `.diff` files through versioned envelopes under `delta/versions/`. This
//! module keeps a version-agnostic functional core [`DeltaState`] in
//! [`StoredObject`] and delegates all wire-format logic to `delta::versions`.

use crate::delta::codec::DeltaCodecId;
use crate::delta::versions::{decode_delta_state, encode_delta_state_with_codec};
use crate::{CasError, Hash};

/// Version-agnostic delta state used by all wire versions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaState {
    /// Base hash used for reconstruction.
    pub base_hash: Hash,
    /// Reconstructed logical content length.
    pub content_len: u64,
    /// Encoded patch payload bytes.
    pub payload: Vec<u8>,
    /// Codec that produced the payload.
    pub codec: DeltaCodecId,
}

/// Wrapper around a [`DeltaState`] for persisted delta encoding/decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredObject {
    /// Version-agnostic delta state.
    state: DeltaState,
}

impl StoredObject {
    /// Builds one delta stored object wrapper.
    pub(crate) const fn delta(
        base_hash: Hash,
        content_len: u64,
        payload: Vec<u8>,
        codec: DeltaCodecId,
    ) -> Self {
        Self { state: DeltaState { base_hash, content_len, payload, codec } }
    }

    /// Returns payload bytes.
    pub(crate) fn payload(&self) -> &[u8] {
        &self.state.payload
    }

    /// Returns a reference to the inner delta state.
    pub(crate) fn state(&self) -> &DeltaState {
        &self.state
    }

    /// Encodes this stored object's delta payload to wire format.
    ///
    /// The codec identity travels with the state, so an envelope written by
    /// this wrapper can be decoded without assuming VCDIFF.
    pub(crate) fn encode(&self) -> Vec<u8> {
        encode_delta_state_with_codec(self.state.clone(), self.state.codec)
    }

    /// Decodes one delta object from `.diff` bytes and validates invariants.
    ///
    /// Integrity checks are delegated to the versioned envelope parser,
    /// including envelope magic/version validation and embedded payload checks.
    pub(crate) fn decode_delta(bytes: &[u8]) -> Result<Self, CasError> {
        let state = decode_delta_state(bytes)?;
        Ok(Self { state })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Hash;

    #[test]
    fn diff_payload_roundtrip_preserves_delta_fields() {
        let base_hash = Hash::from_content(b"base-object");
        let payload = b"encoded-delta-payload".to_vec();
        let original = StoredObject::delta(base_hash, 42, payload.clone(), DeltaCodecId::Vcdiff);

        let encoded = original.encode();
        let decoded =
            StoredObject::decode_delta(&encoded).expect("encoded bytes should decode successfully");

        assert_eq!(decoded, original);
    }
}
