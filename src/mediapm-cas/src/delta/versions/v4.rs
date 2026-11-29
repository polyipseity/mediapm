//! V4 binary wire format for delta objects.
//!
//! V4 is V3 with one codec tag byte inserted after the fixed metadata block.
//! The tag tells the reader which codec produced the payload, so an old
//! VCDIFF delta is not decoded as a newer zstd patch. `diff_hash` covers the
//! tag byte followed by the payload; changing the tag without rehashing fails
//! validation.
//!
//! Layout:
//! `magic_with_embedded_version[8] | content_len[8] | diff_hash[32] | codec_tag[1] | base_hash[...] | payload[...]`
//!
//! Hash encoding/decoding is delegated to `rust-multihash` through
//! [`crate::Hash`] helpers. No manual varint parsing is performed here.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! See `versions/mod.rs` for the canonical versions policy. This file must not
//! import unversioned structs from outside `versions/`.

use zerocopy::little_endian::U64 as Le64;
use zerocopy::{FromBytes, Immutable, KnownLayout};

use super::v3::DeltaStateV3;
use crate::{CasError, Hash};

/// Magic marker for V4 delta envelopes.
///
/// The `CASDLT` prefix stands for **Content-Addressed Storage Delta**; the
/// final two bytes are a little-endian `u16` version.
///
/// DO NOT REMOVE: In the fat future when there are more than 65535 versions,
/// we use 0 for both bytes to represent the version, and we will at that time
/// find a better way to represent the version.
pub(crate) const DIFF_STORAGE_MAGIC: &[u8; 8] = b"CASDLT\x04\x00";

/// Codec identity encoded in a V4 envelope.
///
/// The values are local to this wire version. `versions/mod.rs` bridges them
/// to the runtime codec enum; this module never imports that enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodecTagV4 {
    /// Original VCDIFF payload.
    Vcdiff,
    /// zstd payload that uses the base object as its dictionary.
    ReferencePrefixZstd,
}

impl CodecTagV4 {
    /// Parses one codec tag byte, rejecting values this version does not define.
    pub(crate) fn from_byte(byte: u8) -> Result<Self, CasError> {
        match byte {
            1 => Ok(Self::Vcdiff),
            2 => Ok(Self::ReferencePrefixZstd),
            other => Err(CasError::corrupt_object(format!(
                "delta envelope: V4 unknown codec tag {other}"
            ))),
        }
    }

    /// Returns the wire byte for this tag.
    pub(crate) const fn as_byte(self) -> u8 {
        match self {
            Self::Vcdiff => 1,
            Self::ReferencePrefixZstd => 2,
        }
    }
}

/// Hashes the tag byte together with the payload it selects.
fn bound_diff_hash(codec_tag: CodecTagV4, payload: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&[codec_tag.as_byte()]);
    hasher.update(payload);
    *hasher.finalize().as_bytes()
}

/// Version-local delta state for V4 wire semantics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeltaStateV4 {
    /// Base hash used for reconstruction.
    pub(crate) base_hash: Hash,
    /// Reconstructed logical content length.
    pub(crate) content_len: u64,
    /// blake3 hash of the codec tag byte followed by the payload.
    pub(crate) diff_hash: [u8; 32],
    /// Codec that produced the patch payload.
    pub(crate) codec_tag: CodecTagV4,
    /// Encoded patch payload bytes.
    pub(crate) payload: Vec<u8>,
}

/// On-disk V4 envelope model.
#[derive(Debug, Clone)]
pub(crate) struct V4Envelope {
    /// Base hash (variable length, parsed as multihash bytes).
    pub(crate) base_hash: Hash,
    /// Reconstructed content length.
    pub(crate) content_len: u64,
    /// blake3 hash of the codec tag byte followed by the payload.
    pub(crate) diff_hash: [u8; 32],
    /// Codec that produced the patch payload.
    pub(crate) codec_tag: CodecTagV4,
    /// Encoded patch payload bytes.
    pub(crate) payload: Vec<u8>,
}

/// Fixed-size metadata block at the start of a V4 envelope.
#[derive(FromBytes, KnownLayout, Immutable, Debug)]
#[repr(C, packed)]
struct V4Metadata {
    _magic: [u8; 8],
    content_len: Le64,
    diff_hash: [u8; 32],
    codec_tag: u8,
}

impl V4Metadata {
    const SIZE: usize = std::mem::size_of::<V4Metadata>();
}

/// Minimum bytes for a potentially valid V4 envelope.
///
/// Minimal multihash is 3 bytes: code-varint(1) + size-varint(1) + digest(1).
const V4_MIN_SIZE: usize = V4Metadata::SIZE + 3;

/// Parse/validate/encode helpers for V4 delta envelopes.
impl V4Envelope {
    /// Parses V4 envelope bytes into structured fields.
    ///
    /// The caller must already validate magic-embedded-version dispatch.
    pub(crate) fn parse(bytes: &[u8]) -> Result<V4Envelope, CasError> {
        if bytes.len() < V4_MIN_SIZE {
            return Err(CasError::corrupt_object(
                "delta envelope: buffer too short for V4 minimum",
            ));
        }

        // SAFETY: size check above guarantees at least V4Metadata fits.
        let meta = V4Metadata::ref_from_bytes(&bytes[..V4Metadata::SIZE])
            .map_err(|_| CasError::corrupt_object("delta envelope: V4 metadata alignment error"))?;

        let content_len = meta.content_len.get();
        let diff_hash = meta.diff_hash;
        let codec_tag = CodecTagV4::from_byte(meta.codec_tag)?;

        let remaining = &bytes[V4Metadata::SIZE..];
        let (base_hash, hash_len) = super::parse_multihash_from_bytes(remaining)
            .map_err(|e| CasError::corrupt_object(format!("delta envelope: V4 base_hash: {e}")))?;

        let payload = remaining[hash_len..].to_vec();

        Ok(V4Envelope { base_hash, content_len, diff_hash, codec_tag, payload })
    }

    /// Validates the [`diff_hash`](Self::diff_hash):
    /// `blake3(tag || payload) == diff_hash`.
    pub(crate) fn validate(&self) -> Result<(), CasError> {
        let computed = bound_diff_hash(self.codec_tag, &self.payload);
        if computed != self.diff_hash {
            return Err(CasError::corrupt_object(
                "delta envelope: V4 diff_hash mismatch: codec tag or payload corrupted or tampered",
            ));
        }
        Ok(())
    }

    /// Encodes this envelope into bytes.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            V4Metadata::SIZE + self.base_hash.storage_bytes().len() + self.payload.len(),
        );
        buf.extend_from_slice(DIFF_STORAGE_MAGIC);
        buf.extend_from_slice(&self.content_len.to_le_bytes());
        buf.extend_from_slice(&self.diff_hash);
        buf.push(self.codec_tag.as_byte());
        buf.extend_from_slice(&self.base_hash.storage_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }

    /// Builds an envelope from content parameters, computing the payload hash.
    pub(crate) fn from_parts(
        base_hash: Hash,
        content_len: u64,
        codec_tag: CodecTagV4,
        payload: Vec<u8>,
    ) -> Self {
        let diff_hash = bound_diff_hash(codec_tag, &payload);
        V4Envelope { base_hash, content_len, diff_hash, codec_tag, payload }
    }
}

/// V3 → V4 migration: preserves the payload and records VCDIFF as the codec
/// because V3 payloads have no other codec identity. V3's payload-only hash is
/// recomputed so the new tag is covered.
impl From<DeltaStateV3> for DeltaStateV4 {
    fn from(v3: DeltaStateV3) -> Self {
        let diff_hash = bound_diff_hash(CodecTagV4::Vcdiff, &v3.payload);
        DeltaStateV4 {
            base_hash: v3.base_hash,
            content_len: v3.content_len,
            diff_hash,
            codec_tag: CodecTagV4::Vcdiff,
            payload: v3.payload,
        }
    }
}

impl From<V4Envelope> for DeltaStateV4 {
    fn from(envelope: V4Envelope) -> Self {
        DeltaStateV4 {
            base_hash: envelope.base_hash,
            content_len: envelope.content_len,
            diff_hash: envelope.diff_hash,
            codec_tag: envelope.codec_tag,
            payload: envelope.payload,
        }
    }
}

impl From<DeltaStateV4> for V4Envelope {
    fn from(state: DeltaStateV4) -> Self {
        V4Envelope {
            base_hash: state.base_hash,
            content_len: state.content_len,
            diff_hash: state.diff_hash,
            codec_tag: state.codec_tag,
            payload: state.payload,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A V4 envelope must refuse a codec tag it does not define instead of
    /// trying to apply payload bytes with the wrong decoder.
    #[test]
    fn v4_rejects_unknown_codec_tag() {
        let envelope = V4Envelope::from_parts(
            Hash::from_content(b"base"),
            3,
            CodecTagV4::ReferencePrefixZstd,
            vec![1, 2, 3],
        );
        let mut bytes = envelope.encode();
        bytes[48] = 0x7f;

        let error = V4Envelope::parse(&bytes).expect_err("unknown codec tag must be rejected");
        assert!(matches!(error, CasError::CorruptObject { .. }));
        assert!(
            error.to_string().contains("unknown codec tag"),
            "error must name the rejected tag: {error}"
        );
    }

    /// Flipping a valid tag byte must fail validation even when the payload
    /// bytes are untouched, so the tag cannot be switched to another decoder.
    #[test]
    fn v4_rejects_a_tag_changed_without_rehashing() {
        let envelope = V4Envelope::from_parts(
            Hash::from_content(b"tag switch base"),
            5,
            CodecTagV4::Vcdiff,
            b"patch".to_vec(),
        );
        let mut bytes = envelope.encode();
        bytes[48] = CodecTagV4::ReferencePrefixZstd.as_byte();

        let parsed = V4Envelope::parse(&bytes).expect("the replacement tag must be a known one");
        let error = parsed.validate().expect_err("a tag swap must fail the bound diff_hash check");
        assert!(matches!(error, CasError::CorruptObject { .. }));
        assert!(
            error.to_string().contains("diff_hash mismatch"),
            "error must name the failed hash: {error}"
        );
    }

    /// Migrating V3 state must hash the implicit VCDIFF tag with the payload,
    /// because V3's payload-only hash would leave the new tag unauthenticated.
    #[test]
    fn v3_to_v4_migration_hashes_the_vcdiff_tag_with_the_payload() {
        let payload = b"legacy payload".to_vec();
        let v3 = DeltaStateV3 {
            base_hash: Hash::from_content(b"migration base"),
            content_len: 7,
            diff_hash: *blake3::hash(&payload).as_bytes(),
            payload: payload.clone(),
        };

        let v4 = DeltaStateV4::from(v3);
        let mut bound = vec![CodecTagV4::Vcdiff.as_byte()];
        bound.extend_from_slice(&payload);
        let expected = *blake3::hash(&bound).as_bytes();

        assert_eq!(v4.diff_hash, expected);
        V4Envelope::from(v4).validate().expect("migrated state must carry a bound hash");
    }

    /// The tag has to survive an encode/parse round trip or a new zstd payload
    /// would come back labelled as VCDIFF.
    #[test]
    fn v4_roundtrip_preserves_the_codec_tag() {
        let envelope = V4Envelope::from_parts(
            Hash::from_content(b"roundtrip base"),
            42,
            CodecTagV4::ReferencePrefixZstd,
            b"payload bytes".to_vec(),
        );

        let bytes = envelope.encode();
        let parsed = V4Envelope::parse(&bytes).expect("V4 envelope must parse");
        parsed.validate().expect("payload hash must match");

        assert_eq!(parsed.codec_tag, CodecTagV4::ReferencePrefixZstd);
        assert_eq!(parsed.base_hash, envelope.base_hash);
        assert_eq!(parsed.content_len, 42);
        assert_eq!(parsed.payload, b"payload bytes");
    }

    /// Migrating V3 state keeps its payload hash and makes its implicit codec
    /// identity explicit.
    #[test]
    fn v3_to_v4_migration_labels_the_payload_vcdiff() {
        let v3 = DeltaStateV3 {
            base_hash: Hash::from_content(b"migration base"),
            content_len: 7,
            diff_hash: *blake3::hash(b"legacy payload").as_bytes(),
            payload: b"legacy payload".to_vec(),
        };

        let v4 = DeltaStateV4::from(v3.clone());

        assert_eq!(v4.codec_tag, CodecTagV4::Vcdiff);
        assert_eq!(v4.payload, v3.payload);
    }
}
