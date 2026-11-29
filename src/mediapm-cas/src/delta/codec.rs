//! Patch codec seam for CAS deltas.
//!
//! [`DeltaCodec`] owns patch production and application. Storage call sites
//! work through [`DeltaPatch`](super::patch::DeltaPatch), which delegates to a
//! codec defined here, so a second codec does not require changes to the
//! optimizer. Writer selection stays with the versioned envelope layer.

use oxidelta::compress::encoder::{CompressOptions, encode_all};
use oxidelta::vcdiff::decoder::decode_memory;

use crate::{CasError, Hash};

/// Identity of the codec that produced a stored delta payload.
///
/// The value is version-agnostic. Versioned envelopes own the wire byte for a
/// codec and bridge it to this type at the versions boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeltaCodecId {
    /// The original oxidelta VCDIFF payload.
    Vcdiff,
    /// zstd compression with the reference object as dictionary.
    ReferencePrefixZstd,
}

impl DeltaCodecId {
    /// Returns the implementation for this identity.
    pub(crate) fn codec(self) -> &'static dyn DeltaCodec {
        match self {
            Self::Vcdiff => &VcdiffCodec,
            Self::ReferencePrefixZstd => &reference_prefix_delta::ReferencePrefixDelta,
        }
    }
}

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

/// zstd dictionary codec selected through [`DeltaCodecId`].
mod reference_prefix_delta {
    use std::io::Read;

    use zstd::bulk::Compressor;
    use zstd::stream::read::Decoder;

    use super::{CasError, DeltaCodec, Hash};

    /// Compression level for reference-prefixed patches, chosen for size parity.
    ///
    /// Decoding cost does not depend on this level, and patch production runs
    /// off the read path.
    const LEVEL: i32 = 19;

    /// zstd bounds for `windowLog` on every supported platform.
    ///
    /// See `ZSTD_WINDOWLOG_MIN` and `ZSTD_WINDOWLOG_MAX_32` in zstd.h: the
    /// minimum is 10 and the 32-bit maximum is 30.
    const MIN_WINDOW_LOG: u32 = 10;
    const MAX_WINDOW_LOG: u32 = 30;

    /// Returns a window log whose window covers the base and target together.
    ///
    /// A dictionary-backed match can start at any offset in the base, so the
    /// window has to span more than the target alone.
    fn window_log(base_len: usize, target_len: usize) -> u32 {
        let combined = (base_len as u64).saturating_add(target_len as u64);
        let needed_bits = if combined <= 1 { 0 } else { 64 - (combined - 1).leading_zeros() };
        needed_bits.clamp(MIN_WINDOW_LOG, MAX_WINDOW_LOG)
    }

    /// zstd codec that treats the reference object as a dictionary.
    ///
    /// Long-distance matching lets the compressor reach matches anywhere in the
    /// dictionary. The decoder accepts the full supported window because the
    /// patch bytes do not carry the original target length.
    pub(super) struct ReferencePrefixDelta;

    impl DeltaCodec for ReferencePrefixDelta {
        fn diff(&self, base: &[u8], target: &[u8]) -> Result<Vec<u8>, CasError> {
            let mut compressor = Compressor::with_dictionary(LEVEL, base)
                .map_err(|err| CasError::codec(format!("zstd dictionary setup failed: {err}")))?;
            compressor.long_distance_matching(true).map_err(|err| {
                CasError::codec(format!("zstd long-distance setup failed: {err}"))
            })?;
            compressor
                .window_log(window_log(base.len(), target.len()))
                .map_err(|err| CasError::codec(format!("zstd window setup failed: {err}")))?;
            compressor
                .compress(target)
                .map_err(|err| CasError::codec(format!("zstd encode failed: {err}")))
        }

        fn apply(
            &self,
            patch: &[u8],
            base: &[u8],
            target: Hash,
            current: Hash,
            base_hash: Hash,
        ) -> Result<Vec<u8>, CasError> {
            let corrupt = |detail: String| {
                CasError::corrupt_reconstruction(target, current, base_hash, detail)
            };
            let mut decoder = Decoder::with_dictionary(patch, base)
                .map_err(|err| corrupt(format!("zstd dictionary setup failed: {err}")))?;
            decoder
                .window_log_max(MAX_WINDOW_LOG)
                .map_err(|err| corrupt(format!("zstd window setup failed: {err}")))?;
            let mut restored = Vec::new();
            decoder
                .read_to_end(&mut restored)
                .map_err(|err| corrupt(format!("zstd decode failed: {err}")))?;
            Ok(restored)
        }
    }
}

#[cfg(test)]
mod tests {
    use zstd::bulk::Compressor;
    use zstd::zstd_safe::CParameter;

    use super::{DeltaCodec, reference_prefix_delta::ReferencePrefixDelta};
    use crate::{CasError, Hash};

    fn deterministic_bytes(len: usize, seed: u32) -> Vec<u8> {
        let mut state = seed;
        (0..len)
            .map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (state >> 16).to_le_bytes()[0]
            })
            .collect()
    }

    fn real_sized_pair() -> (Vec<u8>, Vec<u8>) {
        let mut target = deterministic_bytes(1024 * 1024, 0x1234_5678);
        let edited = deterministic_bytes(64 * 1024, 0x8765_4321);
        target[200_000..200_000 + edited.len()].copy_from_slice(&edited);
        (deterministic_bytes(1024 * 1024, 0x1234_5678), target)
    }

    #[test]
    fn reference_prefix_delta_emits_identical_bytes_for_identical_inputs() {
        let (base, target) = real_sized_pair();

        let first = ReferencePrefixDelta.diff(&base, &target).expect("first diff should encode");
        let second = ReferencePrefixDelta.diff(&base, &target).expect("second diff should encode");

        assert!(first.len() > 1024, "patch should encode a real-sized pair");
        assert_eq!(first, second);
    }

    #[test]
    fn reference_prefix_delta_reconstructs_a_real_sized_target() {
        let (base, target) = real_sized_pair();
        let patch = ReferencePrefixDelta.diff(&base, &target).expect("diff should encode");

        let restored = ReferencePrefixDelta
            .apply(
                &patch,
                &base,
                Hash::from_content(&target),
                Hash::from_content(&target),
                Hash::from_content(&base),
            )
            .expect("apply should reconstruct target");

        assert_eq!(restored, target);
    }

    #[test]
    fn reference_prefix_delta_reports_a_truncated_patch_as_corrupt() {
        let (base, target) = real_sized_pair();
        let patch = ReferencePrefixDelta.diff(&base, &target).expect("diff should encode");
        let truncated = &patch[..patch.len() / 2];

        let result = ReferencePrefixDelta.apply(
            truncated,
            &base,
            Hash::from_content(&target),
            Hash::from_content(&target),
            Hash::from_content(&base),
        );

        assert!(matches!(result, Err(CasError::CorruptObject { .. })));
    }

    #[test]
    fn reference_prefix_delta_reaches_a_dictionary_region_beyond_a_small_window() {
        let marker = deterministic_bytes(4096, 0xdead_beef);
        let mut base = deterministic_bytes(1024 * 1024, 0xa5a5_1234);
        base[..marker.len()].copy_from_slice(&marker);
        let mut target = marker.clone();
        target.extend_from_slice(&deterministic_bytes(256 * 1024, 0x1357_9bdf));

        let mut limited = Compressor::with_dictionary(19, &base).expect("reference compressor");
        limited
            .set_parameter(CParameter::EnableLongDistanceMatching(false))
            .expect("disable long-distance matching");
        limited.set_parameter(CParameter::WindowLog(10)).expect("limit window to 1 KiB");
        let limited_patch = limited.compress(&target).expect("reference patch");
        let patch = ReferencePrefixDelta.diff(&base, &target).expect("codec patch");

        assert!(
            patch.len() + marker.len() / 2 < limited_patch.len(),
            "codec patch {} should match the early dictionary region; limited patch {}",
            patch.len(),
            limited_patch.len()
        );
    }
}
