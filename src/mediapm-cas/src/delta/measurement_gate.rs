//! Realized-size measurement gate for delta codecs.
//!
//! This module exists to keep the VCDIFF writer until a measured, on-store
//! comparison shows the zstd reference-prefix codec writing smaller patches.
//! Every number comes from a V4 envelope read back from a blob store and
//! decoded through the production envelope parser, never from a similarity
//! estimate or an in-memory patch length.

use bytes::Bytes;

use crate::delta::codec::DeltaCodecId;
use crate::delta::object::StoredObject;
use crate::delta::patch::DeltaPatch;
use crate::storage::blob_store::BlobStore;
use crate::storage::blob_store::FileSystemBlobStore;
use crate::{Hash, ObjectEncoding};

/// One hermetic pair: a structured export and a target with a few edits.
fn catalogue(records: usize, edited: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for i in 0..records {
        if edited && i == 150 {
            continue;
        }
        let artist = if edited && i % 64 == 7 { "Remastered Artist" } else { "Artist" };
        let duration = 180_000 + (i * 137) % 240_000 + usize::from(edited && i % 41 == 3) * 1234;
        let extra = if edited && i == 400 { ",\"ingest\":\"2026-11-29\"" } else { "" };
        let line = format!(
            "{{\"id\":\"item-{i:05}\",\"path\":\"/library/2026/11/item-{i:05}.flac\",\"title\":\"Track {i:05}\",\"artist\":\"{artist} {}\",\"album\":\"Album {}\",\"duration_ms\":{duration},\"sample_rate\":48000,\"bit_depth\":24,\"tags\":[\"lossless\",\"archival\"]{extra}}}\n",
            i % 17,
            i % 5
        );
        out.extend_from_slice(line.as_bytes());
    }
    out
}

/// One hermetic binary pair: repeated 2 KiB frames with edited interiors.
fn binary_frames(frames: usize, edited: bool) -> Vec<u8> {
    let block: Vec<u8> = (0..2048)
        .map(|index| {
            let mut state = u64::try_from(index)
                .expect("block index fits u64")
                .wrapping_add(0x9E37_79B9_7F4A_7C15);
            state ^= state >> 29;
            u8::try_from(state & 0xFF).expect("masked to one byte")
        })
        .collect();
    let mut out = Vec::new();
    for frame in 0..frames {
        let mut bytes = block.clone();
        if edited && frame % 11 == 5 {
            for byte in bytes.iter_mut().skip(300).take(48) {
                *byte ^= 0x5A;
            }
        }
        out.extend_from_slice(&bytes);
    }
    out
}

/// Writes one codec's envelope into a real blob store and measures the payload
/// that comes back out of its stored header.
///
/// The base is stored as a full object first, so both patches are produced
/// against a base that exists in the same kind of store the optimizer reads.
async fn stored_payload(
    case: &str,
    codec: DeltaCodecId,
    base: &[u8],
    target: &[u8],
) -> (usize, Hash, Hash) {
    let dir = mediapm_utils::temp::output_dir().expect("measurement output dir");
    let blobs = FileSystemBlobStore::new(dir.path().to_path_buf()).await.expect("blob store");
    let base_hash = Hash::from_content(base);
    let target_hash = Hash::from_content(target);

    blobs
        .write(base_hash, ObjectEncoding::Full, Bytes::copy_from_slice(base))
        .await
        .expect("base object must be stored");

    let patch = DeltaPatch::diff_with_codec(base, target, codec).expect("patch must encode");
    let envelope = StoredObject::delta(
        base_hash,
        u64::try_from(target.len()).expect("target length fits u64"),
        patch.encode().to_vec(),
        codec,
    )
    .encode();
    blobs
        .write(target_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(envelope))
        .await
        .expect("delta object must be stored");

    let stored_bytes = blobs.read_delta(&target_hash).await.expect("stored envelope");
    let stored = StoredObject::decode_delta(&stored_bytes).expect("stored envelope must decode");
    assert_eq!(stored.state().codec, codec, "{case}: envelope must keep its codec tag");
    assert_eq!(stored.state().base_hash, base_hash, "{case}: envelope must name the base");
    assert_eq!(
        stored.state().content_len,
        u64::try_from(target.len()).expect("target length fits u64"),
        "{case}: envelope must carry the target length"
    );

    let restored = DeltaPatch::decode(stored.payload(), stored.state().codec)
        .apply(base, target_hash, target_hash, base_hash)
        .expect("stored patch must reconstruct the target");
    assert_eq!(restored, target, "{case}: reconstructed bytes must match the target");
    assert_eq!(Hash::from_content(&restored), target_hash, "{case}: target hash must match");

    (stored.payload().len(), base_hash, target_hash)
}

#[cfg(test)]
mod tests {
    use super::{binary_frames, catalogue, stored_payload};
    use crate::delta::codec::DeltaCodecId;

    /// The gate prints realized stored payloads for both codecs on the same
    /// pairs and fails when zstd does not beat VCDIFF per case and in total.
    #[tokio::test]
    async fn realized_stored_payload_zstd_beats_vcdiff_on_matching_pairs() {
        let mut cases = Vec::new();
        let text_base = catalogue(400, false);
        let text_target = catalogue(400, true);
        cases.push(("structured_text", text_base, text_target));
        let binary_base = binary_frames(32, false);
        let binary_target = binary_frames(32, true);
        cases.push(("binary_frames", binary_base, binary_target));

        let mut vcdiff_total = 0;
        let mut zstd_total = 0;
        for (case, base, target) in cases {
            let (vcdiff, vcdiff_base, target_hash) =
                stored_payload(case, DeltaCodecId::Vcdiff, &base, &target).await;
            let (zstd, zstd_base, zstd_target_hash) =
                stored_payload(case, DeltaCodecId::ReferencePrefixZstd, &base, &target).await;
            assert_eq!(vcdiff_base, zstd_base, "{case}: both codecs must use the same base");
            assert_eq!(target_hash, zstd_target_hash, "{case}: both codecs must use the target");
            let winner = if zstd < vcdiff { "ReferencePrefixZstd" } else { "Vcdiff" };
            println!(
                "case={case} base_len={} target_len={} vcdiff_payload={vcdiff} zstd_payload={zstd} winner={winner} target={target_hash}",
                base.len(),
                target.len()
            );
            assert!(zstd < vcdiff, "{case}: zstd stored payload {zstd} must beat VCDIFF {vcdiff}");
            vcdiff_total += vcdiff;
            zstd_total += zstd;
        }
        let winner = if zstd_total < vcdiff_total { "ReferencePrefixZstd" } else { "Vcdiff" };
        println!(
            "total_vcdiff_payload={vcdiff_total} total_zstd_payload={zstd_total} winner={winner}"
        );
        assert!(
            zstd_total < vcdiff_total,
            "zstd must beat VCDIFF on the stored payloads: {zstd_total} >= {vcdiff_total}"
        );
    }
}
