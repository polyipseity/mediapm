//! EBML CRC-32 maintenance.
//!
//! RFC 8794 §14.2 ("Considerations when Updating Elements with Cyclic
//! Redundancy Check"): when a descendant of a master element that carries a
//! CRC-32 changes, the CRC-32 MUST be verified before the change and MUST be
//! updated afterwards. RFC 9559 §6.2 asks every top-level element to carry one.
//! `ffmpeg` writes one into `Info`, so every edit of `Info` must recompute it.

use anyhow::{anyhow, bail};

use super::matroska::{CRC32_ID, ElementHeader, read_element_header};

/// Byte width of the CRC-32 value EBML stores: a 32-bit unsigned integer.
const CRC32_VALUE_LEN: usize = 4;

/// Computes the EBML CRC-32: IEEE CRC-32, initial value `0xFFFFFFFF`,
/// reflected output, little-endian storage.
pub(crate) fn crc32_of(data: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

/// Outcome of comparing a parent element's stored CRC-32 with its contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Crc32Status {
    /// Whether the parent's first child is a CRC-32 element.
    pub present: bool,
    /// Whether the stored value matches the computed one. Always `false` when
    /// [`Self::present`] is `false`, because there is no stored value to match.
    pub valid: bool,
}

/// Returns the parent's first child when it is a well-formed CRC-32 element.
///
/// RFC 8794 §11.3.1 requires the CRC-32 element to be the first child ordered
/// by EBML ID, so only the first child is examined. `Ok(None)` means the parent
/// carries no CRC-32; a malformed CRC-32 element is an error.
fn find_crc32(file_bytes: &[u8], parent: &ElementHeader) -> anyhow::Result<Option<ElementHeader>> {
    if parent.data_start >= parent.data_end {
        return Ok(None);
    }
    let Some(first) = read_element_header(file_bytes, parent.data_start, parent.data_end) else {
        bail!("element 0x{:X} has children but its first child header cannot be read", parent.id);
    };
    if first.id != CRC32_ID {
        return Ok(None);
    }
    let value_len = first.data_end.saturating_sub(first.data_start);
    if first.unknown_size || value_len != CRC32_VALUE_LEN {
        bail!(
            "element 0x{:X} carries a CRC-32 child with a {value_len}-byte value; \
             EBML requires exactly {CRC32_VALUE_LEN} bytes",
            parent.id
        );
    }
    Ok(Some(first))
}

/// CRC of every byte the parent stores after its CRC-32 child.
///
/// The CRC-32 element is the parent's first child, so the covered range is the
/// rest of the parent's data: RFC 8794 §11.3.1 defines the checksum over the
/// parent's data except the CRC-32 element itself.
fn computed_crc32(file_bytes: &[u8], parent: &ElementHeader, crc: &ElementHeader) -> u32 {
    crc32_of(&file_bytes[crc.data_end..parent.data_end])
}

/// The value the CRC-32 child stores, decoded from four little-endian bytes.
fn stored_crc32(file_bytes: &[u8], crc: &ElementHeader) -> u32 {
    let mut value = [0_u8; CRC32_VALUE_LEN];
    value.copy_from_slice(&file_bytes[crc.data_start..crc.data_end]);
    u32::from_le_bytes(value)
}

/// Rewrites the parent's CRC-32 child to match the parent's current contents.
///
/// Only the four checksum bytes change. The parent must already carry a
/// well-formed CRC-32 first child; an element without one is an error, because
/// silently adding a child would move every offset the parent records.
pub(crate) fn rewrite_crc32(file_bytes: &mut [u8], parent: &ElementHeader) -> anyhow::Result<()> {
    let crc = find_crc32(file_bytes, parent)?
        .ok_or_else(|| anyhow!("element 0x{:X} carries no CRC-32 child to update", parent.id))?;
    let computed = computed_crc32(file_bytes, parent, &crc);
    file_bytes[crc.data_start..crc.data_end].copy_from_slice(&computed.to_le_bytes());
    Ok(())
}

/// Compares the parent's stored CRC-32 against its current contents.
///
/// A parent without a CRC-32 child reports `present: false`; only a parent that
/// stores one can report `valid: true`.
pub(crate) fn crc32_status(
    file_bytes: &[u8],
    parent: &ElementHeader,
) -> anyhow::Result<Crc32Status> {
    let Some(crc) = find_crc32(file_bytes, parent)? else {
        return Ok(Crc32Status { present: false, valid: false });
    };
    Ok(Crc32Status {
        present: true,
        valid: stored_crc32(file_bytes, &crc) == computed_crc32(file_bytes, parent, &crc),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtins::media_tag_edit::matroska::{CRC32_ID, ElementHeader, read_element_header};

    /// Parent master element ID for the fixtures; four bytes wide, so the
    /// header encoding below is exercised at its widest case.
    const PARENT_ID: u32 = 0x1549_A966;
    /// Leaf child element ID for the fixtures; two bytes wide.
    const CHILD_ID: u32 = 0x7373;

    /// Encodes an EBML element ID the way `read_element_id` decodes it:
    /// the width is fixed by the ID's magnitude, not by its value's byte
    /// length.
    fn encode_id(id: u32) -> Vec<u8> {
        let len = if id >= 0x1000_0000 {
            4
        } else if id >= 0x0020_0000 {
            3
        } else if id >= 0x4000 {
            2
        } else {
            1
        };
        (0..len)
            .rev()
            .map(|i| u8::try_from((id >> (i * 8)) & 0xFF).expect("masked ID byte fits in u8"))
            .collect()
    }

    /// Encodes an element size as the shortest VINT that can hold it.
    fn encode_size(value: u64) -> Vec<u8> {
        let len = if value <= 126 {
            1
        } else if value <= 16_382 {
            2
        } else if value <= 2_097_150 {
            3
        } else if value <= 268_435_454 {
            4
        } else if value <= 34_359_738_366 {
            5
        } else if value <= 4_398_046_511_102 {
            6
        } else if value <= 562_949_953_421_310 {
            7
        } else {
            8
        };
        let mut bytes = vec![0_u8; len];
        for i in (0..len).rev() {
            bytes[i] =
                u8::try_from((value >> (i * 8)) & 0xFF).expect("masked size byte fits in u8");
        }
        bytes[0] |= 1_u8 << (8 - len);
        bytes
    }

    /// Encodes one complete element: ID, size, then body.
    fn element(id: u32, data: &[u8]) -> Vec<u8> {
        let mut out = encode_id(id);
        out.extend(encode_size(u64::try_from(data.len()).expect("fixture fits in u64")));
        out.extend_from_slice(data);
        out
    }

    /// Builds a parent master element whose first child is a CRC-32 element
    /// holding `crc_value`, followed by one leaf child holding `payload`.
    fn parent_with_crc(crc_value: [u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut children = element(CRC32_ID, &crc_value);
        children.extend_from_slice(&element(CHILD_ID, payload));
        element(PARENT_ID, &children)
    }

    /// Reads the fixture's parent header from offset zero.
    fn parent_of(bytes: &[u8]) -> ElementHeader {
        read_element_header(bytes, 0, bytes.len()).expect("fixture parent header")
    }

    /// Reads the parent's first child, which every fixture with a CRC places
    /// at the parent's data start.
    fn crc_child(bytes: &[u8], parent: &ElementHeader) -> ElementHeader {
        read_element_header(bytes, parent.data_start, parent.data_end)
            .expect("fixture CRC-32 child header")
    }

    #[test]
    fn crc32_matches_the_known_value_for_an_empty_buffer() {
        // IEEE CRC-32 with initial value 0xFFFFFFFF, little-endian storage.
        assert_eq!(crc32_of(b""), 0);
    }

    #[test]
    fn crc32_of_a_known_vector_matches_the_ieee_value() {
        // "123456789" -> 0xCBF43926 is the canonical IEEE CRC-32 check value.
        assert_eq!(crc32_of(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn rewrite_crc32_updates_the_stored_value_and_nothing_else() {
        let mut bytes = parent_with_crc([0xDE, 0xAD, 0xBE, 0xEF], b"payload");
        let parent = parent_of(&bytes);
        let crc = crc_child(&bytes, &parent);
        let before = bytes.clone();
        // CRC-32 of the encoded child element 0x7373 holding b"payload".
        let expected: u32 = 0xB164_9055;

        rewrite_crc32(&mut bytes, &parent).expect("rewrite CRC-32");

        assert_eq!(&bytes[crc.data_start..crc.data_end], &expected.to_le_bytes()[..]);
        assert_eq!(bytes[..crc.data_start], before[..crc.data_start]);
        assert_eq!(bytes[crc.data_end..], before[crc.data_end..]);
    }

    #[test]
    fn crc32_status_reports_a_stale_checksum_as_invalid() {
        // Same fixture, mutated after the CRC was computed.
        let mut bytes = parent_with_crc([0xDE, 0xAD, 0xBE, 0xEF], b"payload");
        let parent = parent_of(&bytes);

        let stale = crc32_status(&bytes, &parent).expect("status");
        assert!(stale.present);
        assert!(!stale.valid);

        rewrite_crc32(&mut bytes, &parent).expect("rewrite CRC-32");
        let fresh = crc32_status(&bytes, &parent).expect("status");
        assert!(fresh.present);
        assert!(fresh.valid);

        let crc = crc_child(&bytes, &parent);
        bytes[crc.data_end + 1] ^= 0x01;
        let mutated = crc32_status(&bytes, &parent).expect("status");
        assert!(mutated.present);
        assert!(!mutated.valid);
    }

    #[test]
    fn crc32_status_reports_an_element_without_a_checksum_as_absent() {
        let bytes = element(PARENT_ID, &element(CHILD_ID, b"payload"));
        let parent = parent_of(&bytes);

        let status = crc32_status(&bytes, &parent).expect("status");
        assert!(!status.present);
        assert!(!status.valid);

        let mut copy = bytes.clone();
        assert!(rewrite_crc32(&mut copy, &parent).is_err());
    }

    #[test]
    fn crc32_status_reports_an_empty_parent_as_absent() {
        let bytes = element(PARENT_ID, &[]);
        let parent = parent_of(&bytes);

        let status = crc32_status(&bytes, &parent).expect("status");
        assert!(!status.present);
        assert!(!status.valid);
    }

    #[test]
    fn crc32_child_with_wrong_width_is_rejected() {
        let mut children = element(CRC32_ID, &[0x00, 0x01, 0x02]);
        children.extend_from_slice(&element(CHILD_ID, b"payload"));
        let bytes = element(PARENT_ID, &children);
        let parent = parent_of(&bytes);

        let err = crc32_status(&bytes, &parent).expect_err("3-byte CRC must be rejected");
        assert!(err.to_string().contains("exactly 4 bytes"), "{err}");
    }
}
