//! Provider for the `sd` managed tool.

use super::{ArchiveLayout, ResolvedSource, ResolvedToolFetch, SourceProducer};

/// The pinned sd archives keep their published layout: the executable is
/// already named `sd`, so neither stripping nor renaming is declared.
const LAYOUT: ArchiveLayout = ArchiveLayout::none();

/// Returns the resolved tool fetch for `sd`.
#[must_use]
pub fn sources() -> ResolvedToolFetch {
    ResolvedToolFetch {
        tool_id: "sd".to_string(),
        sources: vec![
            ResolvedSource {
                os: "windows".to_string(),
                // The pinned asset is the x86_64 Windows build.
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://github.com/chmln/sd/releases/download/v1.1.0/sd-v1.1.0-x86_64-pc-windows-msvc.zip".to_string()],
                },
                expected_size: None,
                size_hint_bytes: Some(358_000),
                identity: None,
                layout: LAYOUT,
            },
            ResolvedSource {
                os: "macos".to_string(),
                // The pinned asset is the Apple Silicon (aarch64) macOS build.
                arch: "aarch64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://github.com/chmln/sd/releases/download/v1.1.0/sd-v1.1.0-aarch64-apple-darwin.tar.gz".to_string()],
                },
                expected_size: None,
                size_hint_bytes: Some(490_000),
                identity: None,
                layout: LAYOUT,
            },
            ResolvedSource {
                os: "linux".to_string(),
                // The pinned asset is the x86_64 Linux build.
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://github.com/chmln/sd/releases/download/v1.1.0/sd-v1.1.0-x86_64-unknown-linux-gnu.tar.gz".to_string()],
                },
                expected_size: None,
                size_hint_bytes: Some(480_000),
                identity: None,
                layout: LAYOUT,
            },
        ],
    }
}
