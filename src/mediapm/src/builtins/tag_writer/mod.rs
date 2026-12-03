//! Tag-writer builtin: a typed, list-preserving hand-off from the media tagger
//! to a container-aware writer.

pub mod cover_art;
pub mod id3;
pub mod matroska;
pub mod mp4;
pub mod payload;
pub mod report;
pub mod vorbis;

#[cfg(test)]
pub(crate) mod testutil {
    use std::path::Path;
    use std::process::Command;

    /// Writes a minimal valid silent FLAC file for tag-writer tests.
    pub(crate) fn write_silent_flac(path: &Path) {
        let status = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=44100:cl=mono",
                "-t",
                "0.1",
                "-c:a",
                "flac",
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent flac fixture");
        assert!(status.success(), "ffmpeg failed to create silent flac fixture");
    }

    /// Writes a minimal valid silent MP3 file for tag-writer tests.
    pub(crate) fn write_silent_mp3(path: &Path) {
        let status = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=44100:cl=mono",
                "-t",
                "0.1",
                "-c:a",
                "libmp3lame",
                "-b:a",
                "32k",
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent mp3 fixture");
        assert!(status.success(), "ffmpeg failed to create silent mp3 fixture");
    }

    /// Writes a minimal valid silent M4A file for tag-writer tests.
    pub(crate) fn write_silent_m4a(path: &Path) {
        let status = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=44100:cl=mono",
                "-t",
                "0.1",
                "-c:a",
                "aac",
                "-b:a",
                "32k",
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent m4a fixture");
        assert!(status.success(), "ffmpeg failed to create silent m4a fixture");
    }

    /// Writes a minimal valid silent Matroska file for tag-writer tests.
    pub(crate) fn write_silent_mkv(path: &Path) {
        let status = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=44100:cl=mono",
                "-t",
                "0.1",
                "-c:a",
                "flac",
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent mkv fixture");
        assert!(status.success(), "ffmpeg failed to create silent mkv fixture");
    }
}
