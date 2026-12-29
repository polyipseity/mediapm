//! Release bundle verification for `cargo platforms verify`.
//!
//! Verification checks the staged platform binaries against the
//! `mediapm-platforms` matrix, makes non-Windows binaries executable, and
//! writes `checksums.txt` in deterministic platform order.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use mediapm_platforms::PLATFORMS;
use sha2::{Digest, Sha256};

/// The checksum file name written inside the bundle directory.
pub const CHECKSUMS_FILE: &str = "checksums.txt";

/// Verifies the staged bundle and writes `checksums.txt`.
///
/// The expected file names come from [`PLATFORMS`], so the bundle stays in
/// sync with the platform matrix. Missing files, extra files, and
/// non-executable Unix binaries are rejected.
///
/// # Errors
///
/// Returns an error when the bundle directory cannot be read, the file set is
/// wrong, an executable bit cannot be set, or a checksum cannot be written.
pub fn verify_bundle(bundle_dir: &Path) -> Result<PathBuf> {
    let expected = expected_names();
    let actual = actual_files(bundle_dir)?;
    check_file_set(&expected, &actual, bundle_dir)?;

    for platform in PLATFORMS {
        let path = bundle_dir.join(platform.release_name());
        if platform.exe_suffix.is_empty() {
            ensure_executable(&path)?;
        }
    }

    let checksums = checksums_contents(bundle_dir)?;
    let checksums_path = bundle_dir.join(CHECKSUMS_FILE);
    std::fs::write(&checksums_path, checksums)
        .with_context(|| format!("writing {}", checksums_path.display()))?;
    Ok(checksums_path)
}

/// Returns the expected platform binary names in matrix order.
#[must_use]
pub fn expected_names() -> Vec<String> {
    PLATFORMS.iter().map(|platform| platform.release_name()).collect()
}

/// Returns the regular file names present in `bundle_dir`.
fn actual_files(bundle_dir: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(bundle_dir)
        .with_context(|| format!("reading bundle directory {}", bundle_dir.display()))?
    {
        let entry = entry.with_context(|| format!("reading entry in {}", bundle_dir.display()))?;
        let file_type = entry
            .file_type()
            .with_context(|| format!("reading file type for {}", entry.path().display()))?;
        if file_type.is_file() {
            let name = entry.file_name();
            let name = name.to_str().with_context(|| {
                format!("bundle file name is not UTF-8: {}", entry.path().display())
            })?;
            names.push(name.to_owned());
        }
    }
    names.sort();
    Ok(names)
}

/// Rejects missing or extra bundle files.
fn check_file_set(expected: &[String], actual: &[String], bundle_dir: &Path) -> Result<()> {
    let expected_set = expected.iter().cloned().collect::<std::collections::BTreeSet<_>>();
    let actual_set = actual
        .iter()
        .filter(|name| name.as_str() != CHECKSUMS_FILE)
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();

    let missing = expected_set.difference(&actual_set).cloned().collect::<Vec<_>>();
    let extra = actual_set.difference(&expected_set).cloned().collect::<Vec<_>>();

    if missing.is_empty() && extra.is_empty() {
        return Ok(());
    }

    let mut message = format!("bundle verification failed in {}", bundle_dir.display());
    if !missing.is_empty() {
        let _ = write!(message, "\nmissing: {}", missing.join(", "));
    }
    if !extra.is_empty() {
        let _ = write!(message, "\nextra: {}", extra.join(", "));
    }
    let _ = write!(message, "\nexpected: {}", expected.join(", "));
    let _ = write!(message, "\nfound: {}", actual.join(", "));
    bail!(message);
}

/// Ensures a non-Windows bundle binary is executable.
fn ensure_executable(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::metadata(path)
            .with_context(|| format!("reading permissions for {}", path.display()))?;
        let mut permissions = metadata.permissions();
        let mode = permissions.mode();
        if mode & 0o111 == 0 {
            permissions.set_mode(mode | 0o755);
            std::fs::set_permissions(path, permissions)
                .with_context(|| format!("setting executable bit on {}", path.display()))?;
        }
        let mode = std::fs::metadata(path)
            .with_context(|| format!("reading permissions for {}", path.display()))?
            .permissions()
            .mode();
        if mode & 0o111 == 0 {
            bail!("{} is not executable after chmod", path.display());
        }
    }
    #[cfg(not(unix))]
    {
        std::fs::metadata(path)
            .with_context(|| format!("reading bundle file {}", path.display()))?;
    }
    Ok(())
}

/// Renders `checksums.txt` in deterministic platform order.
fn checksums_contents(bundle_dir: &Path) -> Result<String> {
    let mut out = String::new();
    for platform in PLATFORMS {
        let name = platform.release_name();
        let path = bundle_dir.join(&name);
        let bytes = std::fs::read(&path)
            .with_context(|| format!("reading {} for checksum", path.display()))?;
        let digest = Sha256::digest(&bytes);
        let hex = format!("{digest:x}");
        let _ = writeln!(out, "{hex}  {name}");
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use mediapm_platforms::PLATFORMS;
    use sha2::{Digest, Sha256};

    use super::{CHECKSUMS_FILE, checksums_contents, expected_names, verify_bundle};

    fn write_bundle(dir: &Path) {
        for (index, platform) in PLATFORMS.iter().enumerate() {
            let content = format!("binary-{index}-{}", platform.os);
            std::fs::write(dir.join(platform.release_name()), content).expect("write binary");
        }
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    #[test]
    fn expected_names_follow_platform_matrix_order() {
        assert_eq!(
            expected_names(),
            vec![
                "mediapm-linux-x86_64".to_owned(),
                "mediapm-macos-aarch64".to_owned(),
                "mediapm-windows-x86_64.exe".to_owned(),
            ]
        );
    }

    #[test]
    fn verify_bundle_writes_checksums_in_platform_order() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        write_bundle(dir.path());

        let checksums_path = verify_bundle(dir.path()).expect("verify");
        assert_eq!(checksums_path, dir.path().join(CHECKSUMS_FILE));

        let content = std::fs::read_to_string(&checksums_path).expect("read checksums");
        let lines = content.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], format!("{}  mediapm-linux-x86_64", sha256_hex(b"binary-0-linux")));
        assert_eq!(lines[1], format!("{}  mediapm-macos-aarch64", sha256_hex(b"binary-1-macos")));
        assert_eq!(
            lines[2],
            format!("{}  mediapm-windows-x86_64.exe", sha256_hex(b"binary-2-windows"))
        );
    }

    #[test]
    fn verify_bundle_rejects_missing_files() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        write_bundle(dir.path());
        std::fs::remove_file(dir.path().join("mediapm-macos-aarch64")).expect("remove");

        let error = verify_bundle(dir.path()).expect_err("missing");
        let message = format!("{error:#}");
        assert!(message.contains("missing: mediapm-macos-aarch64"), "{message}");
        assert!(message.contains("expected:"), "{message}");
    }

    #[test]
    fn verify_bundle_rejects_extra_files() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        write_bundle(dir.path());
        std::fs::write(dir.path().join("mediapm-linux-aarch64"), b"extra").expect("write extra");

        let error = verify_bundle(dir.path()).expect_err("extra");
        let message = format!("{error:#}");
        assert!(message.contains("extra: mediapm-linux-aarch64"), "{message}");
        assert!(!message.contains("missing:"), "{message}");
    }

    #[test]
    fn verify_bundle_overwrites_stale_checksums_file() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        write_bundle(dir.path());
        std::fs::write(dir.path().join(CHECKSUMS_FILE), b"stale\n").expect("write stale");

        verify_bundle(dir.path()).expect("verify");
        let content = std::fs::read_to_string(dir.path().join(CHECKSUMS_FILE)).expect("read");
        assert!(content.contains("mediapm-linux-x86_64"), "{content}");
        assert!(!content.contains("stale"), "{content}");
    }

    #[test]
    fn checksums_contents_uses_platform_order_not_filesystem_order() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        write_bundle(dir.path());
        let content = checksums_contents(dir.path()).expect("checksums");
        let names = content
            .lines()
            .map(|line| line.rsplit_once("  ").expect("separator").1)
            .collect::<Vec<_>>();
        assert_eq!(names, expected_names());
    }

    #[cfg(unix)]
    #[test]
    fn verify_bundle_sets_executable_bits_for_non_windows_legs() {
        use std::os::unix::fs::PermissionsExt;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        write_bundle(dir.path());
        for platform in PLATFORMS {
            let path = dir.path().join(platform.release_name());
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("chmod");
        }

        verify_bundle(dir.path()).expect("verify");

        let linux_mode = std::fs::metadata(dir.path().join("mediapm-linux-x86_64"))
            .expect("meta")
            .permissions()
            .mode();
        let macos_mode = std::fs::metadata(dir.path().join("mediapm-macos-aarch64"))
            .expect("meta")
            .permissions()
            .mode();
        let windows_mode = std::fs::metadata(dir.path().join("mediapm-windows-x86_64.exe"))
            .expect("meta")
            .permissions()
            .mode();
        assert_ne!(linux_mode & 0o111, 0, "linux binary should be executable");
        assert_ne!(macos_mode & 0o111, 0, "macOS binary should be executable");
        assert_eq!(windows_mode & 0o777, 0o644, "Windows binary should keep its mode");
    }
}
