//! Regression scans for child-process spawns.
//!
//! Every runtime `Command::new` in mediapm and conductor source must route
//! through the child-environment whitelist: either the shared `child_env`
//! policy/apply helpers or `set_child_environment`. A raw spawn that inherits
//! or constructs an environment outside that path would leak ambient host state
//! into a child the document did not authorize.
//!
//! The whitelist scan walks `src/mediapm/src/**` and
//! `src/mediapm-conductor/src/**`. Build scripts and test-support spawns live
//! outside that runtime surface and are excluded with reasons recorded in the
//! allowlist below.
//!
//! A second scan rejects spawns of host tools that CI does not provision, so a
//! test that passes on a developer machine does not fail on a runner.

use std::path::{Path, PathBuf};

/// A `Command::new` occurrence that is intentionally outside the whitelist
/// contract, with the reason it is acceptable.
#[derive(Debug)]
struct AllowlistEntry {
    /// Workspace-relative path suffix that identifies the file.
    path_suffix: &'static str,
    /// Reason the occurrence does not require whitelist application.
    reason: &'static str,
}

/// Explicit exclusions from the whitelist scan.
///
/// `src/mediapm/build.rs` is a build script: it runs at compile time, not as a
/// mediapm runtime child, so it is outside the runtime whitelist contract.
/// `mediapm-test-support` spawns are test-harness processes owned by the test
/// support crate, not runtime children of mediapm or conductor.
const ALLOWLIST: &[AllowlistEntry] = &[
    AllowlistEntry {
        path_suffix: "src/mediapm/build.rs",
        reason: "build script; compile-time process, not a runtime child",
    },
    AllowlistEntry {
        path_suffix: "src/mediapm-test-support/",
        reason: "test-support harness spawns; not a mediapm or conductor runtime child",
    },
];

/// Returns `true` when `path` is covered by an explicit allowlist entry.
fn is_allowlisted(path: &Path) -> bool {
    let rendered = path.to_string_lossy().replace('\\', "/");
    ALLOWLIST
        .iter()
        .any(|entry| rendered.ends_with(entry.path_suffix) || rendered.contains(entry.path_suffix))
}

/// Collects every `.rs` file under `root`, recursively.
fn rust_files(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Returns `true` when a `Command::new` occurrence at `line_index` is applied
/// through the whitelist.
///
/// The whitelist shows up as `child_env` (the shared policy/apply helpers) or
/// `set_child_environment` (the conductor's step/passthrough applicator) in the
/// surrounding scope. A window around the spawn catches both "create then apply
/// on the next lines" and "apply inside the same helper that constructs the
/// command".
fn has_whitelist_marker(lines: &[&str], line_index: usize) -> bool {
    let start = line_index.saturating_sub(20);
    let end = (line_index + 20).min(lines.len().saturating_sub(1));
    lines[start..=end]
        .iter()
        .any(|line| line.contains("child_env") || line.contains("set_child_environment"))
}

/// Every allowlist entry must carry a reason so the exclusion stays auditable.
#[test]
fn allowlist_entries_have_nonempty_reasons() {
    for entry in ALLOWLIST {
        assert!(
            !entry.reason.trim().is_empty(),
            "allowlist reason must be non-empty for {}",
            entry.path_suffix
        );
    }
}

/// Every runtime `Command::new` in mediapm and conductor source must use the
/// whitelist, or be named in the explicit allowlist with a reason.
#[test]
fn runtime_command_spawns_use_the_child_environment_whitelist() {
    let mediapm_src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let conductor_src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../mediapm-conductor/src");

    let mut files = Vec::new();
    rust_files(&mediapm_src, &mut files);
    rust_files(&conductor_src, &mut files);
    files.sort();

    let mut violations = Vec::new();
    for file in &files {
        if is_allowlisted(file) {
            continue;
        }
        let Ok(source) = std::fs::read_to_string(file) else {
            continue;
        };
        let lines: Vec<&str> = source.lines().collect();
        for (index, line) in lines.iter().enumerate() {
            if !line.contains("Command::new(") {
                continue;
            }
            if !has_whitelist_marker(&lines, index) {
                violations.push(format!("{}:{}: {}", file.display(), index + 1, line.trim()));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "found Command::new spawns without child_env/set_child_environment whitelist usage \
         (allowlist: build script `src/mediapm/build.rs`, test-support spawns):\n{}",
        violations.join("\n")
    );
}

/// The binary must load the user dotenv before clap reads env-backed flags.
///
/// An invalid boolean is harmless to dispatch but impossible to parse. If the
/// value reaches clap, the `completions` command fails before it prints a
/// script; if the file is loaded later, the command succeeds and the test
/// fails. The child's relevant environment is cleared so the value can only
/// come from the dotenv file under the named runtime directory.
#[test]
fn env_file_is_loaded_before_cli_parse_in_the_binary() {
    let root = mediapm_utils::temp::output_dir().expect("temp root");
    let runtime = root.path().join("runtime");
    std::fs::create_dir(&runtime).expect("create runtime dir");
    std::fs::write(runtime.join(".env"), "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET=not-a-bool\n")
        .expect("write user dotenv");

    let output = early_env_command(root.path(), &["--mediapm-dir", "runtime"])
        .output()
        .expect("spawn mediapm");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "an invalid dotenv value must fail parse: {stderr}");
    assert!(stderr.contains("not-a-bool"), "clap must see the dotenv value: {stderr}");
}

/// The generated dotenv named by `--mediapm-dir` must also load before parse.
///
/// The early loader historically followed `--root` and
/// `--env-generated-file` only, so a runtime root moved by `--mediapm-dir`
/// left the generated flags unread.
#[test]
fn generated_env_file_follows_mediapm_dir_before_cli_parse() {
    let root = mediapm_utils::temp::output_dir().expect("temp root");
    let runtime = root.path().join("runtime");
    std::fs::create_dir(&runtime).expect("create runtime dir");
    std::fs::write(
        runtime.join(".env.generated"),
        "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT=also-not-a-bool\n",
    )
    .expect("write generated dotenv");

    let output = early_env_command(root.path(), &["--mediapm-dir", "runtime"])
        .output()
        .expect("spawn mediapm");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "an invalid generated value must fail parse: {stderr}");
    assert!(stderr.contains("also-not-a-bool"), "clap must see the generated value: {stderr}");
}

/// Builds a completion command in `root` with dotenv-owned env names cleared.
fn early_env_command(root: &Path, extra_args: &[&str]) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mediapm"));
    command.current_dir(root);
    command.arg("--root").arg(root);
    command.args(extra_args);
    command.args(["completions", "bash"]);
    for name in [
        "MEDIAPM_ROOT",
        "MEDIAPM_DIR",
        "MEDIAPM_ENV_FILE",
        "MEDIAPM_ENV_GENERATED_FILE",
        "MEDIAPM_USER_CONFIG_FILE",
        "MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS",
        "MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS",
        "MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS",
        "MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS",
        "MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS",
        "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
        "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
        "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
        "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
        "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
    ] {
        command.env_remove(name);
    }
    command
}

/// Returns the part of a Rust source file that ships.
///
/// A `#[cfg(test)]` on a helper does not end production code. Only a test
/// module does: a `mod` declaration after a `cfg` attribute that gates on
/// `test` (also `#[cfg(all(test, feature = "..."))]`) and any attributes
/// that follow it.
fn production_source(source: &str) -> String {
    let lines: Vec<&str> = source.lines().collect();
    let mut production = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if is_test_cfg(lines[index].trim()) {
            let mut after = index + 1;
            while after < lines.len()
                && (lines[after].trim().starts_with("#[") || lines[after].trim().is_empty())
            {
                after += 1;
            }
            if after < lines.len() && lines[after].trim_start().starts_with("mod ") {
                break;
            }
        }
        production.push(lines[index]);
        index += 1;
    }
    production.join("\n")
}

/// Whether `attr` is a `cfg` attribute that requires `test` to be enabled.
///
/// Only `test` itself and an `all(...)` containing it qualify: `any(test,
/// feature = "...")` can be enabled without `test`, and `not(test)` is its
/// opposite, so neither gates a test-only item. String contents are stripped
/// first, so `feature = "test"` is not mistaken for the predicate.
fn is_test_cfg(attr: &str) -> bool {
    let Some(predicate) =
        attr.trim().strip_prefix("#[cfg(").and_then(|rest| rest.strip_suffix(")]"))
    else {
        return false;
    };
    cfg_requires_test(predicate)
}

/// Whether the `cfg` predicate requires `test` to be enabled.
fn cfg_requires_test(predicate: &str) -> bool {
    let predicate = strip_cfg_strings(predicate);
    let predicate = predicate.trim();
    if predicate == "test" {
        return true;
    }
    let Some(members) = predicate.strip_prefix("all(").and_then(|rest| rest.strip_suffix(')'))
    else {
        return false;
    };
    split_cfg_members(members).iter().any(|member| cfg_requires_test(member))
}

/// Removes string literals from a `cfg` predicate, escapes included.
fn strip_cfg_strings(predicate: &str) -> String {
    let mut stripped = String::with_capacity(predicate.len());
    let mut chars = predicate.chars();
    while let Some(ch) = chars.next() {
        if ch != '"' {
            stripped.push(ch);
            continue;
        }
        let mut escaped = false;
        for inner in chars.by_ref() {
            match inner {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => break,
                _ => {}
            }
        }
    }
    stripped
}

/// Splits the members of `all(...)` at its top-level commas.
fn split_cfg_members(members: &str) -> Vec<String> {
    let mut split = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();
    for ch in members.chars() {
        match ch {
            '(' => {
                depth += 1;
                current.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                current.push(ch);
            }
            ',' if depth == 0 => split.push(std::mem::take(&mut current)),
            _ => current.push(ch),
        }
    }
    if !current.trim().is_empty() {
        split.push(current);
    }
    split
}

/// Whether text carries a run of 64 hex digits, the length of a generated
/// secret.
fn has_secret_length_hex_run(source: &str) -> bool {
    let mut run = 0usize;
    for byte in source.bytes() {
        if byte.is_ascii_hexdigit() {
            run += 1;
            if run == 64 {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

/// Runtime source must not carry a literal generated secret.
///
/// A generated secret is 64 hex characters. Test modules are excluded because
/// their synthetic fixtures are fixed, published inputs rather than key
/// material; this gate watches the code that ships. A digest with a `blake3:`
/// prefix is also not a secret, so none appears in the scanned production
/// portion today.
#[test]
fn runtime_source_has_no_hardcoded_secret_bytes() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    rust_files(&root.join("src/mediapm/src"), &mut files);
    rust_files(&root.join("src/mediapm-conductor/src"), &mut files);
    files.sort();

    let mut violations = Vec::new();
    for file in files {
        let Ok(source) = std::fs::read_to_string(&file) else {
            continue;
        };
        let production = production_source(&source);
        if has_secret_length_hex_run(&production) {
            violations.push(file.display().to_string());
        }
    }

    assert!(
        violations.is_empty(),
        "runtime source contains a 64-character hex literal that could be a secret:\n{}",
        violations.join("\n")
    );
}

#[test]
fn source_scan_sees_production_code_after_a_helper_level_cfg_test() {
    let source = concat!(
        "fn production() {}\n",
        "#[cfg(test)]\n",
        "fn fixture() {}\n",
        "const KEY: &str = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n",
    );
    let production = production_source(source);
    assert!(
        production.contains("const KEY"),
        "a helper-level cfg(test) must not hide the production code after it"
    );
    assert!(
        has_secret_length_hex_run(&production),
        "a secret literal after a helper-level cfg(test) must be reported"
    );
}

#[test]
fn source_scan_stops_at_a_test_module_declaration() {
    let source = concat!(
        "fn production() {}\n",
        "#[cfg(test)]\n",
        "#[allow(dead_code)]\n",
        "mod tests;\n",
        "const KEY: &str = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n",
    );
    assert!(
        !has_secret_length_hex_run(&production_source(source)),
        "fixtures inside a test module must stay outside the gate"
    );
}

#[test]
fn source_scan_stops_at_a_feature_gated_test_module() {
    let source = concat!(
        "fn production() {}\n",
        "#[cfg(all(test, feature = \"progress\"))]\n",
        "mod progress_labels;\n",
        "const KEY: &str = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n",
    );
    assert!(
        !has_secret_length_hex_run(&production_source(source)),
        "a feature-gated test module is still a test module"
    );
}

/// `not(test)` is production code: it is compiled exactly when `test` is off.
#[test]
fn source_scan_keeps_a_negated_test_cfg_as_production() {
    let source = concat!(
        "fn production() {}\n",
        "#[cfg(not(test))]\n",
        "mod fixtures;\n",
        "const KEY: &str = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n",
    );
    assert!(
        has_secret_length_hex_run(&production_source(source)),
        "not(test) ships, so what follows it must stay in the gate"
    );
}

/// `any(test, ...)` can be enabled without `test`, so it is not a test gate.
#[test]
fn source_scan_keeps_an_any_test_cfg_as_production() {
    let source = concat!(
        "fn production() {}\n",
        "#[cfg(any(test, feature = \"progress\"))]\n",
        "mod shared;\n",
        "const KEY: &str = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n",
    );
    assert!(
        has_secret_length_hex_run(&production_source(source)),
        "any(test, ...) also compiles outside tests"
    );
}

/// A feature named `test` is not the `test` cfg.
#[test]
fn source_scan_keeps_a_feature_named_test_as_production() {
    let source = concat!(
        "fn production() {}\n",
        "#[cfg(feature = \"test\")]\n",
        "mod fixtures;\n",
        "const KEY: &str = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n",
    );
    assert!(
        has_secret_length_hex_run(&production_source(source)),
        "a string that spells test is not the test predicate"
    );
}

/// CI provisions exactly one host tool, and a test that spawns anything else is
/// a red job that only a developer machine hides.
///
/// `.github/workflows/ci.yml` installs `ffmpeg` (which brings `ffprobe`); every
/// other tool a test needs is evaluated in process or comes from the tool
/// document. `nickel` was spawned by a generated-document test and failed the
/// first CI run that contained it, because the runner has no Nickel CLI.
const UNPROVISIONED_HOST_TOOLS: &[&str] = &["nickel"];

#[test]
fn runtime_code_spawns_no_unprovisioned_host_tool() {
    // `CARGO_MANIFEST_DIR` is `src/mediapm`, so two levels up is the workspace
    // root, which is the directory the sibling scan reaches through `"src"`.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    assert!(root.join("Cargo.toml").is_file(), "the scan root must be the workspace root");
    let mut files = Vec::new();
    for dir in ["src", "scripts", "tests"] {
        rust_files(&root.join(dir), &mut files);
    }
    files.sort();

    let mut violations = Vec::new();
    for file in &files {
        let Ok(source) = std::fs::read_to_string(file) else {
            continue;
        };
        for (index, line) in source.lines().enumerate() {
            for tool in UNPROVISIONED_HOST_TOOLS {
                if line.contains(&format!("Command::new(\"{tool}\")")) {
                    violations.push(format!("{}:{}: {}", file.display(), index + 1, line.trim()));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "CI installs only ffmpeg, so these spawns fail on a runner:\n{}",
        violations.join("\n")
    );
}
