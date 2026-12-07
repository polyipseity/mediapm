---
description: "Use for GitHub Actions workflow changes and Windows-target lint coverage."
name: "CI Workflow"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# CI workflow

- `.github/workflows/ci.yml` is the source of truth for CI jobs; keep workflow changes limited to the workflow file unless the task names another file.
- `cfg(windows)` code lives in the `windows-sys`-only `mediapm-winjob` crate so the `x86_64-pc-windows-msvc` target clippy check covers it on every host. Do not add Windows-only FFI back into cross-platform crates.
