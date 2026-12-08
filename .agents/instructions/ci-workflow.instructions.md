---
description: "Use for GitHub Actions workflow changes and Windows-target lint coverage."
name: "CI Workflow"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# CI workflow

- `.github/workflows/ci.yml` is the CI source of truth; edit it, not other files, unless named.
- `cfg(windows)` stays in `windows-sys`-only `mediapm-winjob` so the `x86_64-pc-windows-msvc` clippy check covers it on every host. No Windows FFI in cross-platform crates.
