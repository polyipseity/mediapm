---
description: "Use for GitHub Actions workflow changes and Windows-target lint coverage."
name: "CI Workflow"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# CI workflow

- `.github/workflows/ci.yml` is the CI source of truth; edit it, not other files. Its `mediapm-platforms` bundle is the release artifact set.
- `cfg(windows)` stays in `windows-sys`-only `mediapm-winjob` so the msvc clippy check covers it; no Windows FFI elsewhere.
