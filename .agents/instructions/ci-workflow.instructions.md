---
description: "Use for GitHub Actions workflow changes and Windows msvc lint coverage."
name: "CI Workflow"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# CI workflow

- `.github/workflows/ci.yml` is the CI source of truth; edit it, not other files. Its `mediapm-platforms` bundle is the release artifact set.
- Never modify `.github/workflows/ci.yml` unless the owner explicitly requests or approves (one-time exception: this slice).
- Closeout is CI-green on the exact pushed SHA: every workflow/job green (cancelled or first-failure is not green); Ubuntu and Windows Build & Test both count. Local tests alone do not close.
- `cfg(windows)` stays in `windows-sys`-only `mediapm-winjob` so the Windows build leg's msvc `clippy-all` covers it; no Windows FFI elsewhere. Cross-platform tests gate `#[cfg(unix)]` assertions and create export parent dirs before writes.
- Build & Test installs Python through pinned `astral-sh/setup-uv` (cache off; zizmor flags cache poisoning) with `resolution-strategy: "lowest"` and `uv python install 3.10 --default`. It appends `uv python dir --bin` to `GITHUB_PATH` because `setup-uv` installs `uv` but does not put a managed Python on `PATH`, and the Picard gate resolves bare `python`/`python3` from `PATH`. A version-check step confirms the command on `PATH`.
