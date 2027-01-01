---
description: "Use for GitHub Actions workflow changes and Windows msvc lint coverage."
name: "CI Workflow"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# CI workflow

- `.github/workflows/ci.yml` owns Build & Test and Feature Matrix. `.github/workflows/release-rolling.yml` owns the release platform bundle and rolling release publication. Never modify either workflow unless the owner explicitly requests or approves.
- `ci.yml` triggers on pull requests, pushes to every branch, and `workflow_dispatch` (tag pushes ignored). `release-rolling.yml` triggers only on pushes to `main` and `workflow_dispatch`; it validates on push `main`/dispatch only, so feature-branch pushes do not run it.
- Closeout is CI-green on the exact pushed SHA: every workflow/job that runs for that SHA is green (cancelled or first-failure is not green). Ubuntu and Windows Build & Test both count; local tests alone do not close.
- `release-rolling.yml` builds, verifies, and uploads the platform artifact on every run. On a `main` push it also force-moves the unsigned lightweight `rolling` tag to `$GITHUB_SHA`, ensures the `rolling` GitHub prerelease exists (`--prerelease --latest=false`, no title/notes), and uploads the bundle and checksums with `--clobber`. A `workflow_dispatch` run on a non-`main` ref does not move the tag or release. The `rolling` tag stays unsigned until signing infrastructure exists; immutable-release settings would block moving a published tag or replacing its assets.
- Exact release version matching uses the `v{CARGO_PKG_VERSION}` tag prefix; do not use git-hash matching for release selection.
- `cfg(windows)` stays in `windows-sys`-only `mediapm-winjob` so the Windows msvc `clippy-all` covers it; no Windows FFI elsewhere.
- Build & Test installs Python via pinned `astral-sh/setup-uv` (cache off) with `resolution-strategy: "lowest"`. `.python-versions` is the desired-Python input; `uv python install --default` runs with no version in `ci.yml`. `UV_PYTHON_BIN_DIR` is set to `env.UV_PYTHON_INSTALL_DIR`; no `GITHUB_PATH` append or verify step.
