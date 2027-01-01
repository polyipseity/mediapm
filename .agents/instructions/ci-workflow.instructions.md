---
description: "Use for GitHub Actions workflow changes and Windows msvc lint coverage."
name: "CI Workflow"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# CI workflow

- `.github/workflows/ci.yml` is the CI source of truth. Never modify it unless the owner explicitly requests or approves.
- Closeout is CI-green on the exact pushed SHA: every workflow/job green (cancelled or first-failure is not green). Ubuntu and Windows Build & Test both count; local tests alone do not close.
- `cfg(windows)` stays in `windows-sys`-only `mediapm-winjob` so the Windows msvc `clippy-all` covers it; no Windows FFI elsewhere.
- Build & Test installs Python via pinned `astral-sh/setup-uv` (cache off) with `resolution-strategy: "lowest"`. `.python-versions` is the desired-Python input; `uv python install --default` runs with no version in `ci.yml`. `UV_PYTHON_BIN_DIR` is set to `env.UV_PYTHON_INSTALL_DIR`; no `GITHUB_PATH` append or verify step.
