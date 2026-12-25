#!/usr/bin/env bash
# Lint a commit message with commitlint using the repo .commitlintrc.mjs.
# Runs in a throwaway temp dir so no JS package manifests or node_modules land
# in the repository. Usage: scripts/commitlint-msg.sh <commit-msg-file>
set -euo pipefail

usage() {
  echo "usage: $0 <commit-msg-file>" >&2
}

if [ "$#" -ne 1 ]; then
  usage
  exit 1
fi

msg_file="$1"
if [ ! -f "$msg_file" ]; then
  echo "commitlint-msg: commit message file not found: $msg_file" >&2
  exit 1
fi

if ! command -v bun >/dev/null 2>&1; then
  echo "commitlint-msg: bun is required to run commitlint (temp-dir install)" >&2
  exit 1
fi

repo_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
config="$repo_root/.commitlintrc.mjs"
if [ ! -f "$config" ]; then
  echo "commitlint-msg: missing config: $config" >&2
  exit 1
fi

tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/mediapm-commitlint-XXXXXX")"
cleanup() {
  if command -v safe-rm >/dev/null 2>&1; then
    safe-rm -rf -- "$tmpdir" >/dev/null 2>&1 || true
  elif command -v rip >/dev/null 2>&1; then
    rip -- "$tmpdir" >/dev/null 2>&1 || true
  else
    # Last resort: leave the temp dir for the OS/janitor; do not use raw rm.
    printf 'commitlint-msg: warning: no safe delete tool found; leaving %s\n' "$tmpdir" >&2
  fi
}
trap cleanup EXIT

cp -- "$config" "$tmpdir/.commitlintrc.mjs"
cat > "$tmpdir/package.json" <<'JSON'
{
  "private": true,
  "devDependencies": {
    "@commitlint/cli": "^19.8.1",
    "@commitlint/config-conventional": "^19.8.1"
  }
}
JSON

# Resolve commit message path before changing directory.
msg_abs="$msg_file"
case "$msg_abs" in
  /*) ;;
  *) msg_abs="$PWD/$msg_abs" ;;
esac

(cd "$tmpdir" && bun install --no-summary >/dev/null)
# Pipe the message via stdin (not --edit): commitlint --edit resolves git root.
# The repo config (extends + plugin) is picked up from the temp-dir copy.
(cd "$tmpdir" && bun run commitlint < "$msg_abs")
