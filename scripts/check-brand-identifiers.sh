#!/usr/bin/env bash
set -euo pipefail
# Brand identifier enforcement (D16/D18).
# Naming table (single source of truth):
#   .agents/instructions/brand-identifiers.instructions.md
# The pattern is split so this script does not contain the forbidden spellings.
pattern="$(printf '%s' '\b(Music' 'brainz|Acoust' 'id)[A-Za-z0-9]*')"
if rg --hidden -n -g '!**/examples/outputs/**' -g '!**/.git/**' "$pattern" src/ tests/ .agents/ scripts/; then
  echo "brand-identifiers: forbidden spelling found (see .agents/instructions/brand-identifiers.instructions.md)" >&2
  exit 1
fi
echo "brand-identifiers: ok"
