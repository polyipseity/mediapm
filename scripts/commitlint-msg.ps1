#!/usr/bin/env pwsh
# Lint a commit message with commitlint using the repo .commitlintrc.mjs.
# Runs in a throwaway temp dir so no JS package manifests or node_modules land
# in the repository. Usage: scripts/commitlint-msg.ps1 <commit-msg-file>
[CmdletBinding()]
param(
  [Parameter(Position = 0)]
  [string]$MessageFile
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Write-Usage {
  [Console]::Error.WriteLine("usage: $PSCommandPath <commit-msg-file>")
}

if ([string]::IsNullOrWhiteSpace($MessageFile)) {
  Write-Usage
  exit 1
}

if (-not (Test-Path -LiteralPath $MessageFile -PathType Leaf)) {
  [Console]::Error.WriteLine("commitlint-msg: commit message file not found: $MessageFile")
  exit 1
}

$bun = Get-Command bun -ErrorAction SilentlyContinue
if (-not $bun) {
  [Console]::Error.WriteLine('commitlint-msg: bun is required to run commitlint (temp-dir install)')
  exit 1
}

$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$config = Join-Path $repoRoot '.commitlintrc.mjs'
if (-not (Test-Path -LiteralPath $config -PathType Leaf)) {
  [Console]::Error.WriteLine("commitlint-msg: missing config: $config")
  exit 1
}

$msgAbs = (Resolve-Path -LiteralPath $MessageFile).Path
$tmpdir = Join-Path ([System.IO.Path]::GetTempPath()) ("mediapm-commitlint-" + [System.Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $tmpdir -Force | Out-Null

try {
  Copy-Item -LiteralPath $config -Destination (Join-Path $tmpdir '.commitlintrc.mjs')
  @'
{
  "private": true,
  "devDependencies": {
    "@commitlint/cli": "^19.8.1",
    "@commitlint/config-conventional": "^19.8.1"
  }
}
'@ | Set-Content -LiteralPath (Join-Path $tmpdir 'package.json') -Encoding utf8NoBOM

  Push-Location -LiteralPath $tmpdir
  try {
    & $bun.Source install --no-summary | Out-Null
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    # Pipe the message via stdin (not --edit): commitlint --edit resolves git root.
    Get-Content -Raw -LiteralPath $msgAbs | & $bun.Source run commitlint
    exit $LASTEXITCODE
  } finally {
    Pop-Location
  }
} finally {
  $safeRm = Get-Command safe-rm -ErrorAction SilentlyContinue
  $rip = Get-Command rip -ErrorAction SilentlyContinue
  if ($safeRm) {
    & $safeRm.Source -rf -- $tmpdir 2>$null | Out-Null
  } elseif ($rip) {
    & $rip.Source -- $tmpdir 2>$null | Out-Null
  } else {
    [Console]::Error.WriteLine("commitlint-msg: warning: no safe delete tool found; leaving $tmpdir")
  }
}
