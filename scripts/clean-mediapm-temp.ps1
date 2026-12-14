#!/usr/bin/env pwsh
# Remove mediapm-owned temp directories under the OS temp dir, or under an explicit --root.
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$tempRoot = ([System.IO.Path]::GetTempPath()).TrimEnd(
    [System.IO.Path]::DirectorySeparatorChar,
    [System.IO.Path]::AltDirectorySeparatorChar
)
$dryRun = $false
$removed = 0
$failed = 0

# Usage text, printed by -h/--help and again on a missing --root argument.
function Write-Usage {
    param([switch]$ToError)

    $lines = @(
        "usage: $PSCommandPath [--dry-run] [--root <dir>]"
        'removes: mediapm-*'
        '         under the OS temp dir, or under <dir> when --root is given.'
    )
    foreach ($line in $lines) {
        if ($ToError) {
            [Console]::Error.WriteLine($line)
        } else {
            Write-Output $line
        }
    }
}

for ($index = 0; $index -lt $args.Count; $index++) {
    switch ($args[$index]) {
        '--dry-run' { $dryRun = $true }
        '--root' {
            if ($index + 1 -ge $args.Count) {
                [Console]::Error.WriteLine('missing argument for --root')
                Write-Usage -ToError
                exit 1
            }
            $index++
            $tempRoot = $args[$index]
        }
        { $_ -eq '-h' -or $_ -eq '--help' } {
            Write-Usage
            exit 0
        }
        default {
            [Console]::Error.WriteLine("unknown argument: $($args[$index])")
            exit 1
        }
    }
}

# A temp root that does not exist cannot be enumerated, and an unscanned sweep
# prints the same "nothing found" line a real clean sweep prints. Fail instead
# of letting a caller read the silent case as a clean one. GetTempPath() honors
# TMPDIR/TMP/TEMP, so the root can go missing on this platform too.
if (-not (Test-Path -LiteralPath $tempRoot -PathType Container)) {
    [Console]::Error.WriteLine("no such directory: $tempRoot")
    exit 1
}

# Clears the read-only attribute on every entry of a tree, keeping the pending
# paths in an explicit stack.
#
# Each entry is best effort, mirroring `chmod -R u+w "$path" 2>/dev/null || true`
# in the sh twin: the paths are about to be deleted, and the verdict on the tree
# is whether it is gone afterwards, not whether every attribute could be
# cleared. So a per-entry failure (a name past the platform's path limit, an
# entry a racing writer removed) must not terminate the sweep before it reports
# on the other paths.
function Clear-ReadOnlyAttributes {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    $stack = [System.Collections.Generic.Stack[string]]::new()
    $stack.Push($Path)
    while ($stack.Count -gt 0) {
        $current = $stack.Pop()
        try {
            if (Test-Path -LiteralPath $current) {
                $item = Get-Item -LiteralPath $current -Force -ErrorAction Stop
                if ($item.Attributes -band [System.IO.FileAttributes]::ReadOnly) {
                    $item.Attributes = $item.Attributes -band -bnot [System.IO.FileAttributes]::ReadOnly
                }
                if ($item.PSIsContainer) {
                    foreach ($child in Get-ChildItem -LiteralPath $current -Force -ErrorAction Stop) {
                        $stack.Push($child.FullName)
                    }
                }
            }
        } catch {
            # Best effort: see the note above.
        }
    }
}

# Removes one tree with the tree's depth in an explicit stack.
#
# `Remove-Item -Recurse` walks the tree by recursing through the provider on the
# .NET stack, so its stack cost is the swept tree's depth: a deep enough tree
# exhausts it and the interpreter dies with `Stack overflow.`, leaving no verdict
# for any path. This walk records each directory it opens and removes them in
# reverse afterwards (leaves first, the root last), so depth costs heap and the
# removal is bounded by the platform's path limit instead of the stack budget; a
# path past that limit is reported (`failed to remove:`) rather than silently
# skipped.
#
# Every unlink and every directory removal stays a `Remove-Item` call: a host
# that shadows the cmdlet must see every removal, and a tree the sweep cannot
# empty must fail this path rather than pass silently. A symlink to a directory
# is a leaf: unlinking it removes the link and leaves its target alone. The
# sweep skips a `mediapm-*` link before it reaches this walk, so the path
# handed in here is always a real directory.
function Remove-TreeIteratively {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    $directories = [System.Collections.Generic.List[string]]::new()
    $pending = [System.Collections.Generic.Stack[string]]::new()
    $pending.Push($Path)
    while ($pending.Count -gt 0) {
        $current = $pending.Pop()
        $directories.Add($current)
        foreach ($child in Get-ChildItem -LiteralPath $current -Force -ErrorAction Stop) {
            if ($child.PSIsContainer -and -not $child.LinkType) {
                $pending.Push($child.FullName)
            } else {
                Remove-Item -LiteralPath $child.FullName -Force -ErrorAction Stop
            }
        }
    }
    for ($index = $directories.Count - 1; $index -ge 0; $index--) {
        Remove-Item -LiteralPath $directories[$index] -Force -ErrorAction Stop
    }
}

function Remove-JunkDirectory {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path,
        # The preflight removes its probe through this same function, but a
        # probe is not a swept directory: it must add no `removed:` line and no
        # count to the summary a caller reads.
        [switch]$Quiet
    )

    if (-not (Test-Path -LiteralPath $Path)) {
        return
    }

    if ($dryRun) {
        if (-not $Quiet) {
            Write-Output "would remove: $Path"
        }
    } else {
        # Clear read-only attributes first: stale artifact trees can contain
        # read-only dirs/files (mirrors clear_readonly_bits_recursively in
        # src/mediapm-utils/src/temp.rs), which make Remove-Item fail to
        # unlink children. The paths are about to be deleted, so this is safe.
        Clear-ReadOnlyAttributes -Path $Path
        # Retry loop mirrors the temp-removal policy in
        # src/mediapm-utils/src/temp.rs (30 attempts, 100 ms backoff, a
        # 2 900 ms budget, no jitter; shared by remove_dir_all_with_retry and
        # ManagedTempDir drop): a removal can transiently fail with
        # ERROR_SHARING_VIOLATION while a lingering process still holds a
        # handle. A path whose removal keeps failing is reported and the sweep
        # moves on — one stuck tree must not hide the verdict for the others.
        $attempt = 0
        while ($attempt -lt 30) {
            try {
                Remove-TreeIteratively -Path $Path
                break
            } catch {
                # Sleep only while another attempt remains, so the worst case
                # is 29 backoffs (2 900 ms), not 30 (3 000 ms).
                if ($attempt -lt 29) {
                    Start-Sleep -Milliseconds 100
                }
            }
            $attempt++
        }
        if (Test-Path -LiteralPath $Path) {
            if (-not $Quiet) {
                [Console]::Error.WriteLine("failed to remove: $Path")
                $script:failed++
            }
            return
        }
        if (-not $Quiet) {
            Write-Output "removed: $Path"
        }
    }
    if (-not $Quiet) {
        $script:removed++
    }
}

# A sweep must not report what it did not do. Before touching any path, remove a
# directory the sweep itself created, through the same call the sweep uses. A
# host that shims removal (a safe-delete wrapper whose trash step is denied, for
# one) fails here instead of printing `removed:` for trees it left in place.
if (-not $dryRun) {
    $probeDir = Join-Path $tempRoot ('mediapm-probe-' + [System.Guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $probeDir | Out-Null
    Remove-JunkDirectory -Path $probeDir -Quiet
    if (Test-Path -LiteralPath $probeDir) {
        [Console]::Error.WriteLine("cannot remove directories under ${tempRoot}: the probe ${probeDir} survived")
        exit 1
    }
}

# Single mediapm-* glob at depth 1 under the OS temp dir.
#
# A symlink named mediapm-* is not a swept path. `-Directory` reports a link to
# a directory as a container, and Remove-TreeIteratively walks the path it is
# handed, so sweeping a link would unlink the link target's contents: a tree
# outside the sweep, which the janitor does not own. The sh twin never sees such
# a link, because `find -type d` tests the entry's own type. Skipping links here
# keeps the twins on the same set of paths, in a dry run and in a real one.
foreach ($dir in Get-ChildItem -LiteralPath $tempRoot -Directory -Force) {
    if ($dir.Name -like 'mediapm-*' -and -not $dir.LinkType) {
        Remove-JunkDirectory -Path $dir.FullName
    }
}

# A swept path has exactly two outcomes: removed, or named as failed. So the
# "found nothing" line belongs to a glob that matched nothing; a run that
# matched a path it could not remove prints its count line (`removed 0 ...`)
# and exits 1 through the failure summary below, instead of claiming it found
# no mediapm temp directory while naming one it left in place.
if ($removed -eq 0 -and $failed -eq 0) {
    Write-Output 'no mediapm temp directories found'
} else {
    if ($dryRun) {
        Write-Output "would remove $removed mediapm temp director(ies)"
    } else {
        Write-Output "removed $removed mediapm temp director(ies)"
    }
}

if ($failed -gt 0) {
    [Console]::Error.WriteLine("$failed director(ies) could not be removed")
    exit 1
}
