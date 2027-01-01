---
name: commit-staged
description: Produce a commit message for the currently staged changes and commit by default.
argument-hint: Optional extras (e.g., ticket=ABC-123). To skip committing, pass `commitNow=no`.
---

# Commit staged change

**Never ask for confirmation or clarification. Always proceed automatically using best-effort defaults.**

## Workflow

1. **Read staged changes** (single compound command):

   ```shell
   git diff --cached --name-status --no-color && git --no-pager diff --cached --staged --patch --no-color
   ```

   If not executed, produce a best-effort commit message from available context and stop.

2. **Compose commit message**
   - Inspect output and repository conventions (`.commitlintrc.mjs`, `.agents/`, changelog).
   - Header must be `type(scope): subject` (scope required); never use crate/tool-prefixed headers like `mediapm: ...`, `conductor: ...`, `cas: ...`.
   - Subject ~50 chars. Optional body (each line <= 72 chars). Footer (BREAKING CHANGE / Refs / Ticket) including `${input:extra}` if provided.
   - If commitlint rejects formatting/length, rewrap and retry until it passes.

3. **Create the commit** (skip if `${input:commitNow}` is `no`; run in one shell block)

   **PowerShell:**

   ```powershell
   (@'
   <full commit message>
   '@ | git commit --file=-) ; git rev-parse HEAD
   ```

   **Bash/zsh:**

   ```bash
   (git commit --file - <<'MSG'
   <full commit message>
   MSG
   ) && git rev-parse HEAD
   ```

   If quoting/heredoc syntax fails, retry up to 3 corrected forms. For other failures, report error and do not touch the index.

4. **Output**: 1-2 line summary, `Commit message` block, `Commit result` (exit status + SHA) if run, and 1-3 line justification.

## Rules

- Only run the two approved shell commands. Never run `git add`, `git reset`, or change the index.

## Inputs

- `${input:extra}` — optional footer text
- `${input:commitNow}` — `no` to skip committing; default is to commit
