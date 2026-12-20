//! Full template interpolation engine for step input resolution.
//!
//! Supports `${step_output["<id>"]["<name>"]}`, `${external_data.<hash>}`,
//! `${env.<VAR>}`, `${*<token>}`, `${inputs.<name>}`, platform conditionals,
//! exists ternaries (`${ref ? true | false}`), comparison operators, escape
//! sequences, and post-processing selectors (`:zip(member)`, `:file(path)`,
//! `:folder(path)`).
//!
//! # Resolution order
//!
//! 1. Escape `\${` → literal `$`.
//! 2. Extract `${...}` segments with proper brace nesting.
//! 3. For each segment, determine whether it is a:
//!    - **Platform conditional** — `context.os <op> "value" ? ... : ...`
//!    - **Exists ternary** — `ref_expr ? true | false`
//!    - **Base reference** — `step_output["<id>"]["<name>"]`,
//!      `external_data.<hash>`, `env.<VAR>`, `*<token>`, or `inputs.<name>`.
//!
//! # Quoting
//!
//! A `step_output` reference names its step id and output in double quotes
//! inside brackets. The segment scanner tracks those quotes, so a `}` or `{`
//! inside a quoted name never changes brace nesting.
//! 4. Apply chained post-processing selectors (`:zip`, `:file`, `:folder`)
//!    from right to left.
//! 5. Resolve and stringify for [`resolve_template`]; references that resolve
//!    to binary (`:zip`, `:file`, `:folder` selectors) stay as
//!    `ResolvedValue::Bytes`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use mediapm_cas::Hash;

use mediapm_utils::dir_gate::DirGate;

use crate::error::ConductorError;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Context injected into every template resolution call.
///
/// Generic parameter `C` is the concrete CAS type (see [`mediapm_cas::CasApi`]).
pub struct TemplateContext<'a, C> {
    /// Optional CAS handle for fetching external data and step-output content.
    pub cas: Option<&'a C>,
    /// Step outputs: map from `step_id` → (`output_name` → content hash).
    pub step_outputs: &'a BTreeMap<String, BTreeMap<String, Hash>>,
    /// Host environment variables.
    pub env_vars: &'a BTreeMap<String, String>,
    /// Unpack tokens: token name → raw binary data (archives, blobs).
    pub tokens: &'a BTreeMap<String, Vec<u8>>,
    /// Sandbox directory for materialization directives (`:file`, `:folder`).
    pub sandbox_dir: Option<&'a Path>,
    /// Host OS string for platform conditional evaluation
    /// (e.g. `"macos"`, `"linux"`, `"windows"`).
    pub host_os: &'a str,
    /// Resolved input values for the current step.
    /// Populated for command-parts resolution; empty during input resolution.
    pub inputs: &'a BTreeMap<String, String>,
    /// Collector for the inputs a `:file` or `:folder` selector stages.
    ///
    /// A selector knows the bytes it consumed and the destination it staged
    /// them at; the caller knows which record has to remember both, so the
    /// caller hands over a map to fill. `None` wherever nothing records
    /// staging — a template resolved for its text writes into a sandbox at
    /// most, and no instance is asking what it wrote.
    pub staged_inputs: Option<&'a Mutex<StagedInputs>>,
    /// Runtime gate guarding sandbox directory creation.
    ///
    /// Every directory a selector creates is an ancestor-or-self write under
    /// the conductor runtime tmp tree. Running those writes inside the gate is
    /// what keeps a shut-down facade's tmp tree from being resurrected after
    /// its owner removed it; a write outside the gate re-creates `tmp` and
    /// leaves it for the janitor.
    pub runtime_gate: Option<&'a Arc<DirGate>>,
}

/// Inputs a command staged into its sandbox, keyed by sandbox-relative
/// destination.
///
/// The value is the hash of the bytes the selector consumed: the blob a
/// `:file` selector wrote, and the archive a `:folder` selector extracted. A
/// folder records the archive rather than its members because the archive is
/// the single object the command was handed; no member came from an object of
/// its own.
///
/// The destination is sandbox-relative on purpose. A command receives absolute
/// paths inside a sandbox named for the instance key, so recording the path the
/// command ran with would make every run's record different for the same work.
pub type StagedInputs = BTreeMap<String, Hash>;

/// Result of resolving a single template reference.
#[derive(Debug, Clone)]
pub enum ResolvedValue {
    /// Plain string value (most common — step output, env var, etc.).
    String(String),
    /// Binary data (from `external_data`, zip extraction, or unpack token).
    Bytes(Vec<u8>),
    /// File materialized to the sandbox at the given path.
    MaterializedFile(PathBuf),
    /// Folder materialized to the sandbox at the given path.
    MaterializedFolder(PathBuf),
}

impl ResolvedValue {
    /// Convert to `String` for interpolation into a template result.
    fn into_string(self) -> Result<String, ConductorError> {
        match self {
            ResolvedValue::String(s) => Ok(s),
            ResolvedValue::Bytes(b) => String::from_utf8(b).map_err(|e| {
                ConductorError::Workflow(format!(
                    "template: binary content is not valid UTF-8: {e}",
                ))
            }),
            ResolvedValue::MaterializedFile(p) | ResolvedValue::MaterializedFolder(p) => {
                Ok(p.to_string_lossy().to_string())
            }
        }
    }

    /// Convert to `Vec<u8>` for binary content resolution.
    fn into_bytes(self) -> Result<Vec<u8>, ConductorError> {
        match self {
            ResolvedValue::String(s) => Ok(s.into_bytes()),
            ResolvedValue::Bytes(b) => Ok(b),
            ResolvedValue::MaterializedFile(_) | ResolvedValue::MaterializedFolder(_) => {
                Err(ConductorError::Workflow(
                    "template: cannot convert materialized path to raw bytes".to_string(),
                ))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Parsed reference types
// ---------------------------------------------------------------------------

/// The kind of a base reference (before post-processing selectors).
#[derive(Debug, Clone, PartialEq)]
enum BaseRef {
    /// `${step_output["<step_id>"]["<output_name>"]}`
    StepOutput { step_id: String, output: String },
    /// `${external_data.<hash>}`
    ExternalData(Hash),
    /// `${env.<VAR>}`
    Env(String),
    /// `${*<token>}` — unpack token for archive expansion.
    UnpackToken(String),
    /// `${inputs.<name>}` — resolved step input value.
    Input(String),
    /// `${*inputs.<name>}` — splat a `string_list` input into multiple command
    /// parts (JSON-decodes `Vec<String>` from the resolved value).
    UnpackInput(String),
}

/// A post-processing selector applied to a resolved value.
#[derive(Debug, Clone, PartialEq)]
enum PostSelector {
    /// `:zip(<member>)` — extract a member from ZIP binary data.
    Zip(String),
    /// `:file(<path>)` — write resolved content to sandbox, return path.
    File(String),
    /// `:folder(<path>)` — extract archive to sandbox folder, return path.
    Folder(String),
}

/// A fully parsed reference expression.
#[derive(Debug, Clone, PartialEq)]
struct ParsedReference {
    /// Optional conditional guard (comparison or exists).
    conditional: Option<ConditionalExpr>,
    /// Base reference (filled when there is no conditional).
    base: Option<BaseRef>,
    /// Chained post-processing selectors (applied left-to-right).
    selectors: Vec<PostSelector>,
}

/// A parsed platform conditional `context.os <op> "value" ? <true_val> : <false_val>`.
#[derive(Debug, Clone, PartialEq)]
struct ParsedConditional {
    /// Left-hand side of the comparison (e.g. `context.os`).
    lhs: String,
    /// Comparison operator.
    op: ComparisonOp,
    /// Right-hand side literal value (quoted string).
    rhs: String,
    /// True branch expression (may contain nested `${}`, resolved recursively).
    true_expr: String,
    /// False branch expression.
    false_expr: String,
}

/// A parsed exists ternary `${ref_expr ? true_branch | false_branch}`.
///
/// The `ref_expr` is resolved; if non-empty, the true branch is used,
/// otherwise the false branch.
#[derive(Debug, Clone, PartialEq)]
#[expect(
    clippy::struct_field_names,
    reason = "the true/false expression pair names the ternary branches directly and renaming would obscure template semantics"
)]
struct ParsedExistsTernary {
    /// Reference expression to check for existence (may include selectors).
    ref_expr: String,
    /// Expression when the reference resolves to a non-empty value.
    true_expr: String,
    /// Expression when the reference is empty or absent.
    false_expr: String,
}

/// Types of conditional expressions in templates.
#[derive(Debug, Clone, PartialEq)]
enum ConditionalExpr {
    /// Comparison conditional: `context.os == "value" ? true_branch : false_branch`.
    Comparison(ParsedConditional),
    /// Exists ternary: `ref_expr ? true_branch | false_branch`.
    Exists(ParsedExistsTernary),
}

/// Supported comparison operators.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ComparisonOp {
    Eq,  // ==
    Neq, // !=
    Lt,  // <
    Le,  // <=
    Gt,  // >
    Ge,  // >=
}

impl ComparisonOp {
    fn evaluate(self, lhs: &str, rhs: &str) -> bool {
        match self {
            ComparisonOp::Eq => lhs == rhs,
            ComparisonOp::Neq => lhs != rhs,
            ComparisonOp::Lt => lhs < rhs,
            ComparisonOp::Le => lhs <= rhs,
            ComparisonOp::Gt => lhs > rhs,
            ComparisonOp::Ge => lhs >= rhs,
        }
    }
}

// ---------------------------------------------------------------------------
// Parsing constants
// ---------------------------------------------------------------------------

/// Sentinel used to represent escaped `\${` during interpolation.
const ESCAPED_SENTINEL: &str = "\x00ESC_DOLLAR_BRACE\x00";

// ---------------------------------------------------------------------------
// Main entry points
// ---------------------------------------------------------------------------

/// Resolves a template string, returning the fully interpolated result.
///
/// All references are resolved and stringified. Binary content from CAS is
/// decoded as UTF-8.
pub async fn resolve_template<C: mediapm_cas::CasApi + Send + Sync>(
    template: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<String, ConductorError> {
    // 1. Handle escape sequences.
    let processed = template.replace("\\${", ESCAPED_SENTINEL);

    // 2. Parse into segments.
    let segments = parse_into_segments(&processed)?;

    // 3. Resolve each reference segment.
    let mut result = String::new();
    for segment in &segments {
        match segment {
            Segment::Text(text) => result.push_str(text),
            Segment::Reference(parsed) => {
                let value = resolve_parsed_reference(parsed, ctx).await?;
                result.push_str(&value.into_string()?);
            }
        }
    }

    // 4. Restore escape sentinels.
    Ok(result.replace(ESCAPED_SENTINEL, "${"))
}

/// Resolves a template string into raw binary content.
///
/// For references that resolve to binary (`external_data`, zip members, unpack
/// tokens), the raw bytes are returned. For string values, UTF-8 encoding
/// is used.
///
/// Test-only: the byte-resolution behaviour this entry point exposes is live
/// in production through the `:zip`, `:file`, and `:folder` selectors in
/// `resolve_parsed_reference`, but no production caller needs a top-level
/// byte-oriented template resolution, so it is exercised by tests only.
#[cfg(test)]
pub async fn resolve_content<C: mediapm_cas::CasApi + Send + Sync>(
    template: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<Vec<u8>, ConductorError> {
    let processed = template.replace("\\${", ESCAPED_SENTINEL);
    let segments = parse_into_segments(&processed)?;

    // If the template is a single reference, return its bytes directly.
    if let [Segment::Reference(parsed)] = &segments[..] {
        let value = resolve_parsed_reference(parsed, ctx).await?;
        return value.into_bytes();
    }

    // Otherwise, resolve as string and encode.
    let string_result = resolve_template(template, ctx).await?;
    Ok(string_result.into_bytes())
}

/// Everything one command's resolution answers.
///
/// Kept as one value rather than two tuple elements: the argv and the inputs
/// staged on the way are read by one caller, and a tuple of two vectors says
/// nothing about what the second element is.
///
/// The per-part determinism classification is computed where it is needed —
/// [`is_deterministic_command_part`], called by the input-resolution side of the
/// instance key — rather than carried beside the argv: a flag recorded next to a
/// value that nothing reads is a second answer to a question one place already
/// answers.
pub struct ResolvedCommandParts {
    /// Resolved argv, one element per part that produced a value.
    pub parts: Vec<String>,
    /// Inputs the command's selectors staged, keyed by sandbox-relative
    /// destination; see [`StagedInputs`].
    pub staged_inputs: StagedInputs,
}

/// Resolves a slice of command parts, expanding splat references
/// (`${*inputs.<name>}`) into their constituent elements.
///
/// Each part is resolved as a template.  If the raw part matches the splat
/// pattern `${*inputs.<name>}`, the named input is JSON-decoded as
/// `Vec<String>` and its elements are inserted in place. Every `:file` and
/// `:folder` selector a part carries stages its bytes into the sandbox the
/// context names, and the destination and source object are collected into
/// [`ResolvedCommandParts::staged_inputs`] as they are staged.
pub async fn resolve_command_parts<C: mediapm_cas::CasApi + Send + Sync>(
    command_parts: &[String],
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedCommandParts, ConductorError> {
    let staged = Mutex::new(StagedInputs::new());
    let ctx = &TemplateContext { staged_inputs: Some(&staged), ..*ctx };
    let mut resolved = Vec::with_capacity(command_parts.len());

    for part in command_parts {
        let trimmed = part.trim();

        // Detect splat reference: `${*inputs.<name>}` only — not exists ternaries
        // such as `${*inputs.<name> ? -i | ''}` which must route through the
        // full template engine.
        if let Some(splat_inner) = trimmed
            .strip_prefix("${")
            .and_then(|s| s.strip_suffix('}'))
            .map(str::trim)
            .filter(|inner| !inner.contains('?'))
            .and_then(|s| s.strip_prefix("*inputs."))
        {
            let name = splat_inner.trim().to_string();
            if name.is_empty() {
                return Err(ConductorError::Workflow(
                    "template: empty inputs splat in command parts '${{*inputs.}}'".to_string(),
                ));
            }
            let raw = ctx.inputs.get(&name).ok_or_else(|| {
                ConductorError::Workflow(format!(
                    "template: input '${{*inputs.{name}}}' in command parts not found",
                ))
            })?;
            let parts: Vec<String> = if raw.trim().is_empty() {
                Vec::new()
            } else if let Ok(parsed) = serde_json::from_str::<Vec<String>>(raw) {
                parsed
            } else {
                vec![raw.clone()]
            };
            resolved.extend(parts);
        } else {
            let value = resolve_template(part, ctx).await?;
            if !value.is_empty() && value != "''" {
                resolved.push(value);
            }
        }
    }

    // No lock is held across an await: every selector took it for the insert
    // and released it, so this read cannot block.
    let staged_inputs = staged.into_inner().map_err(|_| {
        ConductorError::Internal("template: the staged-input collector is poisoned".to_string())
    })?;
    Ok(ResolvedCommandParts { parts: resolved, staged_inputs })
}

/// Classifies a command-part template as deterministic.
///
/// Everything is deterministic by default; these constructs flip a part
/// nondeterministic:
/// - an OS conditional (`context.os <op> "value" ? ... : ...`),
/// - an environment reference (`${env.<VAR>}`), and
/// - a sandbox path selector (`:file(...)` / `:folder(...)`), whose resolved
///   value embeds the per-instance sandbox directory path.
///
/// Nondeterministic parts still execute, and the hashes of their resolved
/// values are recorded on the instance; what the classification decides is which
/// resolved bindings [`crate::instance_key`] treats as key material. A host OS,
/// environment, or sandbox layout can therefore change what runs without
/// producing a false cache hit for work recorded under a different one.
///
/// The scan is conservative (a match anywhere flips the whole part): the
/// cost of a false nondeterministic is one extra execution, while a false
/// deterministic would risk stale reuse.
#[must_use]
pub(crate) fn is_deterministic_command_part(template: &str) -> bool {
    !(template.contains("${env.")
        || template.contains("context.os")
        || template.contains(":file(")
        || template.contains(":folder("))
}

// ---------------------------------------------------------------------------
// Segment parsing
// ---------------------------------------------------------------------------

/// A segment of a parsed template.
#[derive(Debug, Clone)]
enum Segment {
    /// Literal text (pass through).
    Text(String),
    /// A `${...}` reference.
    Reference(ParsedReference),
}

/// Parses a template string into segments of text and `${...}` references.
fn parse_into_segments(template: &str) -> Result<Vec<Segment>, ConductorError> {
    let bytes = template.as_bytes();
    let len = bytes.len();
    let mut segments: Vec<Segment> = Vec::new();
    let mut pos = 0;

    while pos < len {
        // Look for `${`
        if pos + 1 < len && bytes[pos] == b'$' && bytes[pos + 1] == b'{' {
            let open = pos;
            pos += 2; // skip past `${`

            // Find matching `}` with proper nesting. A quoted name inside a
            // bracket reference is skipped whole, so its braces do not count.
            let mut depth: u32 = 1;
            let start = pos;
            while pos < len && depth > 0 {
                match bytes[pos] {
                    b'"' => {
                        pos = skip_quoted(bytes, pos);
                        continue;
                    }
                    b'{' => depth += 1,
                    b'}' => depth -= 1,
                    _ => {}
                }
                if depth > 0 {
                    pos += 1;
                }
            }

            if depth != 0 {
                return Err(ConductorError::Workflow(format!(
                    "template: unclosed '${{' at position {open}",
                )));
            }

            let expr = &template[start..pos];
            let parsed = parse_reference_expr(expr)?;
            segments.push(Segment::Reference(parsed));
            pos += 1; // skip past `}`
        } else {
            // Accumulate literal text.
            let text_start = pos;
            while pos < len && !(bytes[pos] == b'$' && pos + 1 < len && bytes[pos + 1] == b'{') {
                pos += 1;
            }
            segments.push(Segment::Text(template[text_start..pos].to_string()));
        }
    }

    Ok(segments)
}

/// Returns the position just past the quoted string that starts at `start`.
///
/// A backslash escapes the next byte, so `\"` does not close the string. An
/// unterminated quote returns the input length, which leaves the enclosing
/// brace scan unbalanced and reported as an unclosed `${`.
fn skip_quoted(bytes: &[u8], start: usize) -> usize {
    let mut pos = start + 1;
    while pos < bytes.len() {
        match bytes[pos] {
            b'\\' => pos += 2,
            b'"' => return pos + 1,
            _ => pos += 1,
        }
    }
    bytes.len()
}

// ---------------------------------------------------------------------------
// Expression parsing
// ---------------------------------------------------------------------------

/// Parses the content inside `${...}` (after the opening `${` and before the
/// matching `}`).
fn parse_reference_expr(expr: &str) -> Result<ParsedReference, ConductorError> {
    let expr = expr.trim();

    // Check for platform conditional: `context.os <op> "value" ? ... : ...`
    if let Some(cond) = try_parse_conditional(expr) {
        return Ok(ParsedReference {
            conditional: Some(ConditionalExpr::Comparison(cond)),
            base: None,
            selectors: Vec::new(),
        });
    }

    // Check for exists ternary: `ref_expr ? true_branch | false_branch`
    if let Some(exists) = try_parse_exists_ternary(expr) {
        return Ok(ParsedReference {
            conditional: Some(ConditionalExpr::Exists(exists)),
            base: None,
            selectors: Vec::new(),
        });
    }

    // Split off post-processing selectors (`:zip(...)`, `:file(...)`, `:folder(...)`).
    let (base_str, selectors) = parse_selectors(expr)?;

    // Parse the base reference.
    let base = parse_base_ref(&base_str)?;

    Ok(ParsedReference { conditional: None, base: Some(base), selectors })
}

/// Tries to parse an exists ternary expression.
///
/// Format: `<ref_expr> ? <true_branch> | <false_branch>`
///
/// The `<ref_expr>` is resolved and checked for non-empty existence.  If the
/// reference expression contains a `?` at depth zero (from selectors like
/// `:file(...)`) this returns `None` and the caller falls through to normal
/// reference parsing.
fn try_parse_exists_ternary(expr: &str) -> Option<ParsedExistsTernary> {
    let trimmed = expr.trim();

    // Must not start with `context.` (that's a comparison conditional).
    if trimmed.starts_with("context.") {
        return None;
    }

    // Find the first unbraced `?`.
    let bytes = trimmed.as_bytes();
    let _len = bytes.len();
    let mut depth = 0u32;
    let mut q_pos = None;

    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            b'?' if depth == 0 => {
                q_pos = Some(i);
                break;
            }
            _ => {}
        }
    }

    let q_pos = q_pos?;

    // No `?` at position 0 — there must be a ref expression before it.
    if q_pos == 0 {
        return None;
    }

    let ref_expr = trimmed[..q_pos].trim().to_string();
    let rest = trimmed[q_pos + 1..].trim();

    // Find the first unbraced `|` in the rest (branch separator).
    let bytes2 = rest.as_bytes();
    let _len2 = bytes2.len();
    let mut depth2 = 0u32;
    let mut pipe_pos = None;

    for (i, &b) in bytes2.iter().enumerate() {
        match b {
            b'{' => depth2 += 1,
            b'}' => depth2 = depth2.saturating_sub(1),
            b'|' if depth2 == 0 => {
                pipe_pos = Some(i);
                break;
            }
            _ => {}
        }
    }

    let pipe_pos = pipe_pos?;
    let true_expr = rest[..pipe_pos].trim().to_string();
    let false_expr = rest[pipe_pos + 1..].trim().to_string();

    Some(ParsedExistsTernary { ref_expr, true_expr, false_expr })
}

/// Tries to parse a platform conditional expression.
///
/// Format: `context.os <op> "value" ? <true_expr> : <false_expr>`
fn try_parse_conditional(expr: &str) -> Option<ParsedConditional> {
    let trimmed = expr.trim();
    if !trimmed.starts_with("context.") {
        return None;
    }

    // Find the `?` that separates condition from branches.
    let bytes = trimmed.as_bytes();
    let len = bytes.len();
    let mut q_pos = None;
    let mut depth = 0u32;

    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            b'?' if depth == 0 => {
                q_pos = Some(i);
                break;
            }
            _ => {}
        }
    }

    let q_pos = q_pos?;
    if q_pos + 1 >= len {
        return None;
    }

    // Split condition from the rest.
    let condition_part = trimmed[..q_pos].trim();
    let rest = trimmed[q_pos + 1..].trim();

    // Find the `:` that separates true/false branches (with brace awareness).
    let bytes2 = rest.as_bytes();
    let mut colon_pos = None;
    let mut depth2 = 0u32;

    for (i, &b) in bytes2.iter().enumerate() {
        match b {
            b'{' => depth2 += 1,
            b'}' => depth2 = depth2.saturating_sub(1),
            b':' if depth2 == 0 => {
                colon_pos = Some(i);
                break;
            }
            _ => {}
        }
    }

    let colon_pos = colon_pos?;
    let true_expr = rest[..colon_pos].trim().to_string();
    let false_expr = rest[colon_pos + 1..].trim().to_string();

    // Parse the condition part: `lhs <op> "rhs"`
    let (lhs, op_str, quoted_rhs) = parse_condition_expression(condition_part)?;
    let rhs = unquote_string(quoted_rhs)?;

    let op = match op_str {
        "==" => ComparisonOp::Eq,
        "!=" => ComparisonOp::Neq,
        "<" => ComparisonOp::Lt,
        "<=" => ComparisonOp::Le,
        ">" => ComparisonOp::Gt,
        ">=" => ComparisonOp::Ge,
        _ => return None,
    };

    Some(ParsedConditional {
        lhs: lhs.to_string(),
        op,
        rhs: rhs.to_string(),
        true_expr,
        false_expr,
    })
}

/// Parses the condition part `context.os == "value"` into (lhs, op, `quoted_rhs`).
fn parse_condition_expression(s: &str) -> Option<(&str, &str, &str)> {
    // Try each operator in descending length order to match `<=`, `>=`, `!=` first.
    for op_str in &["<=", ">=", "!=", "==", "<", ">"] {
        if let Some(pos) = s.find(op_str) {
            let lhs = s[..pos].trim();
            let rhs = s[pos + op_str.len()..].trim();
            if !lhs.is_empty() && !rhs.is_empty() {
                return Some((lhs, op_str, rhs));
            }
        }
    }
    None
}

/// Strips surrounding quotes from a string value. Returns `None` if not quoted.
fn unquote_string(s: &str) -> Option<&str> {
    let s = s.trim();
    if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')) {
        Some(&s[1..s.len() - 1])
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Selector parsing
// ---------------------------------------------------------------------------

/// Splits an expression into a base reference string and a list of post-processing
/// selectors (parsed right-to-left).  Returns `("base_expr", [PostSelector])`.
#[expect(
    clippy::unnecessary_wraps,
    reason = "selector parsing keeps a Result signature to match surrounding template parser fallibility and future validation hooks"
)]
fn parse_selectors(expr: &str) -> Result<(String, Vec<PostSelector>), ConductorError> {
    let expr = expr.trim();
    let mut remaining = expr;
    let mut selectors: Vec<PostSelector> = Vec::new();

    // Selectors are appended right-to-left: `base:zip(a):file(b)`.
    loop {
        let trimmed = remaining.trim_end();
        if let Some((sel, rest)) = split_last_selector(trimmed) {
            selectors.push(sel);
            remaining = rest;
        } else {
            break;
        }
    }

    selectors.reverse(); // Restore application order (leftmost selector first).
    Ok((remaining.to_string(), selectors))
}

/// Collects every CAS hash one template string reads through
/// `${external_data.<hash>}`.
///
/// The walk follows the resolver instead of matching text: it parses the string
/// with the same segment scanner (which counts nested braces and honours `\${`
/// escapes), takes the base reference of every reference, and descends into both
/// branches of a conditional, because either branch is resolved depending on the
/// environment. Selector arguments are not descended into: `:file(…)`, `:zip(…)`,
/// and `:folder(…)` take a literal path or member, which the resolver never
/// interpolates. A string the scanner cannot parse yields nothing — the resolver
/// is what reports a malformed template.
///
/// Each hash appears once, in the order the template names it, so a rejection
/// message built from the result reads in template order and does not repeat
/// itself when both branches of a conditional name the same bytes.
///
/// The document invariant in `config::documents` uses this, so the two agree by
/// construction about which strings name bytes.
#[must_use]
pub(crate) fn external_data_hashes(template: &str) -> Vec<Hash> {
    let mut hashes = Vec::new();
    collect_external_data_hashes(template, &mut hashes);
    hashes
}

/// Appends one hash unless an earlier part of the same template already named
/// it.
fn push_hash(hashes: &mut Vec<Hash>, hash: Hash) {
    if !hashes.contains(&hash) {
        hashes.push(hash);
    }
}

/// Walks one template string, appending the hashes it reads.
fn collect_external_data_hashes(template: &str, hashes: &mut Vec<Hash>) {
    let processed = template.replace("\\${", ESCAPED_SENTINEL);
    let Ok(segments) = parse_into_segments(&processed) else {
        return;
    };

    for segment in &segments {
        let Segment::Reference(parsed) = segment else {
            continue;
        };

        if let Some(conditional) = &parsed.conditional {
            match conditional {
                ConditionalExpr::Comparison(comparison) => {
                    collect_conditional_branch_hashes(&comparison.true_expr, hashes);
                    collect_conditional_branch_hashes(&comparison.false_expr, hashes);
                }
                ConditionalExpr::Exists(exists) => {
                    // The guard is resolved as written, so a bare
                    // `external_data.<hash>` there is text the resolver never
                    // reads; only a `${…}` form is a reference.
                    collect_external_data_hashes(&exists.ref_expr, hashes);
                    collect_conditional_branch_hashes(&exists.true_expr, hashes);
                    collect_conditional_branch_hashes(&exists.false_expr, hashes);
                }
            }
            continue;
        }

        if let Some(BaseRef::ExternalData(hash)) = &parsed.base {
            push_hash(hashes, *hash);
        }
    }
}

/// Walks one conditional branch, which is either a bare reference expression or
/// a template of its own.
///
/// The resolver wraps a branch that names a reference before resolving it, so
/// the walk wraps it the same way.
fn collect_conditional_branch_hashes(branch: &str, hashes: &mut Vec<Hash>) {
    let trimmed = branch.trim();

    if is_bare_reference_expression(trimmed) {
        collect_external_data_hashes(&format!("${{{trimmed}}}"), hashes);
    } else {
        collect_external_data_hashes(trimmed, hashes);
    }
}

/// Collects every `(step_id, output_name)` pair one template string references
/// through `${step_output["…"]["…"]}`.
///
/// The walk is the same one [`external_data_hashes`] performs, and for the same
/// reasons: it follows the resolver's segment scanner (brace nesting, quotes,
/// `\${` escapes) and descends into both branches of a conditional, because
/// either branch may be taken. The coordinator's required-output scan reads this
/// so it agrees with the resolver about which outputs a step must produce, with
/// no separate pattern to keep in step.
///
/// A string the scanner cannot parse yields nothing: the resolver reports a
/// malformed template, and a scan that guessed at half a reference would demand
/// an output no resolution could read.
#[must_use]
pub(crate) fn step_output_references(template: &str) -> Vec<(String, String)> {
    let mut references = Vec::new();
    collect_step_output_references(template, &mut references);
    references
}

/// Walks one template string, appending the step outputs it reads.
fn collect_step_output_references(template: &str, references: &mut Vec<(String, String)>) {
    let processed = template.replace("\\${", ESCAPED_SENTINEL);
    let Ok(segments) = parse_into_segments(&processed) else {
        return;
    };

    for segment in &segments {
        let Segment::Reference(parsed) = segment else {
            continue;
        };

        if let Some(conditional) = &parsed.conditional {
            match conditional {
                ConditionalExpr::Comparison(comparison) => {
                    collect_conditional_branch_step_outputs(&comparison.true_expr, references);
                    collect_conditional_branch_step_outputs(&comparison.false_expr, references);
                }
                ConditionalExpr::Exists(exists) => {
                    collect_step_output_references(&exists.ref_expr, references);
                    collect_conditional_branch_step_outputs(&exists.true_expr, references);
                    collect_conditional_branch_step_outputs(&exists.false_expr, references);
                }
            }
            continue;
        }

        if let Some(BaseRef::StepOutput { step_id, output }) = &parsed.base {
            references.push((step_id.clone(), output.clone()));
        }
    }
}

/// Walks one conditional branch for step-output references, wrapping a bare
/// reference expression the same way the resolver does.
fn collect_conditional_branch_step_outputs(branch: &str, references: &mut Vec<(String, String)>) {
    let trimmed = branch.trim();

    if is_bare_reference_expression(trimmed) {
        collect_step_output_references(&format!("${{{trimmed}}}"), references);
    } else {
        collect_step_output_references(trimmed, references);
    }
}

/// Validates one template string's syntax without resolving anything.
///
/// Every `${…}` segment is parsed by the same scanner and reference parser
/// the resolver uses, and conditional branches are validated recursively, so a
/// malformed reference is rejected here exactly as it would be at resolution
/// time. Nothing is expanded and no reference is looked up: this judges grammar
/// only, and the document invariants judge whether a named step or hash exists.
///
/// # Errors
///
/// Returns the parser's [`ConductorError::Workflow`] naming the first malformed
/// construct.
pub(crate) fn validate_template(template: &str) -> Result<(), ConductorError> {
    let processed = template.replace("\\${", ESCAPED_SENTINEL);
    let segments = parse_into_segments(&processed)?;

    for segment in &segments {
        let Segment::Reference(parsed) = segment else {
            continue;
        };
        let Some(conditional) = &parsed.conditional else {
            continue;
        };
        match conditional {
            ConditionalExpr::Comparison(comparison) => {
                validate_conditional_branch(&comparison.true_expr)?;
                validate_conditional_branch(&comparison.false_expr)?;
            }
            ConditionalExpr::Exists(exists) => {
                validate_conditional_branch(&exists.ref_expr)?;
                validate_conditional_branch(&exists.true_expr)?;
                validate_conditional_branch(&exists.false_expr)?;
            }
        }
    }

    Ok(())
}

/// Validates one conditional branch, wrapping a bare reference expression the
/// same way the resolver does.
fn validate_conditional_branch(branch: &str) -> Result<(), ConductorError> {
    let trimmed = branch.trim();

    if trimmed.is_empty() || trimmed == "''" || trimmed == "\"\"" {
        return Ok(());
    }

    if is_bare_reference_expression(trimmed) {
        validate_template(&format!("${{{trimmed}}}"))
    } else {
        validate_template(trimmed)
    }
}

/// Parses the last `:name(args)` suffix from an expression.
fn split_last_selector(expr: &str) -> Option<(PostSelector, &str)> {
    for (prefix, ctor) in &SEL_PREFIXES {
        if let Some((arg, remaining)) = split_suffix_by_prefix(expr, prefix) {
            let selector = ctor(arg.to_string());
            return Some((selector, remaining));
        }
    }
    None
}

/// Static list of supported selector prefixes and their constructors.
#[expect(
    clippy::type_complexity,
    reason = "the selector dispatch table is a small fixed function-pointer map; introducing a type alias would add indirection without clarity"
)]
static SEL_PREFIXES: [(&str, fn(String) -> PostSelector); 3] = [
    (":zip(", |s| PostSelector::Zip(s)),
    (":file(", |s| PostSelector::File(s)),
    (":folder(", |s| PostSelector::Folder(s)),
];

/// Splits `expr` at the last occurrence of `prefix`, returning the argument
/// inside `prefix...)` and the expression before `prefix`.
///
/// Handles nested parentheses by tracking depth from the end.
fn split_suffix_by_prefix<'a>(expr: &'a str, prefix: &str) -> Option<(&'a str, &'a str)> {
    if !expr.ends_with(')') {
        return None;
    }

    // Find the matching '(' by scanning backwards from the end.
    let bytes = expr.as_bytes();
    let len = bytes.len();
    let mut depth = 0u32;
    let mut paren_open = None;

    for i in (0..len).rev() {
        match bytes[i] {
            b')' => depth += 1,
            b'(' => {
                if depth == 0 {
                    return None; // unbalanced
                }
                depth -= 1;
                if depth == 0 {
                    paren_open = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }

    let open_pos = paren_open?;

    // Check that the prefix immediately precedes the '('.
    let prefix_len = prefix.len();
    if open_pos + 1 < prefix_len {
        return None;
    }
    let prefix_start = open_pos + 1 - prefix_len; // position of ':' in `:name(`
    if expr[prefix_start..=open_pos] != *prefix {
        return None;
    }

    let arg = &expr[open_pos + 1..len - 1]; // inside the parens
    let remaining = &expr[..prefix_start];
    Some((arg, remaining))
}

// ---------------------------------------------------------------------------
// Base reference parsing
// ---------------------------------------------------------------------------

fn parse_base_ref(s: &str) -> Result<BaseRef, ConductorError> {
    let s = s.trim();

    // `${step_output["<step_id>"]["<output_name>"]}`
    //
    // Both levels are quoted bracket keys. A step id and an output name may
    // each contain dots and slashes (mediapm writes
    // `<mediapm#>.<sub#>/<tool>/<variant>` ids), so nothing is split on a
    // separator: the quotes are the only boundary.
    if s == "step_output" || s.starts_with("step_output.") || s.starts_with("step_output[") {
        if s.starts_with("step_output.") {
            return Err(ConductorError::Workflow(format!(
                "template: step_output reference '${{{s}}}' uses the removed dotted syntax; \
                 expected 'step_output[\"<step_id>\"][\"<output_name>\"]'",
            )));
        }
        let Some(rest) = s.strip_prefix("step_output") else {
            return Err(ConductorError::Workflow(format!(
                "template: unrecognized reference '${{{s}}}'",
            )));
        };
        let Some((step_id, rest)) = parse_bracket_string(rest) else {
            return Err(ConductorError::Workflow(format!(
                "template: invalid step_output reference '${{{s}}}' — expected \
                 'step_output[\"<step_id>\"][\"<output_name>\"]'",
            )));
        };
        let Some((output, rest)) = parse_bracket_string(rest) else {
            return Err(ConductorError::Workflow(format!(
                "template: invalid step_output reference '${{{s}}}' — expected \
                 'step_output[\"<step_id>\"][\"<output_name>\"]'",
            )));
        };
        if !rest.is_empty() {
            return Err(ConductorError::Workflow(format!(
                "template: invalid step_output reference '${{{s}}}' — trailing text '{rest}' \
                 after the output name",
            )));
        }
        if step_id.is_empty() || output.is_empty() {
            return Err(ConductorError::Workflow(format!(
                "template: invalid step_output reference '${{{s}}}' — the step id and output \
                 name must not be empty",
            )));
        }
        return Ok(BaseRef::StepOutput { step_id, output });
    }

    // `${external_data.<hash>}`
    if let Some(rest) = s.strip_prefix("external_data.") {
        let hash = rest.trim().parse::<Hash>().map_err(|e| {
            ConductorError::Workflow(format!(
                "template: invalid external_data hash '${{external_data.{rest}}}': {e}",
            ))
        })?;
        return Ok(BaseRef::ExternalData(hash));
    }

    // `${env.<VAR>}`
    if let Some(var_name) = s.strip_prefix("env.") {
        if var_name.is_empty() {
            return Err(ConductorError::Workflow(
                "template: empty env variable name '${{env.}}'".to_string(),
            ));
        }
        return Ok(BaseRef::Env(var_name.to_string()));
    }

    // `${*inputs.<name>}` — must check before generic `*` to avoid misparse.
    if let Some(name) = s.strip_prefix("*inputs.") {
        if name.is_empty() {
            return Err(ConductorError::Workflow(
                "template: empty inputs splat '${{*inputs.}}'".to_string(),
            ));
        }
        return Ok(BaseRef::UnpackInput(name.to_string()));
    }

    // `${*<token>}`
    if let Some(token) = s.strip_prefix('*') {
        if token.is_empty() {
            return Err(ConductorError::Workflow(
                "template: empty unpack token '${{*}}'".to_string(),
            ));
        }
        return Ok(BaseRef::UnpackToken(token.to_string()));
    }

    // `${inputs.<name>}`
    if let Some(name) = s.strip_prefix("inputs.") {
        if name.is_empty() {
            return Err(ConductorError::Workflow(
                "template: empty inputs reference '${{inputs.}}'".to_string(),
            ));
        }
        return Ok(BaseRef::Input(name.to_string()));
    }

    Err(ConductorError::Workflow(format!(
        "template: unrecognized reference '${{{s}}}' — expected step_output, \
         external_data, env, inputs, or *token",
    )))
}

/// Parses one leading `["<value>"]` bracket group.
///
/// Returns the unquoted value and the text after the closing `]`. A backslash
/// escapes the next byte inside the quotes (`\"` is a quote, `\\` a
/// backslash); any other escaped byte keeps both characters. `None` means the
/// text does not start with a well-formed group.
fn parse_bracket_string(s: &str) -> Option<(String, &str)> {
    let rest = s.strip_prefix('[')?.strip_prefix('"')?;
    let mut value = String::new();
    let mut chars = rest.char_indices();
    while let Some((index, c)) = chars.next() {
        match c {
            '\\' => {
                let (_, next) = chars.next()?;
                match next {
                    '"' => value.push('"'),
                    '\\' => value.push('\\'),
                    other => {
                        value.push('\\');
                        value.push(other);
                    }
                }
            }
            '"' => {
                let after = rest[index + 1..].strip_prefix(']')?;
                return Some((value, after));
            }
            other => value.push(other),
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Reference resolution
// ---------------------------------------------------------------------------

/// Resolves a parsed reference to a [`ResolvedValue`].
async fn resolve_parsed_reference<C: mediapm_cas::CasApi + Send + Sync>(
    parsed: &ParsedReference,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    // Handle conditional first (comparison or exists ternary).
    if let Some(cond) = &parsed.conditional {
        let resolved = match cond {
            ConditionalExpr::Comparison(c) => evaluate_comparison_conditional(c, ctx).await?,
            ConditionalExpr::Exists(e) => evaluate_exists_ternary(e, ctx).await?,
        };
        return Ok(ResolvedValue::String(resolved));
    }

    // Resolve base reference.
    let base = parsed.base.as_ref().ok_or_else(|| {
        ConductorError::Internal(
            "template: parsed reference without conditional or base".to_string(),
        )
    })?;

    let mut value = resolve_base_ref(base, ctx).await?;

    // Apply post-processing selectors in order.
    for selector in &parsed.selectors {
        value = apply_selector(value, selector, ctx).await?;
    }

    Ok(value)
}

/// Resolves a base reference to a [`ResolvedValue`].
async fn resolve_base_ref<C: mediapm_cas::CasApi + Send + Sync>(
    base: &BaseRef,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    match base {
        BaseRef::StepOutput { step_id, output } => resolve_step_output(step_id, output, ctx).await,
        BaseRef::ExternalData(hash) => resolve_external_data(*hash, ctx).await,
        BaseRef::Env(var_name) => resolve_env(var_name, ctx),
        BaseRef::UnpackToken(token) => resolve_unpack_token(token, ctx),
        BaseRef::Input(name) => resolve_input(name, ctx).await,
        BaseRef::UnpackInput(name) => resolve_unpack_input(name, ctx),
    }
}

/// Resolves `${step_output["<step_id>"]["<output>"]}`.
async fn resolve_step_output<C: mediapm_cas::CasApi + Send + Sync>(
    step_id: &str,
    output: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    let hash =
        ctx.step_outputs.get(step_id).and_then(|outputs| outputs.get(output)).ok_or_else(|| {
            ConductorError::Workflow(format!(
                "template: step output '${{step_output[\"{step_id}\"][\"{output}\"]}}' not found \
                 (step id '{step_id}' or output '{output}' missing)",
            ))
        })?;

    if let Some(cas) = ctx.cas {
        let data = cas.get(*hash).await.map_err(|e| {
            ConductorError::Workflow(format!(
                "template: step output '${{step_output[\"{step_id}\"][\"{output}\"]}}' hash \
                 '{hash}' not found in CAS: {e}",
            ))
        })?;
        return Ok(ResolvedValue::Bytes(data.to_vec()));
    }

    Ok(ResolvedValue::String(hash.to_string()))
}

/// Resolves `${external_data.<hash>}`.
///
/// A context with no store handle — which is how a step input resolves — hands
/// the reference on as the hash it names, the contract the sibling step-output
/// resolver already honours: the input surface carries the hash and the command
/// surface, which holds a handle, fetches the bytes it names. An existence test
/// on such a reference is therefore true, because the document naming the hash
/// is what the test asks about and the store is not consulted.
///
/// # Errors
///
/// Returns a workflow error when a handle is present and the object the hash
/// names is not in the store.
async fn resolve_external_data<C: mediapm_cas::CasApi + Send + Sync>(
    hash: Hash,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    let Some(cas) = ctx.cas else {
        return Ok(ResolvedValue::String(hash.to_string()));
    };

    let data = cas.get(hash).await.map_err(|e| {
        ConductorError::Workflow(format!(
            "template: external_data hash '{hash}' not found in CAS: {e}",
        ))
    })?;

    Ok(ResolvedValue::Bytes(data.to_vec()))
}

/// Resolves `${env.<VAR>}` from host environment variables.
fn resolve_env<C: mediapm_cas::CasApi + Send + Sync>(
    var_name: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    let value = ctx.env_vars.get(var_name).ok_or_else(|| {
        ConductorError::Workflow(format!(
            "template: environment variable '${{env.{var_name}}}' not found",
        ))
    })?;

    Ok(ResolvedValue::String(value.clone()))
}

/// Resolves `${*<token>}` from the tokens map.
fn resolve_unpack_token<C: mediapm_cas::CasApi + Send + Sync>(
    token: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    let data = ctx.tokens.get(token).ok_or_else(|| {
        ConductorError::Workflow(format!("template: unpack token '${{*{token}}}' not found"))
    })?;

    Ok(ResolvedValue::Bytes(data.clone()))
}

/// Resolves `${inputs.<name>}` from the resolved step inputs.
///
/// When a CAS handle is available and the bound value parses as a content
/// hash, fetches the referenced bytes so downstream `:file(...)` selectors
/// materialize payload content rather than the hash literal.
async fn resolve_input<C: mediapm_cas::CasApi + Send + Sync>(
    name: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    let value = ctx.inputs.get(name).ok_or_else(|| {
        ConductorError::Workflow(format!("template: input '${{inputs.{name}}}' not found"))
    })?;

    if let Some(cas) = ctx.cas
        && let Ok(hash) = value.trim().parse::<Hash>()
    {
        let data = cas.get(hash).await.map_err(|e| {
            ConductorError::Workflow(format!(
                "template: input '${{inputs.{name}}}' hash '{hash}' not found in CAS: {e}",
            ))
        })?;
        return Ok(ResolvedValue::Bytes(data.to_vec()));
    }

    Ok(ResolvedValue::String(value.clone()))
}

/// Resolves `${*inputs.<name>}` — fetches the input value and JSON-decodes it
/// as `Vec<String>` for command-part splatting.
fn resolve_unpack_input<C: mediapm_cas::CasApi + Send + Sync>(
    name: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    let raw = ctx.inputs.get(name).ok_or_else(|| {
        ConductorError::Workflow(format!("template: input '${{*inputs.{name}}}' not found"))
    })?;

    // Parse as JSON array of strings.
    let parts: Vec<String> = serde_json::from_str(raw).map_err(|e| {
        ConductorError::Workflow(format!(
            "template: input '${{*inputs.{name}}}' is not a valid JSON array of strings: {e}",
        ))
    })?;

    Ok(ResolvedValue::String(serde_json::to_string(&parts).map_err(|e| {
        ConductorError::Workflow(format!(
            "template: failed to serialize splat parts for '${{*inputs.{name}}}': {e}",
        ))
    })?))
}

// ---------------------------------------------------------------------------
// Conditional evaluation
// ---------------------------------------------------------------------------

/// Returns whether `expr` is a bare reference expression that has to be wrapped
/// in `${…}` before the resolver reads it.
///
/// The conditional resolver and the invariant's scan both ask this question, and
/// they have to answer it the same way: a branch the resolver wraps is a branch
/// the scan walks, so a prefix the resolver learns to wrap is one the scan learns
/// too, without a second list to keep in step.
fn is_bare_reference_expression(expr: &str) -> bool {
    expr.starts_with("inputs.")
        || expr.starts_with("*inputs.")
        || expr.starts_with("step_output[")
        // The removed dotted form is wrapped too: the parser then rejects it
        // with a message naming the bracket form, instead of a branch
        // emitting the old text literally.
        || expr.starts_with("step_output.")
        || expr.starts_with("external_data.")
        || expr.starts_with("env.")
}

/// Normalizes exists-ternary branch literals; `''` means empty in tool templates.
fn normalize_conditional_branch_literal(branch: &str) -> Option<&str> {
    let trimmed = branch.trim();
    if trimmed.is_empty() || trimmed == "''" || trimmed == "\"\"" { None } else { Some(trimmed) }
}

/// Resolves one exists-ternary or comparison-conditional branch expression.
///
/// Flag literals (`-c`, `copy`) pass through unchanged. Bare input/step-output
/// references (including `:file(...)` selectors) are wrapped so the template
/// engine materializes sandbox paths instead of emitting selector syntax to argv.
async fn resolve_conditional_branch<C: mediapm_cas::CasApi + Send + Sync>(
    branch: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<String, ConductorError> {
    let trimmed = normalize_conditional_branch_literal(branch).unwrap_or("");

    if trimmed.is_empty() {
        return Ok(String::new());
    }

    if is_bare_reference_expression(trimmed) {
        return Box::pin(resolve_template(&format!("${{{trimmed}}}"), ctx)).await;
    }

    Box::pin(resolve_template(trimmed, ctx)).await
}
///
/// Managed-tool command templates gate optional flags with
/// `${*inputs.<name> ? <flag> | ''}` and `${*inputs.<name> == "value" ? ... | ''}`.
/// Those expressions are not full `${...}` templates, so they must be interpreted
/// against resolved step inputs rather than treated as literal text.
fn input_ref_expr_truthy(ref_expr: &str, inputs: &BTreeMap<String, String>) -> Option<bool> {
    let rest = ref_expr
        .trim()
        .strip_prefix("*inputs.")
        .or_else(|| ref_expr.trim().strip_prefix("inputs."))?
        .trim();

    if let Some((lhs, op_str, quoted_rhs)) = parse_condition_expression(rest) {
        if op_str != "==" {
            return None;
        }
        let expected = unquote_string(quoted_rhs)?;
        let actual = inputs.get(lhs).map_or("", |value| value.as_str());
        return Some(actual == expected);
    }

    let actual = inputs.get(rest).map_or("", |value| value.as_str());
    Some(!actual.is_empty())
}

/// Evaluates an exists ternary and returns the resolved branch value.
///
/// Format: `ref_expr ? true_branch | false_branch`.
/// When `ref_expr` is an `inputs.<name>` or `*inputs.<name>` reference (optionally
/// compared to a quoted literal), the corresponding step input value decides the
/// branch. Otherwise `ref_expr` is resolved as a template and non-empty results
/// select `true_branch`.
async fn evaluate_exists_ternary<C: mediapm_cas::CasApi + Send + Sync>(
    cond: &ParsedExistsTernary,
    ctx: &TemplateContext<'_, C>,
) -> Result<String, ConductorError> {
    let branch = if let Some(is_truthy) = input_ref_expr_truthy(&cond.ref_expr, ctx.inputs) {
        if is_truthy { &cond.true_expr } else { &cond.false_expr }
    } else {
        // Box::pin breaks the async recursion cycle.
        let resolved_ref = Box::pin(resolve_template(&cond.ref_expr, ctx)).await?;
        if resolved_ref.is_empty() { &cond.false_expr } else { &cond.true_expr }
    };

    // The branch may itself contain `${...}` references — resolve recursively.
    resolve_conditional_branch(branch, ctx).await
}

/// Evaluates a parsed comparison conditional and returns the resolved branch value.
async fn evaluate_comparison_conditional<C: mediapm_cas::CasApi + Send + Sync>(
    cond: &ParsedConditional,
    ctx: &TemplateContext<'_, C>,
) -> Result<String, ConductorError> {
    // Determine the left-hand side value.
    let lhs_value = resolve_conditional_operand(&cond.lhs, ctx).await?;

    // The right-hand side is always a quoted string literal.
    let rhs_value = &cond.rhs;

    let branch =
        if cond.op.evaluate(&lhs_value, rhs_value) { &cond.true_expr } else { &cond.false_expr };

    // The branch may itself contain `${...}` references — resolve recursively.
    // Box::pin breaks the async recursion cycle:
    // evaluate_comparison_conditional -> resolve_template -> resolve_parsed_reference
    // -> evaluate_comparison_conditional -> ...
    resolve_conditional_branch(branch, ctx).await
}

/// Resolves a conditional operand to a string for comparison.
///
/// Supports `context.os` (maps to `ctx.host_os`) and literal strings.
async fn resolve_conditional_operand<C: mediapm_cas::CasApi + Send + Sync>(
    operand: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<String, ConductorError> {
    let operand = operand.trim();

    // Check for context properties.
    if operand == "context.os" {
        return Ok(ctx.host_os.to_string());
    }

    // Check for quoted string literal.
    if (operand.starts_with('"') && operand.ends_with('"'))
        || (operand.starts_with('\'') && operand.ends_with('\''))
    {
        return Ok(operand[1..operand.len() - 1].to_string());
    }

    // Check for nested template reference.
    if operand.starts_with("${") && operand.ends_with('}') {
        // Use Box::pin to break the async recursion cycle:
        // resolve_template -> resolve_parsed_reference -> evaluate_conditional
        // -> resolve_conditional_operand -> resolve_template.
        return Box::pin(resolve_template(operand, ctx)).await;
    }

    // Fallback: treat as literal string.
    Ok(operand.to_string())
}

// ---------------------------------------------------------------------------
// Post-processing selectors
// ---------------------------------------------------------------------------

/// Applies a single post-processing selector to a resolved value.
async fn apply_selector<C: mediapm_cas::CasApi + Send + Sync>(
    value: ResolvedValue,
    selector: &PostSelector,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    match selector {
        PostSelector::Zip(member) => apply_zip_selector(value, member),
        PostSelector::File(path) => apply_file_selector(value, path, ctx).await,
        PostSelector::Folder(path) => apply_folder_selector(value, path, ctx).await,
    }
}

/// `:zip(member)` — extracts a member from ZIP binary content.
fn apply_zip_selector(value: ResolvedValue, member: &str) -> Result<ResolvedValue, ConductorError> {
    let data = value.into_bytes()?;
    let extracted = extract_zip_member(&data, member)?;
    Ok(ResolvedValue::Bytes(extracted))
}

/// Creates `path` under the runtime gate, or without one when the context
/// carries no gate.
///
/// The four template creation sites are the parent of a refused
/// sandbox-relative path, so each of them can resurrect the runtime tmp tree
/// after its owner removed it. Running them inside the gate keeps that inside
/// the same lease the sandbox itself was created under.
async fn create_dir_all_gated(
    path: &Path,
    operation: &'static str,
    gate: Option<&Arc<DirGate>>,
) -> Result<(), ConductorError> {
    let Some(gate) = gate else {
        return tokio::fs::create_dir_all(path)
            .await
            .map_err(|source| ConductorError::io(operation, path, source));
    };
    let target = path.to_path_buf();
    gate.run(move || std::fs::create_dir_all(&target))
        .await
        .map_err(|source| ConductorError::io(operation, path, source))
}

/// `:file(path)` — writes resolved content to sandbox and returns the path.
async fn apply_file_selector<C: mediapm_cas::CasApi + Send + Sync>(
    value: ResolvedValue,
    path: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    crate::config::validate_sandbox_relative_path(path, &format!("':file' selector path '{path}'"))
        .map_err(|msg| ConductorError::Workflow(format!("template: {msg}")))?;

    let sandbox = ctx.sandbox_dir.ok_or_else(|| {
        ConductorError::Workflow(
            "template: ':file' selector requires a sandbox directory".to_string(),
        )
    })?;

    let data = value.into_bytes()?;
    let target_path = sandbox.join(path);

    // Create parent directories if needed.
    if let Some(parent) = target_path.parent() {
        create_dir_all_gated(
            parent,
            "template: create parent directory for :file",
            ctx.runtime_gate,
        )
        .await?;
    }

    tokio::fs::write(&target_path, &data).await.map_err(|source| {
        ConductorError::io("template: write :file content", &target_path, source)
    })?;
    record_staged_input(ctx, path, Hash::from_content(&data))?;

    Ok(ResolvedValue::MaterializedFile(target_path))
}

/// `:folder(path)` — extracts archive content to sandbox folder and returns path.
async fn apply_folder_selector<C: mediapm_cas::CasApi + Send + Sync>(
    value: ResolvedValue,
    path: &str,
    ctx: &TemplateContext<'_, C>,
) -> Result<ResolvedValue, ConductorError> {
    crate::config::validate_sandbox_relative_path(
        path,
        &format!("':folder' selector path '{path}'"),
    )
    .map_err(|msg| ConductorError::Workflow(format!("template: {msg}")))?;

    let sandbox = ctx.sandbox_dir.ok_or_else(|| {
        ConductorError::Workflow(
            "template: ':folder' selector requires a sandbox directory".to_string(),
        )
    })?;

    let data = value.into_bytes()?;
    let target_dir = sandbox.join(path);

    create_dir_all_gated(
        &target_dir,
        "template: create target directory for :folder",
        ctx.runtime_gate,
    )
    .await?;

    extract_archive_to_folder(&data, &target_dir, ctx.runtime_gate).await?;
    record_staged_input(ctx, path, Hash::from_content(&data))?;

    Ok(ResolvedValue::MaterializedFolder(target_dir))
}

/// Records one staged input against the destination it was staged at.
///
/// A no-op when the context collects nothing, which is the case for every
/// resolution whose answer is a string: the bytes still land in the sandbox,
/// and there is no instance record to hold them.
fn record_staged_input<C>(
    ctx: &TemplateContext<'_, C>,
    destination: &str,
    source: Hash,
) -> Result<(), ConductorError> {
    let Some(staged_inputs) = ctx.staged_inputs else {
        return Ok(());
    };
    let mut staged = staged_inputs.lock().map_err(|_| {
        ConductorError::Internal("template: the staged-input collector is poisoned".to_string())
    })?;
    staged.insert(destination.to_string(), source);
    Ok(())
}

// ---------------------------------------------------------------------------
// ZIP extraction
// ---------------------------------------------------------------------------

/// Extracts a single member from ZIP archive data.
fn extract_zip_member(data: &[u8], member: &str) -> Result<Vec<u8>, ConductorError> {
    #[cfg(feature = "tool-presets")]
    {
        use std::io::Read;
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(data)).map_err(|e| {
            ConductorError::Workflow(format!(
                "template: failed to open ZIP archive for ':zip({member})': {e}"
            ))
        })?;

        let mut file = match archive.by_name(member) {
            Ok(file) => file,
            Err(zip::result::ZipError::FileNotFound) => return Ok(Vec::new()),
            Err(e) => {
                return Err(ConductorError::Workflow(format!(
                    "template: ZIP member '{member}' not found: {e}"
                )));
            }
        };

        let mut buf = Vec::new();
        file.read_to_end(&mut buf).map_err(|e| {
            ConductorError::Workflow(format!("template: failed to read ZIP member '{member}': {e}"))
        })?;
        Ok(buf)
    }

    #[cfg(not(feature = "tool-presets"))]
    {
        let _ = (data, member);
        Err(ConductorError::Workflow(
            "template: ZIP extraction requires the 'tool-presets' feature".to_string(),
        ))
    }
}

/// Extracts an entire archive (ZIP) into a target directory.
async fn extract_archive_to_folder(
    data: &[u8],
    target_dir: &Path,
    gate: Option<&Arc<DirGate>>,
) -> Result<(), ConductorError> {
    #[cfg(feature = "tool-presets")]
    {
        use std::io::Read;
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(data)).map_err(|e| {
            ConductorError::Workflow(format!(
                "template: failed to open ZIP archive for folder extraction: {e}"
            ))
        })?;

        for i in 0..archive.len() {
            let mut file = archive.by_index(i).map_err(|e| {
                ConductorError::Workflow(format!("template: failed to access ZIP entry #{i}: {e}"))
            })?;

            let raw_name = file
                .name()
                .map_or_else(|_| "<invalid name>".to_owned(), std::borrow::Cow::into_owned);
            let enclosed = file.enclosed_name().ok_or_else(|| {
                ConductorError::Workflow(format!(
                    "template: ZIP entry name error: unsafe entry name '{raw_name}'"
                ))
            })?;
            let name = enclosed.to_string_lossy().to_string();

            // Skip directory entries.
            if file.is_dir() || name.ends_with('/') {
                let dir_path = target_dir.join(&name);
                create_dir_all_gated(&dir_path, "template: create directory for ZIP entry", gate)
                    .await?;
                continue;
            }

            let entry_path = target_dir.join(&name);
            if let Some(parent) = entry_path.parent() {
                create_dir_all_gated(parent, "template: create parent for ZIP entry", gate).await?;
            }

            let mut buf = Vec::new();
            file.read_to_end(&mut buf).map_err(|e| {
                ConductorError::Workflow(format!(
                    "template: failed to read ZIP entry '{name}': {e}",
                ))
            })?;

            tokio::fs::write(&entry_path, &buf).await.map_err(|source| {
                ConductorError::io("template: write ZIP entry", &entry_path, source)
            })?;
        }

        Ok(())
    }

    #[cfg(not(feature = "tool-presets"))]
    {
        let _ = (data, target_dir, gate);
        Err(ConductorError::Workflow(
            "template: archive extraction requires the 'tool-presets' feature".to_string(),
        ))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use mediapm_cas::CasApi;
    use mediapm_cas::storage::in_memory::InMemoryCas;
    use std::sync::LazyLock;

    /// Helper to build a context with CAS + env + tokens + inputs.
    fn full_ctx<'a>(
        cas: Option<&'a InMemoryCas>,
        step_outputs: &'a BTreeMap<String, BTreeMap<String, Hash>>,
        env_vars: &'a BTreeMap<String, String>,
        tokens: &'a BTreeMap<String, Vec<u8>>,
        sandbox_dir: Option<&'a Path>,
        host_os: &'a str,
    ) -> TemplateContext<'a, InMemoryCas> {
        static EMPTY_INPUTS: LazyLock<BTreeMap<String, String>> = LazyLock::new(BTreeMap::new);
        full_ctx_with_inputs(
            cas,
            step_outputs,
            env_vars,
            tokens,
            sandbox_dir,
            &EMPTY_INPUTS,
            host_os,
        )
    }

    fn full_ctx_with_inputs<'a>(
        cas: Option<&'a InMemoryCas>,
        step_outputs: &'a BTreeMap<String, BTreeMap<String, Hash>>,
        env_vars: &'a BTreeMap<String, String>,
        tokens: &'a BTreeMap<String, Vec<u8>>,
        sandbox_dir: Option<&'a Path>,
        inputs: &'a BTreeMap<String, String>,
        host_os: &'a str,
    ) -> TemplateContext<'a, InMemoryCas> {
        TemplateContext {
            cas,
            step_outputs,
            env_vars,
            tokens,
            sandbox_dir,
            host_os,
            inputs,
            staged_inputs: None,
            runtime_gate: None,
        }
    }

    /// A closed gate must refuse `:file` instead of re-creating the sandbox.
    ///
    /// `apply_file_selector` runs `create_dir_all(sandbox/parent)`, so outside the
    /// gate it resurrects the runtime tmp tree after teardown, the same way the
    /// hard-link staging did.
    #[tokio::test]
    async fn a_closed_gate_refuses_the_file_selector_instead_of_recreating_the_sandbox() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let sandbox = dir.path().join("sandbox").join("instance");
        let gate = Arc::new(DirGate::new());
        gate.close();

        let env_vars = BTreeMap::from([("X".to_string(), "value".to_string())]);
        let step_outputs = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: Some(&sandbox),
            host_os: "linux",
            inputs: &inputs,
            staged_inputs: None,
            runtime_gate: Some(&gate),
        };
        let error = resolve_template("${env.X:file(out/result.txt)}", &ctx)
            .await
            .expect_err("a closed gate must refuse the selector");

        assert!(
            error.to_string().contains("create parent directory for :file"),
            "the refusal must name the creation it refused: {error}"
        );
        assert!(!sandbox.exists(), "a refused selector must create nothing: {}", sandbox.display());
    }

    // -----------------------------------------------------------------------
    // Bracket syntax scanning and early validation
    // -----------------------------------------------------------------------

    /// A brace inside a quoted bracket name is part of the name, not nesting.
    #[test]
    fn parse_into_segments_skips_braces_inside_quotes() {
        let segments =
            parse_into_segments("${step_output[\"a}b\"][\"c{d\"]}").expect("quoted braces");
        let [Segment::Reference(parsed)] = &segments[..] else {
            panic!("one reference segment");
        };
        assert_eq!(
            parsed.base,
            Some(BaseRef::StepOutput { step_id: "a}b".to_string(), output: "c{d".to_string() })
        );
    }

    /// A backslash escapes a quote inside a bracket name.
    #[test]
    fn parse_into_segments_unescapes_a_quoted_name() {
        let segments =
            parse_into_segments("${step_output[\"a\\\"b\"][\"out\"]}").expect("escaped quote");
        let [Segment::Reference(parsed)] = &segments[..] else {
            panic!("one reference segment");
        };
        assert_eq!(
            parsed.base,
            Some(BaseRef::StepOutput { step_id: "a\"b".to_string(), output: "out".to_string() })
        );
    }

    /// The removed dotted form is rejected with a message naming the new form.
    #[test]
    fn validate_template_rejects_the_dotted_step_output_syntax() {
        let error = validate_template("${step_output.a.b}").expect_err("old syntax is invalid");
        assert!(error.to_string().contains("removed dotted syntax"), "{error}");
    }

    /// A branch is validated with the resolver's own wrapping rule.
    #[test]
    fn validate_template_checks_conditional_branches() {
        assert!(validate_template("${*inputs.x ? step_output.a.b | ''}").is_err());
        validate_template("${*inputs.x ? step_output[\"a\"][\"b\"] | ''}")
            .expect("bracket branch is valid");
    }

    /// Validation is grammar only: it never looks a reference up.
    #[test]
    fn validate_template_does_not_resolve_references() {
        validate_template("${step_output[\"no-such-step\"][\"no-such-output\"]}")
            .expect("an unknown step id is not a syntax error");
        validate_template(&format!("${{external_data.{}}}", Hash::from([31u8; 32])))
            .expect("a hash that names no object is not a syntax error");
    }

    // -----------------------------------------------------------------------
    // Basic resolution: step_output
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_step_output_simple() {
        let mut step_outputs = BTreeMap::new();
        let mut outputs = BTreeMap::new();
        outputs.insert("result".to_string(), Hash::from_content(b"hello"));
        step_outputs.insert("step-1".to_string(), outputs);
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result =
            resolve_template("${step_output[\"step-1\"][\"result\"]}", &ctx).await.unwrap();
        assert_eq!(result, Hash::from_content(b"hello").to_string());
    }

    /// Bracket keys keep a dotted, slashed step id and a compound output whole.
    #[test]
    fn parse_base_ref_keeps_dotted_step_ids_whole() {
        assert_eq!(
            parse_base_ref("step_output[\"1.1/yt-dlp/video\"][\"primary\"]")
                .expect("dotted step id"),
            BaseRef::StepOutput {
                step_id: "1.1/yt-dlp/video".to_string(),
                output: "primary".to_string(),
            }
        );
        assert_eq!(
            parse_base_ref(
                "step_output[\"1.2/yt-dlp/sidecars\"][\"yt_dlp_subtitle_artifacts-subtitles-en\"]"
            )
            .expect("dotted step id and compound output name"),
            BaseRef::StepOutput {
                step_id: "1.2/yt-dlp/sidecars".to_string(),
                output: "yt_dlp_subtitle_artifacts-subtitles-en".to_string(),
            }
        );
    }

    /// An empty level, a missing level, or the removed dotted form is
    /// malformed rather than silently resolved to a prefix.
    #[test]
    fn parse_base_ref_rejects_malformed_step_output_references() {
        for malformed in [
            "step_output[\"\"][\"primary\"]",
            "step_output[\"1.1/yt-dlp/video\"][\"\"]",
            "step_output.1.1/yt-dlp/video.primary",
        ] {
            assert!(parse_base_ref(malformed).is_err(), "'{malformed}' must be rejected");
        }
    }

    #[tokio::test]
    async fn resolve_step_output_missing_step_id() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${step_output[\"missing\"][\"output\"]}", &ctx).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[tokio::test]
    async fn resolve_step_output_missing_output() {
        let mut step_outputs = BTreeMap::new();
        step_outputs.insert("step-1".to_string(), BTreeMap::new());
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${step_output[\"step-1\"][\"output\"]}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Basic resolution: env
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_env_var() {
        let env_vars = BTreeMap::from([("HOME".to_string(), "/home/user".to_string())]);
        let step_outputs = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${env.HOME}", &ctx).await.unwrap();
        assert_eq!(result, "/home/user");
    }

    #[tokio::test]
    async fn resolve_env_missing() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${env.MISSING_VAR}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Basic resolution: external_data
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_external_data_with_cas() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let data = b"hello from CAS";
        let hash = cas.put(bytes::Bytes::from_static(data)).await.unwrap();

        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(Some(&cas), &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template(&format!("${{external_data.{hash}}}"), &ctx).await.unwrap();
        assert_eq!(result, "hello from CAS");
    }

    /// A step input holding an external-data reference resolves to its hash.
    ///
    /// Step inputs resolve without a store handle, so the reference cannot be
    /// read there. Returning the hash is what the sibling step-output resolver
    /// already does, and the command surface — the one with a handle — turns it
    /// into bytes.
    #[tokio::test]
    async fn an_external_data_input_resolves_to_its_hash() {
        let hash = Hash::from_content(b"declared payload");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::new();
        let ctx =
            full_ctx_with_inputs(None, &step_outputs, &env_vars, &tokens, None, &inputs, "linux");

        let resolved = resolve_template(&format!("${{external_data.{hash}}}"), &ctx)
            .await
            .expect("a declared hash must resolve without a store handle");

        assert_eq!(resolved, hash.to_string());
    }

    /// An existence test on an external-data input sees the hash.
    ///
    /// With no store handle the reference is present, so `exists` is true. This
    /// is a deliberate consequence of resolving to the hash, not an accident:
    /// a conditional that gates a step on a declared payload is asking whether
    /// the document names it.
    #[tokio::test]
    async fn an_external_data_exists_test_is_true_without_a_store_handle() {
        let hash = Hash::from_content(b"declared payload");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::new();
        let ctx =
            full_ctx_with_inputs(None, &step_outputs, &env_vars, &tokens, None, &inputs, "linux");

        let resolved =
            resolve_template(&format!("${{${{external_data.{hash}}} ? yes | no}}"), &ctx)
                .await
                .expect("the existence test must resolve");

        assert_eq!(resolved, "yes");
    }

    // -----------------------------------------------------------------------
    // Basic resolution: unpack token
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_unpack_token() {
        let tokens = BTreeMap::from([("my-token".to_string(), b"token-data".to_vec())]);
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${*my-token}", &ctx).await.unwrap();
        assert_eq!(result, "token-data");
    }

    #[tokio::test]
    async fn resolve_unpack_token_missing() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${*missing}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Escape sequences
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn escape_literal_dollar_brace() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("\\${not_a_reference}", &ctx).await.unwrap();
        assert_eq!(result, "${not_a_reference}");
    }

    #[tokio::test]
    async fn mixed_escaped_and_real() {
        let mut step_outputs = BTreeMap::new();
        let mut outputs = BTreeMap::new();
        outputs.insert("val".to_string(), Hash::from_content(b"42"));
        step_outputs.insert("s1".to_string(), outputs);
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("\\${escaped} and ${step_output[\"s1\"][\"val\"]}", &ctx)
            .await
            .unwrap();
        assert_eq!(result, format!("${{escaped}} and {}", Hash::from_content(b"42")));
    }

    // -----------------------------------------------------------------------
    // Platform conditionals
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn conditional_macos_true() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result =
            resolve_template("${context.os == \"macos\" ? hello : world}", &ctx).await.unwrap();
        assert_eq!(result, "hello");
    }

    #[tokio::test]
    async fn conditional_macos_false() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "linux",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result =
            resolve_template("${context.os == \"macos\" ? hello : world}", &ctx).await.unwrap();
        assert_eq!(result, "world");
    }

    #[tokio::test]
    async fn conditional_not_equal() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "linux",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result =
            resolve_template("${context.os != \"macos\" ? hello : world}", &ctx).await.unwrap();
        assert_eq!(result, "hello");
    }

    #[tokio::test]
    async fn conditional_with_step_output_branches() {
        let mut step_outputs = BTreeMap::new();
        let mut outs = BTreeMap::new();
        outs.insert("a".to_string(), Hash::from_content(b"apple"));
        outs.insert("b".to_string(), Hash::from_content(b"banana"));
        step_outputs.insert("s1".to_string(), outs);
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template(
            "${context.os == \"macos\" ? ${step_output[\"s1\"][\"a\"]} : ${step_output[\"s1\"][\"b\"]}}",
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(result, Hash::from_content(b"apple").to_string());
    }

    #[tokio::test]
    async fn conditional_nested_braces() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "windows",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result =
            resolve_template("${context.os == \"windows\" ? win : other}", &ctx).await.unwrap();
        assert_eq!(result, "win");
    }

    // -----------------------------------------------------------------------
    // Comparison operators
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn comparison_less_than() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${context.os <= \"macos\" ? yes : no}", &ctx).await.unwrap();
        // "macos" <= "macos" → true
        assert_eq!(result, "yes");
    }

    #[tokio::test]
    async fn comparison_greater_than() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${context.os > \"linux\" ? yes : no}", &ctx).await.unwrap();
        assert_eq!(result, "yes");
    }

    // -----------------------------------------------------------------------
    // Template with mixed content
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn mixed_text_and_references() {
        let mut step_outputs = BTreeMap::new();
        let mut outs = BTreeMap::new();
        outs.insert("val".to_string(), Hash::from_content(b"42"));
        step_outputs.insert("step-1".to_string(), outs);

        let env_vars = BTreeMap::from([("USER".to_string(), "alice".to_string())]);
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result =
            resolve_template("user=${env.USER}, result=${step_output[\"step-1\"][\"val\"]}", &ctx)
                .await
                .unwrap();
        assert_eq!(result, format!("user=alice, result={}", Hash::from_content(b"42")));
    }

    #[tokio::test]
    async fn no_references_passthrough() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("hello world", &ctx).await.unwrap();
        assert_eq!(result, "hello world");
    }

    // -----------------------------------------------------------------------
    // Error cases
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn unclosed_brace_error() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${unclosed", &ctx).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn unrecognized_reference_error() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${foo.bar}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Content resolution (resolve_content)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_content_from_cas() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let data = b"binary data";
        let hash = cas.put(bytes::Bytes::from_static(data)).await.unwrap();

        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(Some(&cas), &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_content(&format!("${{external_data.{hash}}}"), &ctx).await.unwrap();
        assert_eq!(result, b"binary data");
    }

    #[tokio::test]
    async fn resolve_content_string_is_utf8() {
        let env_vars = BTreeMap::from([("MSG".to_string(), "hello".to_string())]);
        let step_outputs = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_content("${env.MSG}", &ctx).await.unwrap();
        assert_eq!(result, b"hello");
    }

    // -----------------------------------------------------------------------
    // :file materialization selector
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn file_selector_materializes_content() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let data = b"hello file content";
        let hash = cas.put(bytes::Bytes::from_static(data)).await.unwrap();

        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx =
            full_ctx(Some(&cas), &step_outputs, &env_vars, &tokens, Some(tmp.path()), "macos");
        let result = resolve_template(&format!("${{external_data.{hash}:file(output.txt)}}"), &ctx)
            .await
            .unwrap();

        // Result should be the materialized file path as string.
        let expected_path = tmp.path().join("output.txt").to_string_lossy().to_string();
        assert_eq!(result, expected_path);

        // File content should be on disk.
        let on_disk = tokio::fs::read(tmp.path().join("output.txt")).await.unwrap();
        assert_eq!(on_disk, b"hello file content");
    }

    #[tokio::test]
    async fn file_selector_materializes_hash_valued_input() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let data = b"cross-step payload bytes";
        let hash = cas.put(bytes::Bytes::from_static(data)).await.unwrap();

        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("input_content_0".to_string(), hash.to_string())]);
        let ctx = TemplateContext {
            cas: Some(&cas),
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: Some(tmp.path()),
            host_os: "macos",
            inputs: &inputs,
            staged_inputs: None,
            runtime_gate: None,
        };

        let result = resolve_template("${inputs.input_content_0:file(inputs/input-0.bin)}", &ctx)
            .await
            .unwrap();
        let expected_path = tmp.path().join("inputs/input-0.bin").to_string_lossy().to_string();
        assert_eq!(result, expected_path);

        let on_disk = tokio::fs::read(tmp.path().join("inputs/input-0.bin")).await.unwrap();
        assert_eq!(on_disk, data);
    }

    #[tokio::test]
    async fn file_selector_no_sandbox_error() {
        let env_vars = BTreeMap::from([("X".to_string(), "val".to_string())]);
        let step_outputs = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${env.X:file(test.txt)}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Edge cases
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn empty_template() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &BTreeMap::new(),
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("", &ctx).await.unwrap();
        assert_eq!(result, "");
    }

    #[tokio::test]
    async fn empty_env_var_name_error() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${env.}", &ctx).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn empty_unpack_token_name_error() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result = resolve_template("${*}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Input references
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_inputs() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let mut inputs = BTreeMap::new();
        inputs.insert("url".to_string(), "https://example.com".to_string());
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &inputs,
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${inputs.url}", &ctx).await.unwrap();
        assert_eq!(result, "https://example.com");
    }

    #[tokio::test]
    async fn resolve_inputs_missing() {
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::new();
        let ctx = TemplateContext::<InMemoryCas> {
            cas: None,
            step_outputs: &step_outputs,
            env_vars: &env_vars,
            tokens: &tokens,
            sandbox_dir: None,
            host_os: "macos",
            inputs: &inputs,
            staged_inputs: None,
            runtime_gate: None,
        };
        let result = resolve_template("${inputs.url}", &ctx).await;
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Step output via helper
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_step_output_via_helper() {
        let mut step_outputs = BTreeMap::new();
        let mut outputs = BTreeMap::new();
        outputs.insert("result".to_string(), Hash::from_content(b"hello"));
        step_outputs.insert("step-1".to_string(), outputs);
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx = full_ctx(None, &step_outputs, &env_vars, &tokens, None, "macos");
        let result =
            resolve_template("${step_output[\"step-1\"][\"result\"]}", &ctx).await.unwrap();
        assert_eq!(result, Hash::from_content(b"hello").to_string());
    }

    // -----------------------------------------------------------------------
    // Exists ternary input references
    // -----------------------------------------------------------------------

    #[test]
    fn input_ref_expr_truthy_empty_input_is_false() {
        let inputs = BTreeMap::from([("codec_audio".to_string(), String::new())]);
        assert_eq!(input_ref_expr_truthy("*inputs.codec_audio", &inputs), Some(false));
        assert_eq!(input_ref_expr_truthy("inputs.codec_audio", &inputs), Some(false));
    }

    #[test]
    fn input_ref_expr_truthy_missing_input_is_false() {
        let inputs = BTreeMap::new();
        assert_eq!(input_ref_expr_truthy("*inputs.codec_audio", &inputs), Some(false));
    }

    #[test]
    fn input_ref_expr_truthy_non_empty_input_is_true() {
        let inputs = BTreeMap::from([("codec_audio".to_string(), "aac".to_string())]);
        assert_eq!(input_ref_expr_truthy("*inputs.codec_audio", &inputs), Some(true));
    }

    #[test]
    fn input_ref_expr_truthy_string_equality() {
        let inputs = BTreeMap::from([("codec_copy".to_string(), "true".to_string())]);
        assert_eq!(input_ref_expr_truthy("*inputs.codec_copy == \"true\"", &inputs), Some(true));
        assert_eq!(input_ref_expr_truthy("inputs.codec_copy == \"false\"", &inputs), Some(false));
    }

    #[test]
    fn normalize_conditional_branch_literal_treats_quote_pair_as_empty() {
        assert_eq!(normalize_conditional_branch_literal("''"), None);
        assert_eq!(normalize_conditional_branch_literal("\"\""), None);
        assert_eq!(normalize_conditional_branch_literal("-vn"), Some("-vn"));
    }

    #[tokio::test]
    async fn resolve_command_parts_skips_quote_pair_false_branch() {
        let inputs = BTreeMap::from([("codec_audio".to_string(), String::new())]);
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx =
            full_ctx_with_inputs(None, &step_outputs, &env_vars, &tokens, None, &inputs, "macos");
        let parts = vec!["${*inputs.codec_audio ? --codec-audio | ''}".to_string()];
        let resolved = resolve_command_parts(&parts, &ctx).await.unwrap().parts;
        assert!(
            !resolved.iter().any(|part| part.contains("codec-audio")),
            "unexpected argv parts: {resolved:?}"
        );
        assert!(
            resolved.iter().all(|part| !part.is_empty()),
            "false exists-ternary branches must not emit empty argv: {resolved:?}"
        );
    }

    #[tokio::test]
    async fn resolve_command_parts_emits_bool_pair_when_input_matches() {
        let inputs = BTreeMap::from([("codec_copy".to_string(), "true".to_string())]);
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let ctx =
            full_ctx_with_inputs(None, &step_outputs, &env_vars, &tokens, None, &inputs, "macos");
        let parts = vec![
            "${*inputs.codec_copy == \"true\" ? -c | ''}".to_string(),
            "${*inputs.codec_copy == \"true\" ? copy | ''}".to_string(),
        ];
        let resolved = resolve_command_parts(&parts, &ctx).await.unwrap().parts;
        assert_eq!(resolved, vec!["-c".to_string(), "copy".to_string()]);
    }

    #[tokio::test]
    async fn resolve_command_parts_materializes_exists_branch_file_selector() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let data = b"video-bytes";
        let hash = cas.put(bytes::Bytes::from_static(data)).await.unwrap();

        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("input_content_0".to_string(), hash.to_string())]);
        let ctx = full_ctx_with_inputs(
            Some(&cas),
            &step_outputs,
            &env_vars,
            &tokens,
            Some(tmp.path()),
            &inputs,
            "macos",
        );
        let parts = vec![
            "${*inputs.input_content_0 ? inputs.input_content_0:file(inputs/input-0.bin) | ''}"
                .to_string(),
        ];
        let resolved = resolve_command_parts(&parts, &ctx).await.unwrap().parts;
        let expected_path = tmp.path().join("inputs/input-0.bin");
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0], expected_path.to_string_lossy().to_string());
    }

    // -----------------------------------------------------------------------
    // Staged inputs
    // -----------------------------------------------------------------------

    /// Creates a small uncompressed ZIP, which is the archive a `:folder`
    /// selector unpacks.
    fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use std::io::Write;
        let cursor = std::io::Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(cursor);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for (name, content) in entries {
            writer.start_file(*name, options).expect("the ZIP entry starts");
            writer.write_all(content).expect("the ZIP entry is written");
        }
        writer.finish().expect("the ZIP is finished").into_inner()
    }

    /// A `:file` selector records the bytes it staged under the destination it
    /// staged them at.
    ///
    /// The record is what the step instance carries, so its key is the
    /// sandbox-relative path the selector names rather than the absolute path
    /// the command receives: the sandbox is named for the instance key and moves
    /// with it, and a record of that path could never be compared across runs.
    #[tokio::test]
    async fn a_staged_input_is_recorded_under_its_destination_path() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let data = b"source-bytes";
        let hash = cas.put(bytes::Bytes::from_static(data)).await.unwrap();

        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("input_content_0".to_string(), hash.to_string())]);
        let ctx = full_ctx_with_inputs(
            Some(&cas),
            &step_outputs,
            &env_vars,
            &tokens,
            Some(tmp.path()),
            &inputs,
            "macos",
        );
        let parts = vec!["${inputs.input_content_0:file(inputs/input-0.bin)}".to_string()];

        let resolved = resolve_command_parts(&parts, &ctx).await.unwrap();

        assert_eq!(
            resolved.staged_inputs,
            BTreeMap::from([("inputs/input-0.bin".to_string(), hash)]),
            "the staged bytes must be recorded under the destination they were staged at",
        );
        assert_eq!(
            resolved.parts,
            vec![tmp.path().join("inputs/input-0.bin").to_string_lossy().to_string()],
            "the argv still receives the path it runs with",
        );
    }

    /// A `:folder` selector records the archive it unpacked, not its members.
    ///
    /// The command was handed one object and one destination, so that is the
    /// pair the record names. Recording a member instead would claim a staged
    /// object nothing staged, and there is no member object to name: the bytes
    /// came out of the archive.
    #[tokio::test]
    async fn a_folder_selector_records_the_archive_hash_under_its_destination() {
        let cas = mediapm_cas::storage::in_memory::new_in_memory_cas();
        let archive = make_zip(&[("pack/a.txt", b"a"), ("pack/b.txt", b"b")]);
        let hash = cas.put(bytes::Bytes::from(archive)).await.unwrap();

        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("pack".to_string(), hash.to_string())]);
        let ctx = full_ctx_with_inputs(
            Some(&cas),
            &step_outputs,
            &env_vars,
            &tokens,
            Some(tmp.path()),
            &inputs,
            "macos",
        );
        let parts = vec!["${inputs.pack:folder(deps/pack)}".to_string()];

        let resolved = resolve_command_parts(&parts, &ctx).await.unwrap();

        assert_eq!(
            resolved.staged_inputs,
            BTreeMap::from([("deps/pack".to_string(), hash)]),
            "a folder selector stages one archive, so the archive's hash is what it records",
        );
        assert!(
            tmp.path().join("deps/pack/pack/a.txt").is_file(),
            "the members must still be unpacked into the destination folder",
        );
    }

    // -----------------------------------------------------------------------
    // Determinism classification
    // -----------------------------------------------------------------------

    #[test]
    fn is_deterministic_command_part_os_conditional_nondeterministic() {
        assert!(!is_deterministic_command_part(r#"${context.os == "macos" ? "a" : "b"}"#));
    }

    #[test]
    fn is_deterministic_command_part_env_reference_nondeterministic() {
        assert!(!is_deterministic_command_part("${env.MY_VAR}"));
        assert!(!is_deterministic_command_part("--flag ${env.MY_VAR} --other"));
    }

    #[test]
    fn is_deterministic_command_part_file_selector_nondeterministic() {
        assert!(!is_deterministic_command_part("${inputs.payload:file(payload.txt)}"));
    }

    #[test]
    fn is_deterministic_command_part_folder_selector_nondeterministic() {
        assert!(!is_deterministic_command_part("${inputs.folder:folder(dir)}"));
    }

    #[test]
    fn is_deterministic_command_part_default_deterministic() {
        assert!(is_deterministic_command_part("--plain"));
        assert!(is_deterministic_command_part("${inputs.url}"));
        assert!(is_deterministic_command_part(""));
    }

    // -----------------------------------------------------------------------
    // external_data_hashes: the scanner the document invariant shares
    // -----------------------------------------------------------------------

    /// A plain reference names the hash it reads, wherever it sits in the string.
    #[test]
    fn external_data_hashes_finds_a_plain_reference() {
        let hash = Hash::from([21u8; 32]);

        assert_eq!(external_data_hashes(&format!("${{external_data.{hash}}}")), vec![hash]);
        assert_eq!(external_data_hashes(&format!("-i ${{external_data.{hash}}} -y")), vec![hash]);
    }

    /// A reference that carries a selector names the hash the selector applies
    /// to, not the selector text.
    #[test]
    fn external_data_hashes_strips_a_selector() {
        let hash = Hash::from([22u8; 32]);

        assert_eq!(
            external_data_hashes(&format!("${{external_data.{hash}:file(payload.bin)}}")),
            vec![hash]
        );
        assert_eq!(
            external_data_hashes(&format!("${{external_data.{hash}:zip(member):file(out)}}")),
            vec![hash]
        );
    }

    /// A reference inside a conditional branch is read when that branch is
    /// taken, so both branches are scanned.
    #[test]
    fn external_data_hashes_walks_conditional_branches() {
        let true_hash = Hash::from([23u8; 32]);
        let false_hash = Hash::from([24u8; 32]);

        let exists = format!(
            "${{*inputs.probe ? external_data.{true_hash}:file(a.bin) | external_data.{false_hash}:file(b.bin)}}"
        );
        assert_eq!(external_data_hashes(&exists), vec![true_hash, false_hash]);

        // The comparison form splits its branches on the first `:` at depth
        // zero, so a branch can only carry the bare hex form of a hash.
        let comparison = format!(
            "${{context.os == \"macos\" ? external_data.{} : external_data.{}}}",
            true_hash.to_hex(),
            false_hash.to_hex(),
        );
        assert_eq!(external_data_hashes(&comparison), vec![true_hash, false_hash]);
    }

    /// An escaped reference is literal text the resolver never reads.
    #[test]
    fn external_data_hashes_ignores_an_escaped_reference() {
        let hash = Hash::from([25u8; 32]);

        assert_eq!(
            external_data_hashes(&format!("\\${{external_data.{hash}}}")).len(),
            0,
            "an escaped reference names no external data"
        );
    }

    /// A hash named twice is reported once, in the order it appears.
    #[test]
    fn external_data_hashes_reports_each_hash_once() {
        let first = Hash::from([27u8; 32]);
        let second = Hash::from([28u8; 32]);

        assert_eq!(
            external_data_hashes(&format!(
                "${{*inputs.probe ? external_data.{first} | external_data.{second}}}"
            )),
            vec![first, second]
        );
        assert_eq!(
            external_data_hashes(&format!(
                "${{*inputs.probe ? external_data.{first} | external_data.{first}}}"
            )),
            vec![first]
        );
    }

    /// A selector argument is a literal path, so a reference written inside one
    /// names nothing: the resolver never interpolates the argument, and a scan
    /// that descended into it would demand a declaration for bytes nothing reads.
    #[test]
    fn external_data_hashes_ignores_a_selector_argument() {
        let hash = Hash::from([26u8; 32]);

        assert_eq!(
            external_data_hashes(&format!("${{inputs.payload:file(${{external_data.{hash}}})}}"))
                .len(),
            0,
            "a `:file` selector argument names no external data"
        );
        assert_eq!(
            external_data_hashes(&format!("${{inputs.payload:zip(${{external_data.{hash}}})}}"))
                .len(),
            0,
            "a `:zip` selector argument names no external data"
        );
    }

    /// A reference whose payload is not a hash, and a template with no
    /// reference at all, name nothing.
    #[test]
    fn external_data_hashes_ignores_values_that_name_no_hash() {
        assert_eq!(
            external_data_hashes("${external_data.not-a-hash}").len(),
            0,
            "a reference whose name is not a hash reads no external data"
        );
        assert_eq!(
            external_data_hashes("${external_data.}").len(),
            0,
            "an empty reference name reads no external data"
        );
        assert_eq!(
            external_data_hashes("plain text").len(),
            0,
            "a template with no reference reads no external data"
        );
        assert_eq!(
            external_data_hashes("${external_data.unclosed").len(),
            0,
            "an unclosed reference reads no external data"
        );
    }

    #[tokio::test]
    async fn file_selector_refuses_escaping_paths_with_same_verdict_as_parser() {
        let cases = [
            ("/abs/path", "must not be an absolute path"),
            ("..", "must not contain a '..' component"),
            ("a/../b", "must not contain a '..' component"),
            ("C:/drive", "must not contain a drive or UNC prefix"),
            ("C:drive", "must not contain a drive or UNC prefix"),
            ("back\\slash", "must not contain a backslash separator"),
        ];
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("x".to_string(), "payload".to_string())]);
        let ctx = full_ctx_with_inputs(
            None,
            &step_outputs,
            &env_vars,
            &tokens,
            Some(tmp.path()),
            &inputs,
            "linux",
        );
        for (path, expected_rule) in cases {
            let template = format!("${{inputs.x:file({path})}}");
            let err = resolve_template(&template, &ctx)
                .await
                .expect_err(&format!("template '{template}' must be refused"));
            let msg = err.to_string();
            assert!(msg.contains("':file' selector path"), "selector named in: {msg}");
            assert!(msg.contains(expected_rule), "expected '{expected_rule}' in: {msg}");
        }
    }

    #[tokio::test]
    async fn folder_selector_refuses_escaping_paths_with_same_verdict_as_parser() {
        let cases = [
            ("/abs/path", "must not be an absolute path"),
            ("..", "must not contain a '..' component"),
            ("a/../b", "must not contain a '..' component"),
            ("C:/drive", "must not contain a drive or UNC prefix"),
            ("C:drive", "must not contain a drive or UNC prefix"),
            ("back\\slash", "must not contain a backslash separator"),
        ];
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("x".to_string(), "not-a-zip".to_string())]);
        let ctx = full_ctx_with_inputs(
            None,
            &step_outputs,
            &env_vars,
            &tokens,
            Some(tmp.path()),
            &inputs,
            "linux",
        );
        for (path, expected_rule) in cases {
            let template = format!("${{inputs.x:folder({path})}}");
            let err = resolve_template(&template, &ctx)
                .await
                .expect_err(&format!("template '{template}' must be refused"));
            let msg = err.to_string();
            assert!(msg.contains("':folder' selector path"), "selector named in: {msg}");
            assert!(msg.contains(expected_rule), "expected '{expected_rule}' in: {msg}");
        }
    }

    #[tokio::test]
    async fn file_and_folder_selectors_accept_nested_relative_paths() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let step_outputs = BTreeMap::new();
        let env_vars = BTreeMap::new();
        let tokens = BTreeMap::new();
        let inputs = BTreeMap::from([("x".to_string(), "payload".to_string())]);
        let ctx = full_ctx_with_inputs(
            None,
            &step_outputs,
            &env_vars,
            &tokens,
            Some(tmp.path()),
            &inputs,
            "linux",
        );

        let file_result = resolve_template("${inputs.x:file(nested/dir/out.txt)}", &ctx)
            .await
            .expect("nested relative file path must be accepted");
        assert_eq!(file_result, tmp.path().join("nested/dir/out.txt").to_string_lossy());
        assert_eq!(
            tokio::fs::read(tmp.path().join("nested/dir/out.txt"))
                .await
                .expect("read materialized file"),
            b"payload"
        );

        let folder_err = resolve_template("${inputs.x:folder(nested/archive)}", &ctx)
            .await
            .expect_err("non-ZIP bytes must fail extraction after path validation");
        let folder_msg = folder_err.to_string();
        assert!(
            !folder_msg.contains("must not"),
            "nested relative folder path must pass sandbox validation: {folder_msg}"
        );
        assert!(
            folder_msg.contains("ZIP") || folder_msg.contains("archive"),
            "expected archive extraction failure, got: {folder_msg}"
        );
    }

    /// A ZIP entry whose name escapes the target directory must be rejected as a
    /// typed workflow error before any file is written. This pins the
    /// `enclosed_name()` contract (R12): zip 9.5.1 `name()` cannot fail, so the
    /// old `mangled_name()` error arm was unreachable.
    #[cfg(feature = "tool-presets")]
    #[tokio::test]
    async fn extract_archive_rejects_escaping_entry_name() {
        // A stored ZIP containing one entry named "../escape.txt".
        const BAD_ZIP: &[u8] = &[
            80, 75, 3, 4, 20, 0, 0, 0, 0, 0, 251, 188, 133, 93, 131, 22, 220, 140, 1, 0, 0, 0, 1,
            0, 0, 0, 13, 0, 0, 0, 46, 46, 47, 101, 115, 99, 97, 112, 101, 46, 116, 120, 116, 120,
            80, 75, 1, 2, 20, 3, 20, 0, 0, 0, 0, 0, 251, 188, 133, 93, 131, 22, 220, 140, 1, 0, 0,
            0, 1, 0, 0, 0, 13, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 1, 0, 0, 0, 0, 46, 46, 47,
            101, 115, 99, 97, 112, 101, 46, 116, 120, 116, 80, 75, 5, 6, 0, 0, 0, 0, 1, 0, 1, 0,
            59, 0, 0, 0, 44, 0, 0, 0, 0, 0,
        ];
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let target = tmp.path().join("out");
        tokio::fs::create_dir_all(&target).await.expect("create target");

        let err = super::extract_archive_to_folder(BAD_ZIP, &target, None)
            .await
            .expect_err("escaping entry must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("template: ZIP entry name error"), "typed workflow error: {msg}");
        assert!(msg.contains("escape.txt"), "error names the entry: {msg}");
        assert!(
            !target.join("escape.txt").exists(),
            "no file must be written outside/for an unsafe entry"
        );
    }
}
