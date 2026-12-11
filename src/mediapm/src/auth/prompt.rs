//! Hidden prompt seam shared by the auth services.
//!
//! Real secrets come from a terminal without echo; tests inject a fixed
//! sequence through [`SecretPrompt`] instead of driving a real TTY.

#[cfg(test)]
use std::cell::RefCell;

use console::{Term, style};

use super::error::AuthError;

fn format_notice(text: &str) -> String {
    if let Some((first, rest)) = text.split_once('\n') {
        format!("{}\n{}", style(first).bold(), rest)
    } else {
        style(text).bold().to_string()
    }
}

#[cfg(test)]
pub(crate) fn format_notice_for_test(text: &str) -> String {
    format_notice(text)
}

/// Reads one secret without echoing it to the user.
pub trait SecretPrompt {
    /// Writes explanatory text to the prompt target before any secret is read.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::Service`] when the text cannot be written.
    fn write_notice(&self, text: &str) -> Result<(), AuthError>;

    /// Writes `label` to the prompt target and returns the trimmed secret.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::EmptySecret`] when the trimmed input is empty and
    /// [`AuthError::Service`] when the prompt cannot be written or read.
    fn read_secret(&self, label: &'static str) -> Result<String, AuthError>;
}

/// Secret prompt backed by stderr and `console`'s no-echo line reader.
///
/// `Term::stderr()` is unbuffered, so `write_str` reaches stderr before
/// `read_secure_line` blocks (`console` 0.15.11 `src/term.rs:161`, `:237`,
/// `:373`). That reader returns `Ok("")` when stderr is not a TTY, which this
/// seam turns into [`AuthError::EmptySecret`] rather than a default secret.
pub struct ConsoleSecretPrompt {
    term: Term,
}

impl ConsoleSecretPrompt {
    /// Creates a prompt bound to the current process's stderr.
    #[must_use]
    pub fn new() -> Self {
        Self { term: Term::stderr() }
    }
}

impl Default for ConsoleSecretPrompt {
    fn default() -> Self {
        Self::new()
    }
}

impl SecretPrompt for ConsoleSecretPrompt {
    fn write_notice(&self, text: &str) -> Result<(), AuthError> {
        self.term.write_str(&format_notice(text)).map_err(|source| {
            AuthError::Service(format!("failed to write prompt notice: {source}"))
        })?;
        self.term.write_str("\n").map_err(|source| {
            AuthError::Service(format!("failed to write prompt notice: {source}"))
        })?;
        Ok(())
    }

    fn read_secret(&self, label: &'static str) -> Result<String, AuthError> {
        self.term.write_str(label).map_err(|source| {
            AuthError::Service(format!("failed to write secret prompt: {source}"))
        })?;
        let line = self
            .term
            .read_secure_line()
            .map_err(|source| AuthError::Service(format!("failed to read secret: {source}")))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Err(AuthError::EmptySecret);
        }
        Ok(trimmed.to_owned())
    }
}

/// Test-only prompt that yields queued secrets in request order.
#[cfg(test)]
pub(crate) struct FixedPrompt {
    secrets: RefCell<Vec<String>>,
}

#[cfg(test)]
impl FixedPrompt {
    /// Queues secrets in the order they will be requested.
    pub(crate) fn new(secrets: Vec<String>) -> Self {
        Self { secrets: RefCell::new(secrets) }
    }
}

#[cfg(test)]
impl SecretPrompt for FixedPrompt {
    fn write_notice(&self, _text: &str) -> Result<(), AuthError> {
        Ok(())
    }

    fn read_secret(&self, _label: &'static str) -> Result<String, AuthError> {
        let mut secrets = self.secrets.borrow_mut();
        if secrets.is_empty() {
            return Err(AuthError::Service("test prompt has no queued secrets left".to_owned()));
        }
        let trimmed = secrets.remove(0).trim().to_owned();
        if trimmed.is_empty() {
            return Err(AuthError::EmptySecret);
        }
        Ok(trimmed)
    }
}

#[cfg(test)]
impl std::fmt::Debug for FixedPrompt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FixedPrompt")
    }
}

#[cfg(test)]
mod tests {
    use super::{FixedPrompt, SecretPrompt, format_notice_for_test};
    use crate::auth::test_support::COLOUR_LOCK;

    #[test]
    fn fixed_prompt_returns_secrets_in_order() {
        let prompt = FixedPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);
        assert_eq!(prompt.read_secret("client id").unwrap(), "id");
        assert_eq!(prompt.read_secret("client secret").unwrap(), "secret");
        assert!(!format!("{prompt:?}").contains("secret"));
    }

    /// A captured notice has bold around only the first line when colour is
    /// enabled.
    ///
    /// The shared colour lock serializes this against every other auth test
    /// that flips the global `console` switch, so it is safe under plain
    /// `cargo test` as well as `nextest`.
    #[test]
    fn write_notice_bolds_only_the_first_line() {
        let _colour = COLOUR_LOCK.lock();
        let previous = console::colors_enabled();
        console::set_colors_enabled(true);
        let formatted = format_notice_for_test("first\nsecond\nthird");
        console::set_colors_enabled(previous);

        let first_newline = formatted.find('\n').expect("first newline");
        let first_line = &formatted[..first_newline];
        let rest = &formatted[first_newline + 1..];
        assert!(first_line.contains("\x1b[1m"), "first line must be bold: {formatted:?}");
        assert!(!rest.contains("\x1b["), "rest must be unchanged: {formatted:?}");
        assert_eq!(rest, "second\nthird");
    }

    /// With colour disabled, a notice is returned unchanged.
    ///
    /// The shared colour lock serializes this against every other auth test
    /// that flips the global `console` switch, so it is safe under plain
    /// `cargo test` as well as `nextest`.
    #[test]
    fn write_notice_is_unchanged_without_colour() {
        let _colour = COLOUR_LOCK.lock();
        let previous = console::colors_enabled();
        console::set_colors_enabled(false);
        let formatted = format_notice_for_test("first\nsecond");
        console::set_colors_enabled(previous);

        assert_eq!(formatted, "first\nsecond");
    }
}
