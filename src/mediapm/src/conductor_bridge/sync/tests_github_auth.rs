//! What the stored `GitHub` credential contributes to the sync report.
//!
//! A rejected credential warns exactly once per sync with a cause the user can
//! act on; the credential's account is announced by the start banner, never by
//! the report. These tests pin the report half; the provider's own tests pin
//! the request half (the bearer header and the anonymous retry).

use super::*;

/// An authenticated pass reports no warning.
#[test]
fn an_authenticated_sync_warns_about_nothing() {
    let auth = GitHubAuth::new("stored-github-token");
    auth.note_request();
    let mut report = ToolSyncReport::default();

    record_github_auth(&mut report, Some(&auth));

    assert!(report.warnings.is_empty(), "warnings: {:?}", report.warnings);
}

/// With no credential the report says nothing: anonymous is the documented
/// default, not a problem.
#[test]
fn an_anonymous_sync_says_nothing() {
    let mut report = ToolSyncReport::default();

    record_github_auth(&mut report, None);

    assert!(report.warnings.is_empty(), "warnings: {:?}", report.warnings);
}

/// A 401 warns once however many requests failed, names the login command as
/// the fix, and never carries the token.
#[test]
fn a_rejected_token_warns_once_with_the_login_command() {
    let auth = GitHubAuth::new("stored-github-token");
    auth.note_request();
    auth.note_rejection(reqwest::StatusCode::UNAUTHORIZED);
    auth.note_rejection(reqwest::StatusCode::UNAUTHORIZED);
    let mut report = ToolSyncReport::default();

    record_github_auth(&mut report, Some(&auth));

    assert_eq!(report.warnings.len(), 1, "warnings: {:?}", report.warnings);
    assert_eq!(report.warnings[0], crate::tools::provider::GITHUB_UNAUTHORIZED_WARNING);
    assert!(report.warnings[0].contains("mediapm auth login github"));
    assert!(!report.warnings[0].contains("stored-github-token"));
}

/// A 403 is a different message: the token was understood but throttled or
/// short on access, which a fresh login does not necessarily cure.
#[test]
fn a_forbidden_token_warns_with_its_own_message() {
    let auth = GitHubAuth::new("stored-github-token");
    auth.note_request();
    auth.note_rejection(reqwest::StatusCode::FORBIDDEN);
    let mut report = ToolSyncReport::default();

    record_github_auth(&mut report, Some(&auth));

    assert_eq!(report.warnings, vec![crate::tools::provider::GITHUB_FORBIDDEN_WARNING.to_string()]);
    assert_ne!(
        crate::tools::provider::GITHUB_FORBIDDEN_WARNING,
        crate::tools::provider::GITHUB_UNAUTHORIZED_WARNING
    );
}

/// When both statuses occur, one sync still reports one cause, and the 401
/// (the rejected token) wins because it explains the 403 too.
#[test]
fn both_statuses_yield_one_warning_naming_the_unauthorized_cause() {
    let auth = GitHubAuth::new("stored-github-token");
    auth.note_rejection(reqwest::StatusCode::FORBIDDEN);
    auth.note_rejection(reqwest::StatusCode::UNAUTHORIZED);
    let mut report = ToolSyncReport::default();

    record_github_auth(&mut report, Some(&auth));

    assert_eq!(
        report.warnings,
        vec![crate::tools::provider::GITHUB_UNAUTHORIZED_WARNING.to_string()]
    );
}
