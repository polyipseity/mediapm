//! Offline `AcoustID` auth commands reach the same auth-file-backed API the
//! CLI dispatches to.
//!
//! The library's fixed prompt is `cfg(test)` and is not visible to an
//! integration test, so this file owns a prompt double over the public seam.

use std::cell::RefCell;

use mediapm::auth::error::AuthError;
use mediapm::auth::prompt::SecretPrompt;
use mediapm::auth::service::{
    AuthAction, AuthOptions, AuthRuntime, AuthServiceId, run_auth_action,
};
use mediapm::auth::store::load_auth_file;

/// Feeds queued secrets to auth actions without a terminal.
struct IntegrationPrompt {
    secrets: RefCell<Vec<String>>,
}

impl IntegrationPrompt {
    fn new(secrets: Vec<String>) -> Self {
        Self { secrets: RefCell::new(secrets) }
    }
}

impl SecretPrompt for IntegrationPrompt {
    fn write_notice(&self, _text: &str) -> Result<(), AuthError> {
        Ok(())
    }

    fn read_secret(&self, _label: &'static str) -> Result<String, AuthError> {
        let secret = self.secrets.borrow_mut().remove(0);
        let trimmed = secret.trim();
        if trimmed.is_empty() {
            return Err(AuthError::EmptySecret);
        }
        Ok(trimmed.to_owned())
    }
}

#[tokio::test]
async fn acoustid_login_status_logout_use_the_configured_auth_file() {
    const SECRET: &str = "integration-key-that-must-not-leak";
    const USER_SECRET: &str = "integration-user-key-that-must-not-leak";

    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let auth_file = dir.path().join("auth.json");
    let prompt = IntegrationPrompt::new(vec![SECRET.to_owned(), USER_SECRET.to_owned()]);
    let runtime = AuthRuntime { auth_file: &auth_file, prompt: &prompt };
    let options = AuthOptions { offline: true, callback_port: None };
    let service = AuthServiceId::Acoustid;

    let login =
        run_auth_action(service, AuthAction::Login, options, &runtime).await.expect("login");
    assert!(
        !login.render_plain().contains(SECRET),
        "login outcome leaked the key: {}",
        login.render_plain()
    );
    assert!(
        !login.render_plain().contains(USER_SECRET),
        "login outcome leaked the user key: {}",
        login.render_plain()
    );
    let stored = load_auth_file(&auth_file).expect("load").expect("auth file");
    let credential = stored.services.acoustid.expect("stored credential");
    assert_eq!(credential.api_key, SECRET);
    assert_eq!(credential.user_api_key, USER_SECRET);

    let status =
        run_auth_action(service, AuthAction::Status, options, &runtime).await.expect("status");
    let status_plain = status.render_plain();
    assert!(
        status_plain.contains("\u{2713} AcoustID: logged in"),
        "status must report the logged-in state: {status_plain}"
    );
    assert!(
        status_plain.contains("--offline has no separate validation step"),
        "offline status must explain the missing validation step: {status_plain}"
    );
    assert!(!status_plain.contains(SECRET), "status leaked the key: {status_plain}");

    let outcome =
        run_auth_action(service, AuthAction::Logout, options, &runtime).await.expect("logout");
    assert!(
        outcome.render_plain().contains("--offline has no separate revocation step"),
        "offline logout must explain the missing revocation step: {}",
        outcome.render_plain()
    );
    assert!(
        !outcome.render_plain().contains(SECRET),
        "logout outcome leaked the key: {}",
        outcome.render_plain()
    );

    let loaded = load_auth_file(&auth_file).expect("load").expect("auth file");
    assert!(loaded.services.acoustid.is_none());
}

/// An offline `AcoustID` status must report the missing validation step without
/// leaking stored credentials.
#[tokio::test]
async fn acoustid_status_offline_prints_validation_notice() {
    const SECRET: &str = "status-key-that-must-not-leak";
    const USER_SECRET: &str = "status-user-key-that-must-not-leak";

    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let auth_file = dir.path().join("auth.json");
    mediapm::auth::store::save_auth_file(
        &auth_file,
        &mediapm::auth::store::AuthFile {
            services: mediapm::auth::store::AuthServices {
                acoustid: Some(mediapm::auth::store::AcoustIdCredential {
                    api_key: SECRET.to_owned(),
                    user_api_key: USER_SECRET.to_owned(),
                }),
                ..mediapm::auth::store::AuthServices::default()
            },
            ..mediapm::auth::store::AuthFile::default()
        },
    )
    .expect("seed auth file");

    let prompt = IntegrationPrompt::new(Vec::new());
    let runtime = AuthRuntime { auth_file: &auth_file, prompt: &prompt };
    let outcome = run_auth_action(
        AuthServiceId::Acoustid,
        AuthAction::Status,
        AuthOptions { offline: true, callback_port: None },
        &runtime,
    )
    .await
    .expect("offline status");

    let plain = outcome.render_plain();
    assert!(
        plain.contains("--offline has no separate validation step"),
        "offline status must explain the missing validation step: {plain}"
    );
    assert!(!plain.contains(SECRET), "status leaked the application key: {plain}");
    assert!(!plain.contains(USER_SECRET), "status leaked the user key: {plain}");
}
