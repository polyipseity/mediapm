//! Boot-time secret policy shared by the conductor CLI and its embedding hosts.

use std::path::PathBuf;

use mediapm_conductor::api::RuntimeStoragePaths;
use mediapm_conductor::conductor_impl::boot_secret_mode;
use mediapm_conductor::instance_key_secret::{
    InstanceKeySecret, InstanceKeySecretPolicy, ResolvedSecretMode, secret_path_for_state,
};
use mediapm_conductor::keyed_hash::KeyedHash;
use mediapm_conductor::{
    ConductorState, ConfigSource, NickelDocument, config::ConductorRuntimeConfig,
    config::InstanceKeySecretConfig, config::RuntimeConductorConfig,
    config::versions::encode_document, encode_state_json,
};

/// Default boot policy: secrets and the generated-format check are on, and
/// neither force flag is set.
fn default_policy() -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: true,
        require_generated_format: true,
        force_generate: false,
        force_disable: false,
    }
}

/// Writes one conductor config document beside the state file.
fn write_config(path: &PathBuf, use_secret: bool, require_generated_format: bool) {
    let document = NickelDocument {
        runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig {
            conductor: RuntimeConductorConfig {
                instance_key_secret: InstanceKeySecretConfig {
                    use_secret: mediapm_utils::value::Resolved::Explicit(use_secret),
                    require_generated_format: mediapm_utils::value::Resolved::Explicit(
                        require_generated_format,
                    ),
                },
                ..RuntimeConductorConfig::default()
            },
            ..ConductorRuntimeConfig::default()
        }),
        ..NickelDocument::default()
    };
    std::fs::write(path, encode_document(document).expect("encode config document"))
        .expect("write config document");
}

/// Fixture with a persisted V7 verifier and a secret file that only relaxed
/// parsing accepts.
struct VerifierFixture {
    _dir: mediapm_utils::temp::ManagedTempDir,
    config_paths: Vec<ConfigSource>,
    storage_paths: RuntimeStoragePaths,
    verifier: KeyedHash,
}

impl VerifierFixture {
    fn new() -> Self {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let storage_paths = RuntimeStoragePaths::new(&conductor_dir);
        let state_path = &storage_paths.state_file_path;
        let user_config = dir.path().join("conductor.ncl");
        let generated_config = conductor_dir.join("conductor.generated.ncl");

        // The generated document relaxes the format check. A strict boot would
        // reject the uppercase-without-newline spelling below, so a passing
        // boot proves the merged config reached the resolver.
        write_config(&user_config, true, true);
        write_config(&generated_config, true, false);

        let secret = InstanceKeySecret::generate().expect("generate secret");
        let verifier = secret.verifier();
        let generated = String::from_utf8(secret.to_generated_bytes()).expect("secret is utf-8");
        let relaxed = generated.trim_end().to_uppercase();
        std::fs::write(secret_path_for_state(state_path), relaxed).expect("write secret file");

        let mut state = ConductorState::new_empty();
        state.instance_key_secret_verifier = Some(verifier);
        std::fs::write(state_path, encode_state_json(&state, None).expect("encode state"))
            .expect("write state");

        Self {
            _dir: dir,
            config_paths: vec![
                ConfigSource::user(user_config),
                ConfigSource::generated(generated_config),
            ],
            storage_paths,
            verifier,
        }
    }

    fn config_paths(&self) -> &[ConfigSource] {
        &self.config_paths
    }

    fn storage_paths(&self) -> &RuntimeStoragePaths {
        &self.storage_paths
    }

    fn verifier(&self) -> KeyedHash {
        self.verifier
    }
}

/// The boot helper must merge both config documents, read the persisted
/// verifier, and resolve a keyed mode without duplicating the CLI's policy.
#[tokio::test]
async fn boot_secret_mode_loads_merged_policy_and_stored_verifier() {
    let fixture = VerifierFixture::new();
    let cas = mediapm_cas::new_in_memory_cas();
    let boot =
        boot_secret_mode(fixture.config_paths(), fixture.storage_paths(), &cas, default_policy())
            .await
            .expect("resolve boot secret mode");

    assert!(matches!(boot.mode, ResolvedSecretMode::Keyed(_)));
    assert_eq!(boot.verifier, Some(fixture.verifier()));
}

/// A V1 state envelope must reach the CAS-aware loader, not the direct JSON
/// decoder that rejects old versions. The envelope is empty, so no recorded
/// verifier or secret bytes are involved in this assertion.
#[tokio::test]
async fn boot_secret_mode_migrates_v1_state_instead_of_rejecting_it() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let conductor_dir = dir.path().join(".conductor");
    std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
    let paths = RuntimeStoragePaths::new(&conductor_dir);
    std::fs::write(&paths.state_file_path, r#"{"version":1,"instances":{},"aux":{}}"#)
        .expect("write V1 state envelope");

    let policy = InstanceKeySecretPolicy { force_generate: true, ..default_policy() };
    let cas = mediapm_cas::new_in_memory_cas();
    let boot = boot_secret_mode(&[], &paths, &cas, policy)
        .await
        .expect("V1 state must be migrated rather than reject boot");

    assert!(matches!(boot.mode, ResolvedSecretMode::Keyed(_)));
}
