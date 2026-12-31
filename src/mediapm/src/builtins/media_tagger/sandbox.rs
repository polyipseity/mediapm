//! Sandbox CLI runner for the `media-tagger` payload tool.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::conductor_bridge::constants::INPUT_CONTENT;
use crate::error::MediaPmError;
use crate::tools::workflows::media_tagger::MEDIA_TAGGER_OUTPUT_FILE;

use super::images::WriteImages;
use super::tags::WriteTags;
use super::{
    DEFAULT_ACOUSTID_ENDPOINT, DEFAULT_ARTISTS_GENRES, DEFAULT_CA_PROVIDERS,
    DEFAULT_CAA_APPROVED_ONLY, DEFAULT_CAA_ENDPOINT, DEFAULT_CAA_IMAGE_SIZE,
    DEFAULT_CACHE_EXPIRY_SECONDS, DEFAULT_COVER_ART_SLOT_COUNT, DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
    DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID, DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
    DEFAULT_ENABLE_RATINGS, DEFAULT_ENABLE_TAG_SAVING, DEFAULT_FOLKSONOMY_TAGS,
    DEFAULT_GENRES_FILTER, DEFAULT_JOIN_GENRES, DEFAULT_MAX_GENRES, DEFAULT_MIN_GENRE_USAGE,
    DEFAULT_MUSICBRAINZ_ENDPOINT, DEFAULT_ONLY_MY_GENRES, DEFAULT_PRESERVE_EXISTING_IMAGES,
    DEFAULT_RELEASE_ARS, DEFAULT_SAVE_IMAGES_TO_TAGS, DEFAULT_STANDALONE_ARTIST_GENRES,
    DEFAULT_TRACK_ARS, DEFAULT_USE_GENRES, DEFAULT_WRITE_IMAGES, DEFAULT_WRITE_TAGS,
    InternalMediaTaggerOptions, MetadataSelection, run_internal_media_tagger,
};
const DEFAULT_INCLUDE_USER_GENRES: bool = true;
const DEFAULT_INCLUDE_USER_RATINGS: bool = true;
const DEFAULT_INCLUDE_USER_COLLECTIONS: bool = true;
const DEFAULT_INCLUDE_USER_TAGS: bool = true;

const RETIRED_COMMAND_OPTIONS: [&str; 4] =
    ["option_args", "leading_args", "trailing_args", "enable_acoustid"];

const RENAMED_TAGGER_OPTIONS: [(&str, &str); 1] = [("preserve_images", "preserve_existing_images")];

/// Runs the `media-tagger` payload tool inside an already-materialized sandbox.
///
/// `auth_file` is the host credential path supplied by the step input
/// (`--auth-file`), not a sandbox-cwd default.
pub(crate) async fn run_sandbox_media_tagger(
    args: &BTreeMap<String, String>,
    sandbox_dir: &Path,
    env_pairs: &[(String, String)],
    auth_file: Option<PathBuf>,
) -> Result<(), MediaPmError> {
    let input_path = args
        .get(INPUT_CONTENT)
        .map(String::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| sandbox_dir.join(v));
    let output_path = args
        .get("output")
        .map(String::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map_or_else(|| sandbox_dir.join(MEDIA_TAGGER_OUTPUT_FILE), |v| sandbox_dir.join(v));
    let options = options_from_args(args, input_path, output_path, auth_file)?;
    run_internal_media_tagger(options, env_pairs)
        .await
        .map_err(|error| MediaPmError::Workflow(format!("media-tagger failed: {error:#}")))
}
/// Builds the pipeline options one step describes.
///
/// `output_path` is the sandbox-relative path where the `FFmetadata` document
/// is written (the step captures it). Cover-art artifacts are written under the
/// sandbox root beside it.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the step binds an option this
/// runner has no field for because the retired command mapping used to consume
/// it ([`RETIRED_COMMAND_OPTIONS`]), when a boolean is neither `true` nor
/// `false`, or when a number does not parse.
#[allow(clippy::too_many_lines)]
pub(crate) fn options_from_args(
    args: &BTreeMap<String, String>,
    input_path: Option<PathBuf>,
    output_path: PathBuf,
    auth_file: Option<PathBuf>,
) -> Result<InternalMediaTaggerOptions, MediaPmError> {
    reject_retired_command_options(args)?;

    let identifiers = parse_media_identifiers(args)?;
    identifiers.validate_required_producible().map_err(MediaPmError::Workflow)?;

    Ok(InternalMediaTaggerOptions {
        input_path,
        output_path,
        acoustid_endpoint: text(args, "acoustid_endpoint", DEFAULT_ACOUSTID_ENDPOINT),
        musicbrainz_endpoint: text(args, "musicbrainz_endpoint", DEFAULT_MUSICBRAINZ_ENDPOINT),
        caa_endpoint: text(args, "caa_endpoint", DEFAULT_CAA_ENDPOINT),
        // R48: when the binding is absent, fall back to the shared env var so the
        // runner reads the same variable the workflow wires into the step.
        cache_dir: optional_text(args, "cache_dir")
            .or_else(|| {
                std::env::var("MEDIAPM_TAGGER_CACHE_DIR").ok().and_then(|value| {
                    let trimmed = value.trim().to_owned();
                    (!trimmed.is_empty()).then_some(trimmed)
                })
            })
            .map(PathBuf::from),
        cache_index_schema_file: optional_text(args, "cache_index_schema_file")
            .or_else(|| {
                std::env::var("MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE").ok().and_then(|value| {
                    let trimmed = value.trim().to_owned();
                    (!trimmed.is_empty()).then_some(trimmed)
                })
            })
            .map(PathBuf::from),
        cache_expiry_seconds: number(args, "cache_expiry_seconds", DEFAULT_CACHE_EXPIRY_SECONDS)?,
        use_cache: flag(args, "use_cache", true)?,
        write_tags: {
            let s = text(args, "write_tags", DEFAULT_WRITE_TAGS);
            WriteTags::parse(&s).map_err(|e| {
                MediaPmError::Workflow(format!("media-tagger option 'write_tags': {e}"))
            })?
        },
        write_images: {
            let s = text(args, "write_images", DEFAULT_WRITE_IMAGES);
            WriteImages::parse(&s).map_err(|e| {
                MediaPmError::Workflow(format!("media-tagger option 'write_images': {e}"))
            })?
        },
        save_images_to_tags: flag(args, "save_images_to_tags", DEFAULT_SAVE_IMAGES_TO_TAGS)?,
        embed_only_one_front_image: flag(
            args,
            "embed_only_one_front_image",
            DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
        )?,
        cover_art_slot_count: number(args, "cover_art_slot_count", DEFAULT_COVER_ART_SLOT_COUNT)?,
        ca_providers: text(args, "ca_providers", DEFAULT_CA_PROVIDERS),
        caa_image_size: text(args, "caa_image_size", DEFAULT_CAA_IMAGE_SIZE),
        caa_approved_only: flag(args, "caa_approved_only", DEFAULT_CAA_APPROVED_ONLY)?,
        preserve_existing_images: flag(
            args,
            "preserve_existing_images",
            DEFAULT_PRESERVE_EXISTING_IMAGES,
        )?,
        delete_tags: optional_text(args, "delete_tags")
            .map(|value| crate::builtins::media_tag_edit::DeleteTags::parse(&value))
            .transpose()
            .map_err(|e| MediaPmError::Workflow(format!("media-tagger option 'delete_tags': {e}")))?
            .unwrap_or_default(),
        delete_stream_tags: optional_text(args, "delete_stream_tags")
            .map(|value| crate::builtins::media_tag_edit::DeleteStreamTags::parse(&value))
            .transpose()
            .map_err(|e| {
                MediaPmError::Workflow(format!("media-tagger option 'delete_stream_tags': {e}"))
            })?
            .unwrap_or_default(),
        enable_tag_saving: flag(args, "enable_tag_saving", DEFAULT_ENABLE_TAG_SAVING)?,
        enable_ratings: flag(args, "enable_ratings", DEFAULT_ENABLE_RATINGS)?,
        release_ars: flag(args, "release_ars", DEFAULT_RELEASE_ARS)?,
        track_ars: flag(args, "track_ars", DEFAULT_TRACK_ARS)?,
        use_genres: flag(args, "use_genres", DEFAULT_USE_GENRES)?,
        only_my_genres: flag(args, "only_my_genres", DEFAULT_ONLY_MY_GENRES)?,
        artists_genres: flag(args, "artists_genres", DEFAULT_ARTISTS_GENRES)?,
        standalone_artist_genres: flag(
            args,
            "standalone_artist_genres",
            DEFAULT_STANDALONE_ARTIST_GENRES,
        )?,
        folksonomy_tags: flag(args, "folksonomy_tags", DEFAULT_FOLKSONOMY_TAGS)?,
        max_genres: number(args, "max_genres", DEFAULT_MAX_GENRES)?,
        min_genre_usage: number(args, "min_genre_usage", DEFAULT_MIN_GENRE_USAGE)?,
        genres_filter: text(args, "genres_filter", DEFAULT_GENRES_FILTER),
        join_genres: text(args, "join_genres", DEFAULT_JOIN_GENRES),
        identifiers,
        enable_logged_in_features_musicbrainz: flag(
            args,
            "enable_logged_in_features_musicbrainz",
            DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
        )?,
        enable_logged_in_features_acoustid: flag(
            args,
            "enable_logged_in_features_acoustid",
            DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        )?,
        metadata_selection: MetadataSelection {
            include_user_genres: flag(args, "include_user_genres", DEFAULT_INCLUDE_USER_GENRES)?,
            include_user_ratings: flag(args, "include_user_ratings", DEFAULT_INCLUDE_USER_RATINGS)?,
            include_user_collections: flag(
                args,
                "include_user_collections",
                DEFAULT_INCLUDE_USER_COLLECTIONS,
            )?,
            include_user_tags: flag(args, "include_user_tags", DEFAULT_INCLUDE_USER_TAGS)?,
        },
        auth_file,
    })
}

/// Refuses a step that binds a retired or renamed tagger option.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] naming the option and the value when
/// the step binds one of [`RETIRED_COMMAND_OPTIONS`], a renamed tagger option,
/// or the removed `strict_identification` option. Renamed options include their
/// replacement and instruct the caller to migrate the document to v4; removed
/// command-mapping options explain that no field of the host runner reads them.
fn reject_retired_command_options(args: &BTreeMap<String, String>) -> Result<(), MediaPmError> {
    if let Some(value) = args.get("strict_identification") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'strict_identification' is '{value}', but strict identification is always enforced; remove the option"
        )));
    }
    if let Some(value) = args.get("write_all_tags") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'write_all_tags' is '{value}', but it was retired; use write_tags (all writes every tag)"
        )));
    }
    if let Some(value) = args.get("write_all_images") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'write_all_images' is '{value}', but it was retired; use write_images (all writes every type)"
        )));
    }
    if let Some(value) = args.get("caa_image_types") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'caa_image_types' is '{value}', but it was retired; use write_images (same all/-name grammar)"
        )));
    }
    if let Some(value) = args.get("preserve_existing_tags") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'preserve_existing_tags' is '{value}', but it was retired; use delete_tags (all removes every global tag)"
        )));
    }
    if let Some(value) = args.get("clear_existing_tags") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'clear_existing_tags' is '{value}', but it was retired; use delete_tags (all removes every global tag)"
        )));
    }
    if let Some(value) = args.get("preserve_existing_stream_tags") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'preserve_existing_stream_tags' is '{value}', but it was retired; use delete_stream_tags (all removes every per-track block)"
        )));
    }
    if let Some(value) = args.get("musicbrainz_identity") {
        return Err(MediaPmError::Workflow(format!(
            "media-tagger option 'musicbrainz_identity' is '{value}', but it was retired; use per-field identifier intents (musicbrainz_recording_id, musicbrainz_release_id, musicbrainz_release_group_id, musicbrainz_track_id, isrc, discid, iswc) instead"
        )));
    }
    for key in RETIRED_COMMAND_OPTIONS {
        if let Some(value) = args.get(key) {
            return Err(MediaPmError::Workflow(format!(
                "media-tagger option '{key}' is '{value}', but the tagging step renders no command, so no field of it reads the option; remove it"
            )));
        }
    }
    for (key, replacement) in RENAMED_TAGGER_OPTIONS {
        if let Some(value) = args.get(key) {
            return Err(MediaPmError::Workflow(format!(
                "media-tagger option '{key}' is '{value}', but this option was renamed to '{replacement}'; migrate the document to v4 and use '{replacement}' instead"
            )));
        }
    }
    Ok(())
}

// musicbrainz_identity mode removed in v10 (T4); identifier intents are per-field.

/// Parses flat identifier step options into a [`crate::config::MediaIdentifiers`].
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when any identifier value is malformed.
fn parse_media_identifiers(
    args: &BTreeMap<String, String>,
) -> Result<crate::config::MediaIdentifiers, MediaPmError> {
    fn parse_intent<T>(
        args: &BTreeMap<String, String>,
        key: &str,
    ) -> Result<mediapm_utils::Value::Raw<crate::config::IdentifierIntent<T>>, MediaPmError>
    where
        T: std::str::FromStr<Err = String>,
    {
        match optional_text(args, key) {
            Some(value) => value
                .parse::<crate::config::IdentifierIntent<T>>()
                .map(mediapm_utils::Value::Raw::Stated)
                .map_err(|e| MediaPmError::Workflow(format!("media-tagger option '{key}': {e}"))),
            None => Ok(mediapm_utils::Value::Raw::Missing),
        }
    }

    Ok(crate::config::MediaIdentifiers {
        musicbrainz_recording_id: parse_intent(args, "musicbrainz_recording_id")?,
        musicbrainz_release_id: parse_intent(args, "musicbrainz_release_id")?,
        musicbrainz_release_group_id: parse_intent(args, "musicbrainz_release_group_id")?,
        musicbrainz_track_id: parse_intent(args, "musicbrainz_track_id")?,
        isrc: parse_intent(args, "isrc")?,
        discid: parse_intent(args, "discid")?,
        iswc: parse_intent(args, "iswc")?,
    })
}

/// Returns the text option `key` binds, or `default` when the step binds none.
fn text(args: &BTreeMap<String, String>, key: &str, default: &str) -> String {
    args.get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map_or_else(|| default.to_string(), ToString::to_string)
}

/// Returns the text option `key` binds, or `None` when the step binds none.
///
/// Blank text is `None`: an unset option and one set to nothing both mean the
/// pipeline should decide, which is what the sentinel values it accepts
/// (`auto`, an absent key) also resolve to.
fn optional_text(args: &BTreeMap<String, String>, key: &str) -> Option<String> {
    args.get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

/// Returns the boolean option `key` binds, or `default` when the step binds none.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] naming the option and the value when the
/// bound text is neither `true` nor `false`: silently reading it as `false`
/// would turn a mistyped option into a policy the user never asked for.
fn flag(args: &BTreeMap<String, String>, key: &str, default: bool) -> Result<bool, MediaPmError> {
    let Some(value) = args.get(key).map(|value| value.trim()).filter(|value| !value.is_empty())
    else {
        return Ok(default);
    };
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(MediaPmError::Workflow(format!(
            "media-tagger option '{key}' is '{value}', which is neither 'true' nor 'false'"
        ))),
    }
}

/// Returns the numeric option `key` binds, or `default` when the step binds none.
///
/// `unlimited` is accepted case-insensitively and parsed via `u64::MAX`
/// for numeric options that support it (e.g. `max_genres`).
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] naming the option and the value when the
/// bound text does not parse as the number the pipeline reads.
fn number<T: std::str::FromStr>(
    args: &BTreeMap<String, String>,
    key: &str,
    default: T,
) -> Result<T, MediaPmError> {
    let Some(value) = args.get(key).map(|value| value.trim()).filter(|value| !value.is_empty())
    else {
        return Ok(default);
    };
    if value.eq_ignore_ascii_case("unlimited") {
        return "18446744073709551615".parse::<T>().map_err(|_| {
            MediaPmError::Workflow(format!(
                "media-tagger option '{key}' is 'unlimited', which is not supported for this option"
            ))
        });
    }
    value.parse::<T>().map_err(|_| {
        MediaPmError::Workflow(format!(
            "media-tagger option '{key}' is '{value}', which is not a number in the form it reads"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvVarGuard {
        key: &'static str,
        previous: Option<std::ffi::OsString>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let previous = std::env::var_os(key);
            // SAFETY: serialized by ENV_LOCK in the caller.
            unsafe { std::env::set_var(key, value) };
            Self { key, previous }
        }

        fn unset(key: &'static str) -> Self {
            let previous = std::env::var_os(key);
            // SAFETY: serialized by ENV_LOCK in the caller.
            unsafe { std::env::remove_var(key) };
            Self { key, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            // SAFETY: serialized by ENV_LOCK in the caller.
            unsafe {
                match self.previous.take() {
                    Some(value) => std::env::set_var(self.key, value),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    #[test]
    fn cache_dir_falls_back_to_env_when_binding_absent() {
        let _lock = ENV_LOCK.lock().expect("env lock");
        let _guard = EnvVarGuard::set("MEDIAPM_TAGGER_CACHE_DIR", "/tmp/mediapm-tagger-cache");
        let opts = options_from_args(&BTreeMap::new(), None, PathBuf::from("out.ffmeta"), None)
            .expect("options");
        assert_eq!(opts.cache_dir.as_deref(), Some(Path::new("/tmp/mediapm-tagger-cache")));
    }

    #[test]
    fn cache_dir_binding_takes_precedence_over_env() {
        let _lock = ENV_LOCK.lock().expect("env lock");
        let _guard = EnvVarGuard::set("MEDIAPM_TAGGER_CACHE_DIR", "/tmp/from-env");
        let mut args = BTreeMap::new();
        args.insert("cache_dir".to_string(), "/tmp/from-binding".to_string());
        let opts =
            options_from_args(&args, None, PathBuf::from("out.ffmeta"), None).expect("options");
        assert_eq!(opts.cache_dir.as_deref(), Some(Path::new("/tmp/from-binding")));
    }

    #[test]
    fn cache_dir_absent_binding_and_absent_env_yields_none() {
        let _lock = ENV_LOCK.lock().expect("env lock");
        let _guard = EnvVarGuard::unset("MEDIAPM_TAGGER_CACHE_DIR");
        let opts = options_from_args(&BTreeMap::new(), None, PathBuf::from("out.ffmeta"), None)
            .expect("options");
        assert_eq!(opts.cache_dir, None);
    }

    #[test]
    fn cache_index_schema_file_falls_back_to_env_when_binding_absent() {
        let _lock = ENV_LOCK.lock().expect("env lock");
        let _guard = EnvVarGuard::set(
            "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE",
            "/tmp/from-env/cache-media-tagger-network-index/v1.schema.json",
        );
        let opts = options_from_args(&BTreeMap::new(), None, PathBuf::from("out.ffmeta"), None)
            .expect("options");
        assert_eq!(
            opts.cache_index_schema_file.as_deref(),
            Some(Path::new("/tmp/from-env/cache-media-tagger-network-index/v1.schema.json"))
        );
    }

    #[test]
    fn cache_index_schema_file_binding_takes_precedence_over_env() {
        let _lock = ENV_LOCK.lock().expect("env lock");
        let _guard = EnvVarGuard::set(
            "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE",
            "/tmp/from-env/cache-media-tagger-network-index/v1.schema.json",
        );
        let mut args = BTreeMap::new();
        args.insert(
            "cache_index_schema_file".to_string(),
            "/tmp/from-flag/cache-media-tagger-network-index/v1.schema.json".to_string(),
        );
        let opts =
            options_from_args(&args, None, PathBuf::from("out.ffmeta"), None).expect("options");
        assert_eq!(
            opts.cache_index_schema_file.as_deref(),
            Some(Path::new("/tmp/from-flag/cache-media-tagger-network-index/v1.schema.json")),
            "explicit --cache-index-schema-file flag must win over MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE"
        );
    }

    #[test]
    fn cache_index_schema_file_absent_binding_and_absent_env_yields_none() {
        let _lock = ENV_LOCK.lock().expect("env lock");
        let _guard = EnvVarGuard::unset("MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE");
        let opts = options_from_args(&BTreeMap::new(), None, PathBuf::from("out.ffmeta"), None)
            .expect("options");
        assert_eq!(opts.cache_index_schema_file, None);
    }

    #[test]
    fn standalone_artist_genres_defaults_to_true() {
        let opts = options_from_args(&BTreeMap::new(), None, PathBuf::from("out.ffmeta"), None)
            .expect("options");
        assert!(opts.standalone_artist_genres, "default must keep the fallback (store more)");
    }

    #[test]
    fn standalone_artist_genres_false_is_parsed() {
        let mut args = BTreeMap::new();
        args.insert("standalone_artist_genres".to_string(), "false".to_string());
        let opts =
            options_from_args(&args, None, PathBuf::from("out.ffmeta"), None).expect("options");
        assert!(!opts.standalone_artist_genres, "explicit false must reach the pipeline option");
    }

    /// Asserts the shared command-mapping rejection names `key` and tells the
    /// caller to remove it.
    fn assert_retired_command_option_is_rejected(key: &str) {
        let mut args = BTreeMap::new();
        args.insert(key.to_string(), "value".to_string());
        let error = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired command option must be rejected");
        let message = format!("{error:#}");
        assert!(message.contains(key), "message must name {key}: {message}");
        assert!(message.contains("remove it"), "message must say to remove {key}: {message}");
    }

    #[test]
    fn retired_option_args_is_rejected_by_name() {
        assert_retired_command_option_is_rejected("option_args");
    }

    #[test]
    fn retired_leading_args_is_rejected_by_name() {
        assert_retired_command_option_is_rejected("leading_args");
    }

    #[test]
    fn retired_trailing_args_is_rejected_by_name() {
        assert_retired_command_option_is_rejected("trailing_args");
    }

    #[test]
    fn retired_enable_acoustid_is_rejected_by_name() {
        assert_retired_command_option_is_rejected("enable_acoustid");
    }

    #[test]
    fn retired_write_all_tags_is_rejected_with_replacement() {
        let mut args = BTreeMap::new();
        args.insert("write_all_tags".to_string(), "true".to_string());
        let err = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired option must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("write_all_tags"), "message must name old option: {msg}");
        assert!(
            msg.contains("write_tags (all writes every tag)"),
            "message must name replacement: {msg}"
        );
    }

    /// Proves the sandbox runner actually wires the input file into the tagger:
    /// when identity is `none` and existing global tags are preserved by default
    /// (no delete_tags), the input's tags must appear in the emitted ffmetadata.
    /// A dropped input would leave the output without the probe tag.
    #[tokio::test]
    async fn standalone_tagger_sandbox_proves_input_wiring() {
        let dir = mediapm_utils::temp::output_dir().expect("tempdir");
        let input = dir.path().join("in.wav");
        let mut cmd = std::process::Command::new("ffmpeg");
        cmd.args([
            "-y",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=8000:cl=mono",
            "-t",
            "0.1",
            "-metadata",
            "title=ProbeTitle",
        ])
        .arg(&input);
        crate::child_env::apply_std(
            &mut cmd,
            &crate::child_env::default_host_inherited_env_pairs(),
        );
        let status = cmd.status().expect("spawn ffmpeg");
        assert!(status.success(), "ffmpeg must create the fixture input");

        let mut args = BTreeMap::new();
        args.insert(INPUT_CONTENT.to_string(), "in.wav".to_string());
        args.insert("output".to_string(), "out.ffmeta".to_string());
        // Disable MusicBrainz resolution: all identifier intents set to none.
        for key in [
            "musicbrainz_recording_id",
            "musicbrainz_release_id",
            "musicbrainz_release_group_id",
            "musicbrainz_track_id",
            "isrc",
            "discid",
            "iswc",
        ] {
            args.insert(key.to_string(), "none".to_string());
        }
        // Default: no delete_tags => existing global tags are preserved.
        args.insert("use_cache".to_string(), "false".to_string());

        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let result = run_sandbox_media_tagger(&args, dir.path(), &env_pairs, None).await;
        // All identifiers are none: resolution is skipped, and the wrapper
        // still writes fallback ffmetadata from the input.
        result
            .expect("all-none identifiers should skip resolution and still write fallback output");

        let output =
            std::fs::read_to_string(dir.path().join("out.ffmeta")).expect("read output ffmetadata");
        assert!(
            output.contains("ProbeTitle"),
            "output ffmetadata must contain the input's preserved title tag, proving the sandbox input was wired: {output}"
        );
    }

    #[test]
    fn bound_musicbrainz_identity_is_refused_by_name() {
        let mut args = BTreeMap::new();
        args.insert("musicbrainz_identity".to_string(), "acoustid".to_string());
        let error = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired option must be rejected");
        let message = format!("{error:#}");
        assert!(message.contains("musicbrainz_identity"), "message names old option: {message}");
        assert!(message.contains("retired"), "message marks it retired: {message}");
        assert!(
            message.contains("per-field identifier intents"),
            "message points to replacement: {message}"
        );
    }

    #[test]
    fn retired_write_all_images_is_rejected_with_replacement() {
        let mut args = BTreeMap::new();
        args.insert("write_all_images".to_string(), "true".to_string());
        let error = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired option must be rejected");
        let message = format!("{error:#}");
        assert!(message.contains("write_all_images"), "message names old option: {message}");
        assert!(message.contains("write_images"), "message names replacement: {message}");
        assert!(
            message.contains("all writes every type"),
            "message gives replacement guidance: {message}"
        );
    }

    #[test]
    fn retired_caa_image_types_is_rejected_with_replacement() {
        let mut args = BTreeMap::new();
        args.insert("caa_image_types".to_string(), "front".to_string());
        let error = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired option must be rejected");
        let message = format!("{error:#}");
        assert!(message.contains("caa_image_types"), "message names old option: {message}");
        assert!(message.contains("write_images"), "message names replacement: {message}");
        assert!(
            message.contains("same all/-name grammar"),
            "message gives replacement guidance: {message}"
        );
    }

    #[test]
    fn retired_preserve_existing_tags_is_rejected_with_replacement() {
        let mut args = BTreeMap::new();
        args.insert("preserve_existing_tags".to_string(), "true".to_string());
        let error = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired option must be rejected");
        let message = format!("{error:#}");
        assert!(message.contains("preserve_existing_tags"), "message names old option: {message}");
        assert!(message.contains("delete_tags"), "message names replacement: {message}");
        assert!(
            message.contains("all removes every global tag"),
            "message gives replacement guidance: {message}"
        );
    }

    #[test]
    fn retired_preserve_existing_stream_tags_is_rejected_with_replacement() {
        let mut args = BTreeMap::new();
        args.insert("preserve_existing_stream_tags".to_string(), "true".to_string());
        let error = options_from_args(&args, None, PathBuf::from("out.ffmeta"), None)
            .expect_err("retired option must be rejected");
        let message = format!("{error:#}");
        assert!(
            message.contains("preserve_existing_stream_tags"),
            "message names old option: {message}"
        );
        assert!(message.contains("delete_stream_tags"), "message names replacement: {message}");
        assert!(
            message.contains("all removes every per-track block"),
            "message gives replacement guidance: {message}"
        );
    }

    /// Neither media identifiers nor step options set a key: sandbox parsing applies
    /// effective defaults (recording required, others infer) and absent inputs inject no literals.
    #[test]
    fn parse_media_identifiers_applies_effective_defaults_when_all_seven_keys_are_absent() {
        let identifiers = parse_media_identifiers(&BTreeMap::new()).expect("defaults parse");
        let expected = crate::config::MediaIdentifiers::default();
        assert_eq!(
            identifiers.musicbrainz_recording_id, expected.musicbrainz_recording_id,
            "effective default for musicbrainz_recording_id must be required"
        );
        assert_eq!(
            identifiers.musicbrainz_release_id, expected.musicbrainz_release_id,
            "effective default for musicbrainz_release_id must be infer"
        );
        assert_eq!(
            identifiers.musicbrainz_release_group_id, expected.musicbrainz_release_group_id,
            "effective default for musicbrainz_release_group_id must be infer"
        );
        assert_eq!(
            identifiers.musicbrainz_track_id, expected.musicbrainz_track_id,
            "effective default for musicbrainz_track_id must be infer"
        );
        assert_eq!(identifiers.isrc, expected.isrc, "effective default for isrc must be infer");
        assert_eq!(
            identifiers.discid, expected.discid,
            "effective default for discid must be infer"
        );
        assert_eq!(identifiers.iswc, expected.iswc, "effective default for iswc must be infer");
        assert_eq!(identifiers.musicbrainz_recording_id_effective().as_str(), "required");
        assert_eq!(identifiers.musicbrainz_release_id_effective().as_str(), "infer");
        assert_eq!(identifiers.musicbrainz_release_group_id_effective().as_str(), "infer");
        assert_eq!(identifiers.musicbrainz_track_id_effective().as_str(), "infer");
        assert_eq!(identifiers.isrc_effective().as_str(), "infer");
        assert_eq!(identifiers.discid_effective().as_str(), "infer");
        assert_eq!(identifiers.iswc_effective().as_str(), "infer");

        // The full options path also applies the same defaults when absent.
        let options = options_from_args(&BTreeMap::new(), None, PathBuf::from("out.ffmeta"), None)
            .expect("options");
        assert_eq!(options.identifiers, expected);
    }

    /// Sandbox parsing honors the resolved per-key value for all seven keys and all intent forms
    /// (none/infer/required/explicit). Absent keys keep defaults independently, so a step-resolved
    /// value wins for its key while other keys inherit their own values/defaults.
    #[test]
    fn parse_media_identifiers_parses_all_intent_forms_for_all_seven_keys_independently() {
        let cases: [(&str, &str); 7] = [
            ("musicbrainz_recording_id", "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"),
            ("musicbrainz_release_id", "11111111-2222-3333-4444-555555555555"),
            ("musicbrainz_release_group_id", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
            ("musicbrainz_track_id", "12345678-1234-1234-1234-1234567890ab"),
            ("isrc", "USRC17607839"),
            ("discid", "XzPS7vW.HPHsYemQh0HBUGr8vuU-"),
            ("iswc", "T-345.246.800-1"),
        ];
        let all_keys = cases.map(|(key, _)| key);
        let defaults = crate::config::MediaIdentifiers::default();

        for (key, explicit_value) in cases {
            for value in ["none", "infer", "required", explicit_value] {
                let mut args = BTreeMap::new();
                args.insert(key.to_string(), value.to_string());
                let identifiers = parse_media_identifiers(&args)
                    .unwrap_or_else(|error| panic!("parse '{key}'='{value}': {error}"));
                let actual = match key {
                    "musicbrainz_recording_id" => {
                        identifiers.musicbrainz_recording_id_effective().as_str()
                    }
                    "musicbrainz_release_id" => {
                        identifiers.musicbrainz_release_id_effective().as_str()
                    }
                    "musicbrainz_release_group_id" => {
                        identifiers.musicbrainz_release_group_id_effective().as_str()
                    }
                    "musicbrainz_track_id" => identifiers.musicbrainz_track_id_effective().as_str(),
                    "isrc" => identifiers.isrc_effective().as_str(),
                    "discid" => identifiers.discid_effective().as_str(),
                    "iswc" => identifiers.iswc_effective().as_str(),
                    other => panic!("unknown key {other}"),
                };
                assert_eq!(
                    actual.as_str(),
                    value,
                    "sandbox parsing must keep the resolved value for '{key}'"
                );

                // Absent keys keep defaults independently.
                for other_key in all_keys {
                    if other_key == key {
                        continue;
                    }
                    let (actual_other, default_other) = match other_key {
                        "musicbrainz_recording_id" => (
                            identifiers.musicbrainz_recording_id_effective().as_str(),
                            defaults.musicbrainz_recording_id_effective().as_str(),
                        ),
                        "musicbrainz_release_id" => (
                            identifiers.musicbrainz_release_id_effective().as_str(),
                            defaults.musicbrainz_release_id_effective().as_str(),
                        ),
                        "musicbrainz_release_group_id" => (
                            identifiers.musicbrainz_release_group_id_effective().as_str(),
                            defaults.musicbrainz_release_group_id_effective().as_str(),
                        ),
                        "musicbrainz_track_id" => (
                            identifiers.musicbrainz_track_id_effective().as_str(),
                            defaults.musicbrainz_track_id_effective().as_str(),
                        ),
                        "isrc" => (
                            identifiers.isrc_effective().as_str(),
                            defaults.isrc_effective().as_str(),
                        ),
                        "discid" => (
                            identifiers.discid_effective().as_str(),
                            defaults.discid_effective().as_str(),
                        ),
                        "iswc" => (
                            identifiers.iswc_effective().as_str(),
                            defaults.iswc_effective().as_str(),
                        ),
                        other => panic!("unknown key {other}"),
                    };
                    assert_eq!(
                        actual_other, default_other,
                        "absent key '{other_key}' must keep its default when '{key}' is set"
                    );
                }
            }
        }

        // Mixed: each key gets its own resolved value; absent keys are not injected.
        let mut args = BTreeMap::new();
        args.insert("musicbrainz_recording_id".to_string(), "none".to_string());
        args.insert("isrc".to_string(), "GBAYE0000351".to_string());
        args.insert("iswc".to_string(), "required".to_string());
        let identifiers = parse_media_identifiers(&args).expect("mixed parse");
        assert_eq!(identifiers.musicbrainz_recording_id_effective().as_str(), "none");
        assert_eq!(identifiers.isrc_effective().as_str(), "GBAYE0000351");
        assert_eq!(identifiers.iswc_effective().as_str(), "required");
        assert_eq!(identifiers.musicbrainz_release_id_effective().as_str(), "infer");
        assert_eq!(identifiers.musicbrainz_release_group_id_effective().as_str(), "infer");
        assert_eq!(identifiers.musicbrainz_track_id_effective().as_str(), "infer");
        assert_eq!(identifiers.discid_effective().as_str(), "infer");
    }
}
