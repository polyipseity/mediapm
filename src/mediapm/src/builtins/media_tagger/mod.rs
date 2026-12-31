//! Native mediapm metadata tagging pipeline.
//!
//! This module replaces the legacy external Picard step with an internal
//! `mediapm` flow:
//! 1. decode input audio and compute Chromaprint fingerprint,
//! 2. resolve MBIDs through AcoustID,
//! 3. fetch recording/release payloads through `musicbrainz_rs`,
//! 4. map metadata into `FFmetadata` key/value pairs,
//! 5. persist one `FFmetadata` document for downstream apply stages.
//!
//! Unresolved identity or metadata-fetch failures abort the step; there is no
//! degrade-to-fallback-map success path. Cover-art index lookups and image
//! downloads are unconditional hard failures — a failed image fetch is a missing
//! asset, not missing metadata — with `404` as the sole exception: the archive's
//! "no art exists" answer.
//! AcoustID lookup itself is only attempted when no recording MBID override is
//! supplied. A missing stored key is a hard error on that autodetection path;
//! when a key is stored, lookup/authentication failures are surfaced as hard
//! errors.
//! MBID override sentinel behavior:
//! - empty/omitted or `auto` => allow AcoustID autodetection path,
//! - `none` => disable AcoustID autodetection path entirely.

#![expect(
    clippy::doc_markdown,
    reason = "module docs reference upstream tool names (MBID, AcoustID, MusicBrainz) as plain terms"
)]

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use tokio::process::Command;

use crate::auth::store::AcoustIdCredential;

mod acoustid;
pub(crate) mod cover_art;
mod gate;
pub mod images;
mod musicbrainz;
mod resolve;
pub(crate) mod sandbox;
pub mod tags;
mod util;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::auth::store::{AcoustIdCredential, AuthFile, AuthServices, save_auth_file};
    use crate::builtins::media_tag_edit::ffmetadata;
    use crate::builtins::media_tagger::cover_art::{
        COVER_ART_PHASE_BUDGET, CacheExpiryPolicy, CoverArtArchiveImage, CoverArtArchiveResponse,
        MediaTaggerNetworkCache, SelectedCoverArt, insert_musicbrainz_image_tags,
        normalized_cover_art_types, persist_cover_art_slot_artifacts,
        select_cover_art_for_tag_embedding, select_highest_quality_cover_url,
    };
    use crate::builtins::media_tagger::musicbrainz::{
        MusicBrainzFetchShape, insert_extended_picard_tags,
    };
    use crate::builtins::media_tagger::util::resolve_ffmpeg_executable_from_configured_path;
    use crate::builtins::media_tagger::*;

    fn test_env_pairs() -> Vec<(String, String)> {
        crate::child_env::host_inherited_env_pairs(
            &mediapm_conductor::config::PlatformInheritedEnvVars::default(),
        )
    }

    /// Protects strict autodetection policy: when `recording_mbid` is absent,
    /// missing/blank `AcoustID` credentials must fail immediately.
    #[tokio::test]
    async fn run_internal_media_tagger_fails_when_acoustid_key_is_missing_for_autodetect() {
        let workspace = mediapm_utils::temp::output_dir().expect("tempdir");
        let input_path = workspace.path().join("input.mp3");
        let output_path = workspace.path().join("output.ffmetadata");
        std::fs::write(&input_path, b"dummy-bytes").expect("write input media stub");

        let result = run_internal_media_tagger(
            InternalMediaTaggerOptions {
                input_path: Some(input_path),
                output_path: output_path.clone(),
                acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
                musicbrainz_endpoint: DEFAULT_MUSICBRAINZ_ENDPOINT.to_string(),
                caa_endpoint: DEFAULT_CAA_ENDPOINT.to_string(),
                cache_dir: None,
                cache_index_schema_file: None,
                cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
                use_cache: true,
                write_tags: tags::WriteTags::default(),
                write_images: images::WriteImages::default(),
                save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
                embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
                ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
                caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
                caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
                preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
                delete_tags: crate::builtins::media_tag_edit::DeleteTags::default(),
                delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
                enable_ratings: DEFAULT_ENABLE_RATINGS,
                release_ars: DEFAULT_RELEASE_ARS,
                track_ars: DEFAULT_TRACK_ARS,
                use_genres: DEFAULT_USE_GENRES,
                only_my_genres: DEFAULT_ONLY_MY_GENRES,
                artists_genres: DEFAULT_ARTISTS_GENRES,
                folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
                standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
                max_genres: DEFAULT_MAX_GENRES,
                min_genre_usage: DEFAULT_MIN_GENRE_USAGE,
                genres_filter: DEFAULT_GENRES_FILTER.to_string(),
                join_genres: DEFAULT_JOIN_GENRES.to_string(),
                cover_art_slot_count: 8,
                identifiers: crate::config::MediaIdentifiers::default(),
                enable_logged_in_features_musicbrainz:
                    DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
                enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
                metadata_selection: MetadataSelection::default(),
                auth_file: None,
            },
            &test_env_pairs(),
        )
        .await;

        let error = result.expect_err("missing key on autodetect path must fail");
        assert!(
            error.to_string().contains(
                "AcoustID identification is required but no AcoustID login is available (run 'mediapm auth login acoustid')"
            ),
            "expected gate-aware missing-key failure but got: {error:#}"
        );
        assert!(
            !error.to_string().contains("decoding media for fingerprinting"),
            "missing-key validation should fail before decode path"
        );

        assert!(
            output_path.exists(),
            "wrapper should still write fallback ffmetadata output after error"
        );
    }

    /// Protects the AcoustID gate: when logged-in features are disabled, a
    /// required AcoustID lookup fails with the disabled message before any
    /// decode or key lookup happens.
    #[tokio::test]
    async fn run_internal_media_tagger_fails_when_acoustid_feature_is_disabled_for_autodetect() {
        let workspace = mediapm_utils::temp::output_dir().expect("tempdir");
        let input_path = workspace.path().join("input.mp3");
        let output_path = workspace.path().join("output.ffmetadata");
        std::fs::write(&input_path, b"dummy-bytes").expect("write input media stub");

        let result = run_internal_media_tagger(
            InternalMediaTaggerOptions {
                input_path: Some(input_path),
                output_path: output_path.clone(),
                acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
                musicbrainz_endpoint: DEFAULT_MUSICBRAINZ_ENDPOINT.to_string(),
                caa_endpoint: DEFAULT_CAA_ENDPOINT.to_string(),
                cache_dir: None,
                cache_index_schema_file: None,
                cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
                use_cache: true,
                write_tags: tags::WriteTags::default(),
                write_images: images::WriteImages::default(),
                save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
                embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
                ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
                caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
                caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
                preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
                delete_tags: crate::builtins::media_tag_edit::DeleteTags::default(),
                delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
                enable_ratings: DEFAULT_ENABLE_RATINGS,
                release_ars: DEFAULT_RELEASE_ARS,
                track_ars: DEFAULT_TRACK_ARS,
                use_genres: DEFAULT_USE_GENRES,
                only_my_genres: DEFAULT_ONLY_MY_GENRES,
                artists_genres: DEFAULT_ARTISTS_GENRES,
                folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
                standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
                max_genres: DEFAULT_MAX_GENRES,
                min_genre_usage: DEFAULT_MIN_GENRE_USAGE,
                genres_filter: DEFAULT_GENRES_FILTER.to_string(),
                join_genres: DEFAULT_JOIN_GENRES.to_string(),
                cover_art_slot_count: 8,
                identifiers: crate::config::MediaIdentifiers::default(),
                enable_logged_in_features_musicbrainz:
                    DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
                enable_logged_in_features_acoustid: false,
                metadata_selection: MetadataSelection::default(),
                auth_file: None,
            },
            &test_env_pairs(),
        )
        .await;

        let error = result.expect_err("disabled acoustid feature must fail autodetect");
        assert!(
            error.to_string().contains(
                "AcoustID identification is required but logged-in features for AcoustID are disabled (--enable-logged-in-features-acoustid=false)"
            ),
            "expected disabled-feature failure but got: {error:#}"
        );
        assert!(
            !error.to_string().contains("decoding media for fingerprinting"),
            "disabled-feature gate should fail before decode path"
        );
    }

    /// Protects behavior that when credentials are supplied, the
    /// `AcoustID` lookup path is attempted and failures are surfaced.
    #[tokio::test]
    async fn run_internal_media_tagger_with_key_attempts_lookup_path() {
        let workspace = mediapm_utils::temp::output_dir().expect("tempdir");
        let input_path = workspace.path().join("input.mp3");
        let output_path = workspace.path().join("output.ffmetadata");
        std::fs::write(&input_path, b"dummy-bytes").expect("write input media stub");
        let auth_file = workspace.path().join("auth.json");
        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    acoustid: Some(AcoustIdCredential {
                        api_key: "demo-key".to_string(),
                        user_api_key: "demo-user-key".to_string(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed the auth file with an AcoustID key");

        let result = run_internal_media_tagger(
            InternalMediaTaggerOptions {
                input_path: Some(input_path),
                output_path: output_path.clone(),
                acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
                musicbrainz_endpoint: DEFAULT_MUSICBRAINZ_ENDPOINT.to_string(),
                caa_endpoint: DEFAULT_CAA_ENDPOINT.to_string(),
                cache_dir: None,
                cache_index_schema_file: None,
                cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
                use_cache: true,
                write_tags: tags::WriteTags::default(),
                write_images: images::WriteImages::default(),
                save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
                embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
                ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
                caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
                caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
                preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
                delete_tags: crate::builtins::media_tag_edit::DeleteTags::default(),
                delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
                enable_ratings: DEFAULT_ENABLE_RATINGS,
                release_ars: DEFAULT_RELEASE_ARS,
                track_ars: DEFAULT_TRACK_ARS,
                use_genres: DEFAULT_USE_GENRES,
                only_my_genres: DEFAULT_ONLY_MY_GENRES,
                artists_genres: DEFAULT_ARTISTS_GENRES,
                folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
                standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
                max_genres: DEFAULT_MAX_GENRES,
                min_genre_usage: DEFAULT_MIN_GENRE_USAGE,
                genres_filter: DEFAULT_GENRES_FILTER.to_string(),
                join_genres: DEFAULT_JOIN_GENRES.to_string(),
                cover_art_slot_count: 8,
                identifiers: crate::config::MediaIdentifiers::default(),
                enable_logged_in_features_musicbrainz:
                    DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
                enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
                metadata_selection: MetadataSelection::default(),
                auth_file: Some(auth_file),
            },
            &test_env_pairs(),
        )
        .await;

        let error = result.expect_err("provided key should execute lookup path");
        assert!(
            error.to_string().contains("decoding media for fingerprinting"),
            "expected decode path failure when lookup path is active, got: {error:#}"
        );
        assert!(
            output_path.exists(),
            "ffmetadata output should still exist for workflow output-capture consistency"
        );
    }

    /// Protects D14: `none` everywhere resolves without MusicBrainz and without
    /// an acoustid key.
    #[tokio::test]
    async fn run_internal_media_tagger_none_everywhere_resolves_without_musicbrainz_or_key() {
        let workspace = mediapm_utils::temp::output_dir().expect("tempdir");
        let input_path = workspace.path().join("input.mp3");
        let output_path = workspace.path().join("output.ffmetadata");
        std::fs::write(&input_path, b"dummy-bytes").expect("write input media stub");

        let result = run_internal_media_tagger(
            InternalMediaTaggerOptions {
                input_path: Some(input_path),
                output_path: output_path.clone(),
                acoustid_endpoint: "http://127.0.0.1:9/invalid".to_string(),
                musicbrainz_endpoint: "http://127.0.0.1:9/invalid".to_string(),
                caa_endpoint: "http://127.0.0.1:9/invalid".to_string(),
                cache_dir: None,
                cache_index_schema_file: None,
                cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
                use_cache: false,
                write_tags: tags::WriteTags::default(),
                write_images: images::WriteImages::default(),
                save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
                embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
                ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
                caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
                caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
                preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
                delete_tags: crate::builtins::media_tag_edit::DeleteTags::default(),
                delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
                enable_ratings: DEFAULT_ENABLE_RATINGS,
                release_ars: DEFAULT_RELEASE_ARS,
                track_ars: DEFAULT_TRACK_ARS,
                use_genres: DEFAULT_USE_GENRES,
                only_my_genres: DEFAULT_ONLY_MY_GENRES,
                artists_genres: DEFAULT_ARTISTS_GENRES,
                folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
                standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
                max_genres: DEFAULT_MAX_GENRES,
                min_genre_usage: DEFAULT_MIN_GENRE_USAGE,
                genres_filter: DEFAULT_GENRES_FILTER.to_string(),
                join_genres: DEFAULT_JOIN_GENRES.to_string(),
                cover_art_slot_count: 8,
                identifiers: crate::config::MediaIdentifiers {
                    musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                        crate::config::IdentifierIntent::None,
                    ),
                    musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(
                        crate::config::IdentifierIntent::None,
                    ),
                    musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                        crate::config::IdentifierIntent::None,
                    ),
                    musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(
                        crate::config::IdentifierIntent::None,
                    ),
                    isrc: mediapm_utils::Value::Raw::Stated(crate::config::IdentifierIntent::None),
                    discid: mediapm_utils::Value::Raw::Stated(
                        crate::config::IdentifierIntent::None,
                    ),
                    iswc: mediapm_utils::Value::Raw::Stated(crate::config::IdentifierIntent::None),
                },
                enable_logged_in_features_musicbrainz:
                    DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
                enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
                metadata_selection: MetadataSelection::default(),
                auth_file: None,
            },
            &test_env_pairs(),
        )
        .await;

        result.expect("none-everywhere must not require MusicBrainz or an AcoustID key");
        assert!(output_path.exists(), "ffmetadata output should be written");
    }

    /// Protects sentinel behavior where `recording_mbid=none` disables AcoustID
    /// autodetection entirely.
    #[tokio::test]
    async fn run_internal_media_tagger_recording_none_skips_autodetect_path() {
        let workspace = mediapm_utils::temp::output_dir().expect("tempdir");
        let input_path = workspace.path().join("input.mp3");
        let output_path = workspace.path().join("output.ffmetadata");
        std::fs::write(&input_path, b"dummy-bytes").expect("write input media stub");

        let result = run_internal_media_tagger(
            InternalMediaTaggerOptions {
                input_path: Some(input_path),
                output_path: output_path.clone(),
                acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
                musicbrainz_endpoint: DEFAULT_MUSICBRAINZ_ENDPOINT.to_string(),
                caa_endpoint: DEFAULT_CAA_ENDPOINT.to_string(),
                cache_dir: None,
                cache_index_schema_file: None,
                cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
                use_cache: true,
                write_tags: tags::WriteTags::default(),
                write_images: images::WriteImages::default(),
                save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
                embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
                ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
                caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
                caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
                preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
                delete_tags: crate::builtins::media_tag_edit::DeleteTags::default(),
                delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
                enable_ratings: DEFAULT_ENABLE_RATINGS,
                release_ars: DEFAULT_RELEASE_ARS,
                track_ars: DEFAULT_TRACK_ARS,
                use_genres: DEFAULT_USE_GENRES,
                only_my_genres: DEFAULT_ONLY_MY_GENRES,
                artists_genres: DEFAULT_ARTISTS_GENRES,
                folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
                standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
                max_genres: DEFAULT_MAX_GENRES,
                min_genre_usage: DEFAULT_MIN_GENRE_USAGE,
                genres_filter: DEFAULT_GENRES_FILTER.to_string(),
                join_genres: DEFAULT_JOIN_GENRES.to_string(),
                cover_art_slot_count: 8,
                identifiers: crate::config::MediaIdentifiers {
                    musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                        crate::config::IdentifierIntent::None,
                    ),
                    ..crate::config::MediaIdentifiers::default()
                },
                enable_logged_in_features_musicbrainz:
                    DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
                enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
                metadata_selection: MetadataSelection::default(),
                auth_file: None,
            },
            &test_env_pairs(),
        )
        .await;

        let error = result.expect_err(
            "none recording intent should skip autodetect and not require AcoustID login",
        );
        let msg = error.to_string();
        assert!(
            !msg.contains("AcoustID identification is required"),
            "recording none must not trigger acoustid autodetect: {msg}"
        );
        assert!(
            output_path.exists(),
            "fallback ffmetadata output should still exist after resolution error"
        );
    }

    /// Protects sentinel behavior where `recording_mbid=auto` is equivalent to an
    /// omitted recording MBID and keeps autodetection active.
    #[tokio::test]
    async fn run_internal_media_tagger_recording_auto_keeps_autodetect_path() {
        let workspace = mediapm_utils::temp::output_dir().expect("tempdir");
        let input_path = workspace.path().join("input.mp3");
        let output_path = workspace.path().join("output.ffmetadata");
        std::fs::write(&input_path, b"dummy-bytes").expect("write input media stub");
        let auth_file = workspace.path().join("auth.json");
        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    acoustid: Some(AcoustIdCredential {
                        api_key: "demo-key".to_string(),
                        user_api_key: "demo-user-key".to_string(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed the auth file with an AcoustID key");

        let result = run_internal_media_tagger(
            InternalMediaTaggerOptions {
                input_path: Some(input_path),
                output_path: output_path.clone(),
                acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
                musicbrainz_endpoint: DEFAULT_MUSICBRAINZ_ENDPOINT.to_string(),
                caa_endpoint: DEFAULT_CAA_ENDPOINT.to_string(),
                cache_dir: None,
                cache_index_schema_file: None,
                cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
                use_cache: true,
                write_tags: tags::WriteTags::default(),
                write_images: images::WriteImages::default(),
                save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
                embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
                ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
                caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
                caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
                preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
                delete_tags: crate::builtins::media_tag_edit::DeleteTags::default(),
                delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
                enable_ratings: DEFAULT_ENABLE_RATINGS,
                release_ars: DEFAULT_RELEASE_ARS,
                track_ars: DEFAULT_TRACK_ARS,
                use_genres: DEFAULT_USE_GENRES,
                only_my_genres: DEFAULT_ONLY_MY_GENRES,
                artists_genres: DEFAULT_ARTISTS_GENRES,
                folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
                standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
                max_genres: DEFAULT_MAX_GENRES,
                min_genre_usage: DEFAULT_MIN_GENRE_USAGE,
                genres_filter: DEFAULT_GENRES_FILTER.to_string(),
                join_genres: DEFAULT_JOIN_GENRES.to_string(),
                cover_art_slot_count: 8,
                identifiers: crate::config::MediaIdentifiers::default(),
                enable_logged_in_features_musicbrainz:
                    DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
                enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
                metadata_selection: MetadataSelection::default(),
                auth_file: Some(auth_file),
            },
            &test_env_pairs(),
        )
        .await;

        let error = result.expect_err("auto sentinel should keep lookup/decode path active");
        assert!(
            error.to_string().contains("decoding media for fingerprinting"),
            "expected decode path failure when autodetection is active"
        );
        assert!(
            output_path.exists(),
            "ffmetadata output should still exist for workflow output-capture consistency"
        );
    }

    /// Protects ffmetadata parsing for metadata-preserving merge behavior.
    #[test]
    fn parse_ffmetadata_global_map_decodes_escaped_pairs() {
        let parsed =
            ffmetadata::parse(";FFMETADATA1\nartist=Example Artist\ncomment=hello\\=world\n")
                .expect("parse ffmetadata");

        assert_eq!(
            parsed.iter().find(|(key, _)| key == "artist").map(|(_, value)| value.as_str()),
            Some("Example Artist")
        );
        assert_eq!(
            parsed.iter().find(|(key, _)| key == "comment").map(|(_, value)| value.as_str()),
            Some("hello=world")
        );
    }

    /// Protects Picard-compatible cover-art tag projection from discovered URLs.
    #[test]
    fn insert_musicbrainz_image_tags_emits_picard_coverart_aliases() {
        let mut tags = Vec::new();
        insert_musicbrainz_image_tags(
            &mut tags,
            &[SelectedCoverArt {
                url: "https://example.test/front.jpg".to_string(),
                maintype: "front".to_string(),
                types: vec!["front".to_string(), "booklet".to_string()],
                comment: "Scanned sleeve".to_string(),
            }],
            &images::WriteImages::default(),
        );
        let get = |key: &str| {
            tags.iter().find(|(existing, _)| existing == key).map(|(_, value)| value.as_str())
        };

        assert_eq!(get("coverart_url"), Some("https://example.test/front.jpg"));
        assert_eq!(get("coverart_url_0"), Some("https://example.test/front.jpg"));
        assert_eq!(get("coverart_maintype"), Some("front"));
        assert_eq!(get("coverart_types"), Some("front; booklet"));
        assert_eq!(get("coverart_comment"), Some("Scanned sleeve"));
    }

    /// Protects cover-art quality selection so each artwork entry prefers the
    /// highest available source image over thumbnail fallbacks.
    #[test]
    fn select_highest_quality_cover_url_prefers_original_image() {
        let image = CoverArtArchiveImage {
            image: Some("https://example.test/original.jpg".to_string()),
            thumbnails: BTreeMap::from([
                ("250".to_string(), "https://example.test/250.jpg".to_string()),
                ("1200".to_string(), "https://example.test/1200.jpg".to_string()),
            ]),
            types: vec!["Front".to_string()],
            comment: None,
            approved: Some(true),
        };

        assert_eq!(
            select_highest_quality_cover_url(&image),
            Some("https://example.test/original.jpg".to_string())
        );
    }

    /// Protects no-backcompat behavior by ignoring legacy `front`/`back` bools.
    #[test]
    fn normalized_cover_art_types_ignores_legacy_bool_aliases() {
        let image: CoverArtArchiveImage = serde_json::from_value(serde_json::json!({
            "image": "https://example.test/original.jpg",
            "thumbnails": {},
            "types": [],
            "front": true,
            "back": true
        }))
        .expect("legacy bool payload should deserialize with unknown fields ignored");

        assert_eq!(normalized_cover_art_types(&image), vec!["other".to_string()]);
    }

    /// Protects Picard-compatible default embedding policy by selecting only the
    /// first front image when multiple cover-art entries are available.
    #[test]
    fn select_cover_art_for_tag_embedding_prefers_first_front_image() {
        let entries = vec![
            SelectedCoverArt {
                url: "https://example.test/back.jpg".to_string(),
                maintype: "back".to_string(),
                types: vec!["back".to_string()],
                comment: String::new(),
            },
            SelectedCoverArt {
                url: "https://example.test/front-a.jpg".to_string(),
                maintype: "front".to_string(),
                types: vec!["front".to_string(), "booklet".to_string()],
                comment: String::new(),
            },
            SelectedCoverArt {
                url: "https://example.test/front-b.jpg".to_string(),
                maintype: "front".to_string(),
                types: vec!["front".to_string()],
                comment: String::new(),
            },
        ];

        let selected = select_cover_art_for_tag_embedding(&entries, true);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].url, "https://example.test/front-a.jpg");
    }

    /// Keeps the Picard-compatible default embedding policy: non-front
    /// image-only payloads are not embedded when front-only mode is enabled.
    #[test]
    fn select_cover_art_for_tag_embedding_returns_empty_without_front_images() {
        let entries = vec![SelectedCoverArt {
            url: "https://example.test/back.jpg".to_string(),
            maintype: "back".to_string(),
            types: vec!["back".to_string()],
            comment: String::new(),
        }];

        let selected = select_cover_art_for_tag_embedding(&entries, true);
        assert_eq!(
            selected.len(),
            0,
            "front-only embedding selects nothing when no entry is a front cover"
        );
    }

    /// Protects explicit override behavior by allowing all selected images when
    /// front-only embedding mode is disabled.
    #[test]
    fn select_cover_art_for_tag_embedding_keeps_all_images_when_disabled() {
        let entries = vec![
            SelectedCoverArt {
                url: "https://example.test/back.jpg".to_string(),
                maintype: "back".to_string(),
                types: vec!["back".to_string()],
                comment: String::new(),
            },
            SelectedCoverArt {
                url: "https://example.test/front.jpg".to_string(),
                maintype: "front".to_string(),
                types: vec!["front".to_string()],
                comment: String::new(),
            },
        ];

        let selected = select_cover_art_for_tag_embedding(&entries, false);
        assert_eq!(selected, entries);
    }

    /// Protects deterministic cover-art slot fanout by requiring empty
    /// placeholder members for unused slots.
    #[tokio::test]
    async fn persist_cover_art_slot_artifacts_writes_empty_members_for_unused_slots() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let output_path = root.path().join("metadata").join("output.ffmeta");
        let cache = MediaTaggerNetworkCache::new(None, CacheExpiryPolicy::from_seconds(0), false)
            .await
            .expect("cache");

        persist_cover_art_slot_artifacts(
            &output_path,
            &[],
            3,
            &cache,
            tokio::time::Instant::now() + COVER_ART_PHASE_BUDGET,
        )
        .await
        .expect("empty slot artifact write should succeed");

        let output_dir = root.path().join("coverart");
        for slot_index in 1..=3 {
            let image_path = output_dir.join(cover_art_slot_image_member_name(slot_index));
            let flag_path = output_dir.join(cover_art_slot_flag_member_name(slot_index));

            let image_bytes = std::fs::read(&image_path).expect("read image slot");
            let flag_bytes = std::fs::read(&flag_path).expect("read flag slot");
            assert!(image_bytes.is_empty(), "unused image slot should be empty bytes");
            assert!(flag_bytes.is_empty(), "unused flag slot should be empty bytes");
        }
    }

    /// Protects strict Picard mapping by preventing flattened source keys from
    /// leaking into generated ffmetadata output.
    #[test]
    fn insert_extended_picard_tags_does_not_emit_flattened_source_keys() {
        let mut tags = BTreeMap::new();
        let recording_flattened = BTreeMap::from([(
            "musicbrainz_recording_artist_credit_0_artist_sort_name".to_string(),
            "Recording Artist Sort".to_string(),
        )]);
        let release_flattened = BTreeMap::from([(
            "musicbrainz_release_artist_credit_0_artist_sort_name".to_string(),
            "Album Artist Sort".to_string(),
        )]);

        insert_extended_picard_tags(
            &mut tags,
            &tags::WriteTags::default(),
            &recording_flattened,
            &release_flattened,
        );

        assert_eq!(tags.get("artistsort"), Some(&"Recording Artist Sort".to_string()));
        assert_eq!(tags.get("albumartistsort"), Some(&"Album Artist Sort".to_string()));
        assert!(!tags.contains_key("musicbrainz_recording_artist_credit_0_artist_sort_name"));
        assert!(!tags.contains_key("musicbrainz_release_artist_credit_0_artist_sort_name"));
    }

    /// Protects cache policy semantics where negative expiry means
    /// "never expire" and non-negative values enforce age checks.
    #[test]
    fn cache_expiry_policy_handles_negative_never_expire() {
        let never_expire = CacheExpiryPolicy::from_seconds(-1);
        assert!(never_expire.is_fresh(1, 10_000_000));

        let one_second = CacheExpiryPolicy::from_seconds(1);
        assert!(one_second.is_fresh(99, 100));
        assert!(!one_second.is_fresh(98, 100));
    }

    /// Protects D14 gate deferral: preparing the lazy lookup must not run the
    /// AcoustID gate, so a non-AcoustID rung can still resolve a Required field.
    #[tokio::test]
    async fn prepare_acoustid_lookup_defers_gate_until_lookup_runs() {
        let cache = MediaTaggerNetworkCache::new(None, CacheExpiryPolicy::from_seconds(60), false)
            .await
            .expect("cache");
        let identifiers = crate::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                crate::config::IdentifierIntent::Infer,
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(
                crate::config::IdentifierIntent::Required,
            ),
            ..crate::config::MediaIdentifiers::default()
        };

        let lookup = prepare_acoustid_lookup(
            &identifiers,
            "http://127.0.0.1:9",
            false,
            None,
            None,
            &[],
            &cache,
        )
        .expect("a required field must arm the lazy lookup without running the gate");

        let error = lookup
            .lookup_acoustid()
            .await
            .expect_err("the gate must fail only when the lookup actually runs");
        assert!(
            error.to_string().contains("logged-in features for AcoustID are disabled"),
            "expected the deferred gate failure, got: {error:#}"
        );
    }

    /// Protects media-tagger JSON cache persistence so the raw archive
    /// response is reused after transient upstream failures.
    #[tokio::test]
    async fn media_tagger_http_cache_round_trips_cover_entries() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let cache = MediaTaggerNetworkCache::new(
            Some(root.path().join("media-tagger")),
            CacheExpiryPolicy::from_seconds(60),
            true,
        )
        .await
        .expect("cache");

        let response: CoverArtArchiveResponse = serde_json::from_str(
            r#"{"images":[{"image":"https://example.test/front.jpg","thumbnails":{},"types":["front"],"comment":"cover","approved":true}]}"#,
        )
        .expect("raw archive response");
        cache
            .write_cover_art_entries("https://coverartarchive.org/release/demo", &response)
            .await
            .expect("write cached entries");

        let loaded = cache
            .read_cover_art_entries("https://coverartarchive.org/release/demo")
            .await
            .expect("read cached entries");
        assert!(loaded.is_fresh);
        assert_eq!(loaded.payload, response);

        assert!(root.path().join("media-tagger").join("store").exists());
        assert!(root.path().join("media-tagger").join("index.json").exists());
        assert!(!root.path().join("media-tagger").join("store").join("media-tagger").exists());
    }

    /// Protects metadata-cache persistence so MusicBrainz payload rows share
    /// the same CAS-backed expiry plumbing as cover-art cache rows.
    #[tokio::test]
    async fn media_tagger_http_cache_round_trips_musicbrainz_metadata_rows() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let cache = MediaTaggerNetworkCache::new(
            Some(root.path().join("cache-store")),
            CacheExpiryPolicy::from_seconds(60),
            true,
        )
        .await
        .expect("cache");
        let shape = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),

            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let cache_key = shape.cache_key("recording-demo", Some("release-demo")).expect("shape key");
        let payload = serde_json::json!({
            "recording": {
                "id": "recording-demo",
                "title": "Demo Recording"
            },
            "release": {
                "id": "release-demo",
                "title": "Demo Release"
            }
        });

        cache
            .write_json_payload("musicbrainz-payloads", &cache_key, &payload)
            .await
            .expect("write cached metadata payload");

        let loaded = cache
            .read_json_payload::<serde_json::Value>("musicbrainz-payloads", &cache_key)
            .await
            .expect("read cached metadata payload");
        assert!(loaded.is_fresh);
        assert_eq!(loaded.payload, payload);
    }

    /// Protects payload-only runtime path handling by preserving a configured
    /// managed ffmpeg payload path as-is.
    #[test]
    fn resolve_ffmpeg_executable_from_configured_path_preserves_payload_path() {
        let input = "/tmp/demo/.mediapm/tools/mediapm.tools.ffmpeg+demo@v1/macos/ffmpeg";

        assert_eq!(resolve_ffmpeg_executable_from_configured_path(Some(input)), input);
    }

    /// Protects executable resolution by preserving configured payload paths even
    /// when the target file has not been materialized yet.
    #[test]
    fn resolve_ffmpeg_executable_from_configured_path_preserves_missing_payload_path() {
        let payload_path =
            "/tmp/demo/.mediapm/tools/mediapm.tools.ffmpeg+demo@v1/payload/macos/ffmpeg";

        assert_eq!(
            resolve_ffmpeg_executable_from_configured_path(Some(payload_path)),
            payload_path
        );
    }

    #[test]
    fn parse_ffprobe_duration_ms_rounds_seconds() {
        assert_eq!(parse_ffprobe_duration_ms("12.3456"), Some(12_346));
        assert_eq!(parse_ffprobe_duration_ms("0"), Some(0));
        assert_eq!(parse_ffprobe_duration_ms("bad"), None);
        assert_eq!(parse_ffprobe_duration_ms("-1"), None);
    }

    #[test]
    fn resolve_ffprobe_executable_prefers_sibling_ffprobe() {
        let tmp = mediapm_utils::temp::output_dir().expect("tempdir");
        let ffmpeg = tmp.path().join("ffmpeg");
        let ffprobe = tmp.path().join("ffprobe");
        std::fs::write(&ffmpeg, b"").expect("ffmpeg");
        std::fs::write(&ffprobe, b"").expect("ffprobe");
        let resolved =
            resolve_ffprobe_executable_from_ffmpeg_executable(ffmpeg.to_string_lossy().as_ref());
        assert_eq!(resolved, ffprobe.to_string_lossy());
    }

    #[test]
    fn parse_slash_separated_u32_pair_accepts_track_formats() {
        assert_eq!(parse_slash_separated_u32_pair("7/12"), (Some(7), Some(12)));
        assert_eq!(parse_slash_separated_u32_pair("7 of 12"), (Some(7), Some(12)));
        assert_eq!(parse_slash_separated_u32_pair("07"), (Some(7), None));
        assert_eq!(parse_slash_separated_u32_pair("0/12"), (None, Some(12)));
        assert_eq!(parse_slash_separated_u32_pair(""), (None, None));
    }

    #[test]
    fn populate_media_facts_reads_track_total_for_discid_disambiguation() {
        let entries = vec![
            ("track".to_string(), "3/12".to_string()),
            ("disc".to_string(), "1/2".to_string()),
        ];
        let mut facts = resolve::MediaFacts::default();
        populate_media_facts_from_ffmetadata_map(&entries, &mut facts);
        assert_eq!(facts.track_number, Some(3));
        assert_eq!(facts.track_count, Some(12));
        assert_eq!(facts.disc_number, Some(1));
    }

    #[test]
    fn populate_media_facts_reads_tracktotal_tag() {
        let entries = vec![("TRACKTOTAL".to_string(), "10".to_string())];
        let mut facts = resolve::MediaFacts::default();
        populate_media_facts_from_ffmetadata_map(&entries, &mut facts);
        assert_eq!(facts.track_count, Some(10));
    }

    /// I21: `track_count` must be covered at the probe layer, not only at the
    /// FFmetadata parsing layer. This exercises `probe_media_facts`, the path
    /// the tagger uses, against a real ffmpeg-produced media file.
    #[tokio::test]
    async fn probe_media_facts_reads_track_count_from_ffprobe_backed_probe() {
        let tmp = mediapm_utils::temp::output_dir().expect("tempdir");
        let media_path = tmp.path().join("track-count.mka");
        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let status = fixture_generator::ffmpeg_command(&env_pairs)
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=44100:cl=mono",
                "-t",
                "0.1",
                "-metadata",
                "track=3/12",
                "-c:a",
                "flac",
            ])
            .arg(&media_path)
            .status()
            .expect("ffmpeg available for probe-layer track_count test");
        assert!(status.success(), "ffmpeg must create the probe fixture");

        let facts = super::probe_media_facts(Some(&media_path), &test_env_pairs()).await;
        assert_eq!(
            facts.track_count,
            Some(12),
            "probe layer must expose track_count from the media the tagger probes"
        );
        assert_eq!(
            facts.track_number,
            Some(3),
            "probe layer must expose track_number alongside track_count"
        );
    }
}

use self::acoustid::{decode_and_fingerprint_audio, lookup_acoustid_match};
use self::cover_art::{
    COVER_ART_PHASE_BUDGET, CacheExpiryPolicy, MediaTaggerNetworkCache,
    collect_musicbrainz_cover_art, insert_musicbrainz_image_tags, persist_cover_art_slot_artifacts,
    select_cover_art_for_tag_embedding,
};
use self::gate::{AuthState, GateLabels, GateOutcome, Need, resolve_gate};
/// How many attempts one recording+release pair fetch makes.
///
/// Re-exported because the bound is part of the step's contract: a test asserts
/// the request count a persistent `502` costs, and that count is this number.
pub use self::musicbrainz::MUSICBRAINZ_FETCH_ATTEMPTS;
use self::musicbrainz::{
    GenreConfig, MUSICBRAINZ_FETCH_DEADLINE, MusicBrainzFetchShape, build_ffmetadata_map,
    fetch_musicbrainz_payloads,
};
use self::util::{
    ensure_ffmetadata_entry_count_within_limit, merge_ffmetadata_maps, resolve_ffmpeg_executable,
    write_ffmetadata_document, write_tag_payload_document,
};
use crate::builtins::media_tag_edit::ffmetadata;

/// Canonical `AcoustID` lookup endpoint owned by the always-compiled auth module.
pub use crate::auth::acoustid::DEFAULT_ACOUSTID_ENDPOINT;

/// Default MusicBrainz API endpoint; its host\[:port\] selects the fetch domain.
pub const DEFAULT_MUSICBRAINZ_ENDPOINT: &str = "https://musicbrainz.org/ws/2";
/// Default Cover Art Archive endpoint; scheme and host are both honored.
pub const DEFAULT_CAA_ENDPOINT: &str = "https://coverartarchive.org";

/// Target sample rate used for deterministic fingerprint extraction.
const FINGERPRINT_SAMPLE_RATE: u32 = 44_100;
/// Target channel count used for deterministic fingerprint extraction.
const FINGERPRINT_CHANNELS: u16 = 2;
/// Executable name used for decode/export metadata operations.
const FFMPEG_EXECUTABLE: &str = "ffmpeg";
/// Optional env-var override for ffmpeg executable used by internal tagger.
pub const MEDIA_TAGGER_FFMPEG_BIN_ENV: &str = "MEDIAPM_MEDIA_TAGGER_FFMPEG_BIN";
/// Maximum metadata entries emitted to `FFmetadata` output: the same document
/// bound as [`ffmetadata::MAX_FFMETADATA_ENTRIES`], enforced at the tagger boundary.
pub(super) const MAX_FLATTENED_METADATA_ENTRIES: usize = ffmetadata::MAX_FFMETADATA_ENTRIES;
/// Maximum flattened metadata value length to avoid runaway tags.
const MAX_FLATTENED_VALUE_LEN: usize = 4_096;
/// Default number of cover-art attachment slots prepared per invocation.
///
/// 64 matches the ffmpeg slot defaults so a release with many scans does not
/// hit an artificial cap. A document that omits `cover_art_slot_count` now
/// means 64; the hard failure when selected entries exceed the slot count
/// remains (see `persist_cover_art_slot_artifacts`).
pub const DEFAULT_COVER_ART_SLOT_COUNT: usize = 64;
/// Managed default for the private tagger cache.
///
/// `true` keeps the on-disk cache enabled so repeated runs reuse AcoustID,
/// MusicBrainz, and cover-art responses. `false` skips the store entirely and
/// is the supported escape when a second instance would contend on the lock.
pub const DEFAULT_USE_CACHE: bool = true;

/// Managed default for embedding image payloads into output tags.
///
/// Picard default: `save_images_to_tags = true`.
pub const DEFAULT_SAVE_IMAGES_TO_TAGS: bool = true;
/// Managed default for written tag selection.
/// Default is "all" (write every tag). Use "all,-tagname" to exclude, or "tag1,tag2" for only those.
pub const DEFAULT_WRITE_TAGS: &str = "all";
/// Managed default for Picard-compatible embedding subset selection.
///
/// Picard default: `embed_only_one_front_image = true`.
/// mediapm intentionally defaults to `false` (D17) so all selected CAA image
/// kinds can be embedded when image embedding is enabled.
pub const DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE: bool = false;
/// Managed default cover-art provider selector list.
///
/// This mirrors Picard's default provider order:
/// `Cover Art Archive`, `Allowed Cover Art URLs`,
/// `Cover Art Archive: Release Group`.
pub const DEFAULT_CA_PROVIDERS: &str = "caa_release,url_relationships,caa_release_group";
/// Managed default `write_images` selection expression.
///
/// Default is `all` (all 18 CAA image types, no exclusions).
pub const DEFAULT_WRITE_IMAGES: &str = "all";
/// Managed default CAA image-size selector.
///
/// Picard default is typically thumbnail-sized requests; mediapm intentionally
/// defaults to `full` for maximum-quality source retention.
pub const DEFAULT_CAA_IMAGE_SIZE: &str = "full";
/// Managed default CAA approval filter.
///
/// Picard default: `caa_approved_only = false`.
pub const DEFAULT_CAA_APPROVED_ONLY: bool = false;
/// Managed default for preserving images and attachments already present in the
/// source media.
///
/// This flag is independent from global tag and stream-tag preservation.
pub const DEFAULT_PRESERVE_EXISTING_IMAGES: bool = true;
/// Retired default for the old `preserve_existing_tags` option.
///
/// Use `delete_tags` instead (`all` removes every global tag). Kept only so
/// existing callers compile; new code must use `DeleteTags`.
pub const DEFAULT_PRESERVE_EXISTING_TAGS: bool = true;
/// Retired default for the old `preserve_existing_stream_tags` option.
///
/// Use `delete_stream_tags` instead (`all` removes every per-track block). Kept
/// only so existing callers compile; new code must use `DeleteStreamTags`.
pub const DEFAULT_PRESERVE_EXISTING_STREAM_TAGS: bool = true;
/// Managed default policy for writing tags to output media.
pub const DEFAULT_ENABLE_TAG_SAVING: bool = true;
/// Managed default for emitting rating tags.
pub const DEFAULT_ENABLE_RATINGS: bool = true;
/// Managed default release-relationship lookup toggle.
///
/// Picard default: `release_ars = true`.
pub const DEFAULT_RELEASE_ARS: bool = true;
/// Managed default for track-level relationship lookups.
///
/// Picard default: `track_ars = false`. mediapm defaults to `true` to keep
/// per-track relationship data (D15).
pub const DEFAULT_TRACK_ARS: bool = true;
/// Default media-tagger HTTP cache expiry budget in seconds (one day).
pub const DEFAULT_CACHE_EXPIRY_SECONDS: i64 = 24 * 60 * 60;
/// Managed default for allowing MusicBrainz login-gated features.
pub const DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ: bool = true;
/// Managed default for allowing AcoustID login-gated features.
pub const DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID: bool = true;
/// Managed default for MusicBrainz genre usage.
///
/// Picard default: `use_genres = false`. mediapm defaults to `true` for
/// comprehensive metadata by default (R27; more, never drop).
pub const DEFAULT_USE_GENRES: bool = true;
/// Managed default for restricting genres to the authenticated user's genres.
///
/// Picard default: `only_my_genres = false`.
pub const DEFAULT_ONLY_MY_GENRES: bool = false;
/// Managed default for using artist genres as fallback.
///
/// Picard default: `artists_genres = false`. mediapm defaults to `true` (D15).
pub const DEFAULT_ARTISTS_GENRES: bool = true;
/// Managed default for keeping the artist-genre fallback on release-less
/// recordings.
///
/// Picard only falls back for album tracks (`track.py`
/// `_merge_folksonomy_tags`: `elif self.album:`), so it never reads a
/// standalone recording's artist genres. mediapm defaults to `true` to store
/// more; set `standalone_artist_genres = false` for Picard-exact behavior.
pub const DEFAULT_STANDALONE_ARTIST_GENRES: bool = true;
/// Managed default for using folksonomy tags as genre source.
///
/// Picard default: `folksonomy_tags = false`. mediapm defaults to `true` (D15).
pub const DEFAULT_FOLKSONOMY_TAGS: bool = true;
/// Managed default maximum number of genre tags.
///
/// Picard default is `5`; mediapm defaults to `100` (Picard's max bound, D16)
/// to store more comprehensive data.
pub const DEFAULT_MAX_GENRES: usize = 100;
/// Managed default minimum genre usage percentage.
///
/// Picard default is `90`; mediapm defaults to `0` (D16) to store more
/// comprehensive data.
pub const DEFAULT_MIN_GENRE_USAGE: u8 = 0;
/// Managed default genre filter list.
///
/// Picard default filters out seen/live/favorites/fixme/owned.
pub const DEFAULT_GENRES_FILTER: &str = "-seen live\n-favorites\n-fixme\n-owned";
/// Managed default genre join separator.
///
/// Picard default is an empty string, producing multi-value genre tags.
pub const DEFAULT_JOIN_GENRES: &str = "";
/// Cache-index format marker for media-tagger JSON metadata rows.
const MEDIA_TAGGER_NETWORK_CACHE_INDEX_VERSION: u32 = 1;
/// Default media-tagger metadata index file name under cache root.
const MEDIA_TAGGER_NETWORK_CACHE_INDEX_FILE_NAME: &str = "index.json";
/// Retry count for transient media-tagger HTTP request failures.
const MEDIA_TAGGER_HTTP_RETRY_ATTEMPTS: usize = 3;
/// Initial retry backoff for transient media-tagger HTTP request failures.
const MEDIA_TAGGER_HTTP_RETRY_BASE_DELAY_MILLIS: u64 = 250;

/// Returns deterministic sandbox-artifact file name for one cover-art slot payload.
#[must_use]
pub(crate) fn cover_art_slot_image_member_name(slot_index: usize) -> String {
    format!("coverart-slot-{slot_index}.bin")
}

/// Returns deterministic sandbox-artifact file name for one cover-art slot flag.
#[must_use]
pub(crate) fn cover_art_slot_flag_member_name(slot_index: usize) -> String {
    format!("coverart-slot-{slot_index}.flag")
}

/// Login-gated MusicBrainz metadata fields the tagger may include.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "the four independent user-metadata include flags map directly to the plan's per-field selection contract"
)]
pub struct MetadataSelection {
    /// Include user-specific genres from MusicBrainz.
    pub include_user_genres: bool,
    /// Include user-specific ratings from MusicBrainz.
    pub include_user_ratings: bool,
    /// Include user-specific collections from MusicBrainz.
    pub include_user_collections: bool,
    /// Include user-specific tags from MusicBrainz.
    pub include_user_tags: bool,
}

impl Default for MetadataSelection {
    fn default() -> Self {
        Self {
            include_user_genres: true,
            include_user_ratings: true,
            include_user_collections: true,
            include_user_tags: true,
        }
    }
}

/// Runtime options for one internal media-tagger invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "media-tagger CLI/runtime contracts intentionally expose explicit independent toggles"
)]
pub struct InternalMediaTaggerOptions {
    /// Optional input media path to inspect and tag.
    ///
    /// This is required only for fingerprint-based autodetection paths.
    pub input_path: Option<PathBuf>,
    /// Output `FFmetadata` path generated by this metadata-fetch stage.
    pub output_path: PathBuf,
    /// AcoustID lookup endpoint.
    pub acoustid_endpoint: String,
    /// MusicBrainz API endpoint whose host\[:port\] selects the fetch domain.
    ///
    /// `musicbrainz_rs` speaks plain HTTP and appends `/ws/2` itself, so the
    /// scheme and path are ignored; a mock or mirror only needs to supply a
    /// reachable host\[:port\].
    pub musicbrainz_endpoint: String,
    /// Cover Art Archive endpoint whose scheme and host both select where
    /// image-index lookups and image downloads go.
    pub caa_endpoint: String,
    /// Optional media-tagger HTTP cache root directory.
    ///
    /// When provided, endpoint and cover-art payload responses are cached
    /// through one shared cache layout:
    /// - `<cache_dir>/store/` CAS payload objects,
    /// - `<cache_dir>/index.json` key-to-hash metadata index.
    ///
    /// This keeps media-tagger cache semantics aligned with the workspace/user
    /// managed cache model and avoids dedicated per-tool directories inside
    /// `store/`.
    pub cache_dir: Option<PathBuf>,
    /// Exported schema file used to compute the cache index `$schema` reference.
    pub cache_index_schema_file: Option<PathBuf>,
    /// Cache expiry budget in seconds.
    ///
    /// Negative values disable cache expiry and keep rows indefinitely.
    pub cache_expiry_seconds: i64,
    /// Whether to use the on-disk metadata cache.
    pub use_cache: bool,
    /// Which global tags to write (selection expression).
    pub write_tags: tags::WriteTags,
    /// Which cover-art image types to embed and emit as `coverart_*` link tags.
    pub write_images: images::WriteImages,
    /// Whether cover-art images should be embedded into saved tags.
    pub save_images_to_tags: bool,
    /// Whether embedding should keep only one front cover image.
    ///
    /// Mirrors Picard's default `embed_only_one_front_image = true` behavior:
    /// embed exactly one `front` image when present, otherwise embed none.
    pub embed_only_one_front_image: bool,
    /// Number of deterministic cover-art slots emitted for downstream apply.
    ///
    /// Managed workflow synthesis binds ffmpeg cover-image inputs to these
    /// slot files, so the internal tagger always writes all slot members:
    /// populated slots carry image bytes and "true" flags, unused slots carry
    /// empty payloads and empty flags.
    pub cover_art_slot_count: usize,
    /// Ordered provider selector list for cover-art discovery.
    pub ca_providers: String,
    /// Requested CAA image-size selector.
    pub caa_image_size: String,
    /// Whether only CAA entries approved by the CAA moderation flow should be
    /// considered.
    pub caa_approved_only: bool,
    /// Whether existing embedded images and attachments in the source media are
    /// preserved.
    pub preserve_existing_images: bool,
    /// Global tags to delete before applying the payload.
    pub delete_tags: crate::builtins::media_tag_edit::DeleteTags,
    /// Per-stream Matroska tags/blocks to delete before applying the payload.
    pub delete_stream_tags: crate::builtins::media_tag_edit::DeleteStreamTags,
    /// Whether metadata/tag writing is enabled for this invocation.
    pub enable_tag_saving: bool,
    /// Whether rating tags should be emitted.
    pub enable_ratings: bool,
    /// Whether release relationships should be considered by provider logic
    /// that depends on relationship metadata.
    pub release_ars: bool,
    /// Whether track-level relationship metadata should be requested.
    pub track_ars: bool,
    /// Whether genre tags should be written.
    pub use_genres: bool,
    /// Whether to only use the authenticated user's own genres/tags.
    pub only_my_genres: bool,
    /// Whether artist genres are used as a fallback when track, album, and
    /// release-group genre sources are empty.
    pub artists_genres: bool,
    /// Whether a recording with no release keeps the track-artist genre
    /// fallback; `false` matches Picard, which only falls back for album tracks.
    pub standalone_artist_genres: bool,
    /// Whether folksonomy tags are used as the merged genre source.
    pub folksonomy_tags: bool,
    /// Maximum number of genre tags to emit.
    pub max_genres: usize,
    /// Minimum genre usage percentage relative to top genre.
    pub min_genre_usage: u8,
    /// Newline-delimited genre filter patterns.
    pub genres_filter: String,
    /// Separator used to join genre values; empty means multi-value.
    pub join_genres: String,
    /// Explicit identifiers / identifier intents for MusicBrainz resolution.
    pub identifiers: crate::config::MediaIdentifiers,
    /// Whether the run may depend on a MusicBrainz login for user-data fields.
    pub enable_logged_in_features_musicbrainz: bool,
    /// Whether the run may depend on an AcoustID API key for identification.
    pub enable_logged_in_features_acoustid: bool,
    /// Which login-gated MusicBrainz metadata fields to include.
    pub metadata_selection: MetadataSelection,
    /// Unified auth file holding the `MusicBrainz` token.
    ///
    /// When `None`, login-gated MusicBrainz features that require an auth file
    /// cannot resolve login state.
    pub auth_file: Option<PathBuf>,
}

/// Emits a mediapm progress frame to stdout only when stdout is not a terminal
/// (R45). Conductor drains strip these frames; standalone terminal runs see nothing.
fn emit_progress_frame(phase: &str) {
    use std::io::IsTerminal as _;
    if std::io::stdout().is_terminal() {
        return;
    }
    let json = format!(r#"{{"tool":"media-tagger","phase":"{phase}"}}"#);
    println!("{}", mediapm_utils::progress::frame_progress_json(&json));
}

/// Executes one full internal tagging pipeline.
///
/// # Errors
///
/// Returns an error when metadata identification or fetching fails,
/// when fallback metadata output cannot be written, or when upstream tool/API
/// calls fail in a way that prevents deterministic output generation.
pub async fn run_internal_media_tagger(
    options: InternalMediaTaggerOptions,
    env_pairs: &[(String, String)],
) -> anyhow::Result<()> {
    if let Some(input_path) = options.input_path.as_ref()
        && !input_path.exists()
    {
        bail!("input media path '{}' does not exist", input_path.display());
    }

    emit_progress_frame("start");
    let output_path = options.output_path.clone();
    let fallback_input = options.input_path.clone();
    match run_internal_media_tagger_impl(options, env_pairs).await {
        Ok(()) => {
            emit_progress_frame("done");
            Ok(())
        }
        Err(error) => {
            let fallback_map = fallback_ffmetadata_map(fallback_input.as_deref(), env_pairs).await;
            let payload_path = output_path.with_file_name("output.tags.json");
            if let Err(write_error) = write_ffmetadata_document(&output_path, &fallback_map) {
                return Err(error.context(format!(
                    "failed to persist fallback ffmetadata output '{}' after tagging error: {write_error}",
                    output_path.display()
                )));
            }
            if let Err(write_error) = write_tag_payload_document(&payload_path, &fallback_map) {
                return Err(error.context(format!(
                    "failed to persist fallback tag-payload output '{}' after tagging error: {write_error}",
                    payload_path.display()
                )));
            }

            Err(error)
        }
    }
}

/// Executes one full internal tagging pipeline without fallback-output handling.
#[expect(
    clippy::too_many_lines,
    reason = "this item intentionally keeps end-to-end tagging flow explicit for maintainability"
)]
async fn run_internal_media_tagger_impl(
    options: InternalMediaTaggerOptions,
    env_pairs: &[(String, String)],
) -> anyhow::Result<()> {
    let resolved_input = options
        .input_path
        .as_ref()
        .map(|input_path| input_path.canonicalize().unwrap_or_else(|_| input_path.clone()));
    let media_tagger_cache = MediaTaggerNetworkCache::new_with_schema_file(
        options.cache_dir.clone(),
        CacheExpiryPolicy::from_seconds(options.cache_expiry_seconds),
        options.use_cache,
        options.cache_index_schema_file.clone(),
    )
    .await
    .with_context(|| {
        format!(
            "opening media-tagger cache under '{}'",
            options.cache_dir.as_deref().unwrap_or(Path::new("<disabled cache>")).display()
        )
    })?;
    if options.use_cache {
        media_tagger_cache.evict_expired().await.with_context(|| {
            format!(
                "evicting expired media-tagger cache rows under '{}'",
                options.cache_dir.as_deref().unwrap_or(Path::new("<disabled cache>")).display()
            )
        })?;
    }
    if !options.enable_tag_saving {
        let fallback_map = if options.delete_tags.all {
            Vec::new()
        } else {
            let mut map = fallback_ffmetadata_map(resolved_input.as_deref(), env_pairs).await;
            if !options.delete_tags.is_empty() {
                map.retain(|(name, _)| !options.delete_tags.matches(name));
            }
            map
        };

        persist_cover_art_slot_artifacts(
            &options.output_path,
            &[],
            options.cover_art_slot_count,
            &media_tagger_cache,
            tokio::time::Instant::now() + COVER_ART_PHASE_BUDGET,
        )
        .await
        .context("writing media-tagger cover-art slot artifacts")?;
        let payload_path = options.output_path.with_file_name("output.tags.json");
        write_ffmetadata_document(&options.output_path, &fallback_map)?;
        write_tag_payload_document(&payload_path, &fallback_map)?;
        return Ok(());
    }

    let all_identifiers_none = options.identifiers.musicbrainz_recording_id_effective().is_none()
        && options.identifiers.musicbrainz_release_id_effective().is_none()
        && options.identifiers.musicbrainz_release_group_id_effective().is_none()
        && options.identifiers.musicbrainz_track_id_effective().is_none()
        && options.identifiers.isrc_effective().is_none()
        && options.identifiers.discid_effective().is_none()
        && options.identifiers.iswc_effective().is_none();
    if all_identifiers_none {
        // D14: none everywhere resolves without MusicBrainz and without an
        // acoustid key. Preserve existing local tags unless deletion is asked.
        let fallback_map = if options.delete_tags.all {
            Vec::new()
        } else {
            let mut map = fallback_ffmetadata_map(resolved_input.as_deref(), env_pairs).await;
            if !options.delete_tags.is_empty() {
                map.retain(|(name, _)| !options.delete_tags.matches(name));
            }
            map
        };
        persist_cover_art_slot_artifacts(
            &options.output_path,
            &[],
            options.cover_art_slot_count,
            &media_tagger_cache,
            tokio::time::Instant::now() + COVER_ART_PHASE_BUDGET,
        )
        .await
        .context("writing media-tagger cover-art slot artifacts")?;
        let payload_path = options.output_path.with_file_name("output.tags.json");
        write_ffmetadata_document(&options.output_path, &fallback_map)?;
        write_tag_payload_document(&payload_path, &fallback_map)?;
        return Ok(());
    }

    // Resolution only needs identity fields; user-data is requested later under
    // the gated MusicBrainz-login path.
    let mb_fetch_shape = MusicBrainzFetchShape {
        include_extended_tags: options.write_tags.needs_extended_fetch(),
        release_ars: options.release_ars,
        track_ars: options.track_ars,
        endpoint: options.musicbrainz_endpoint.clone(),
        include_user_genres: false,
        include_user_ratings: false,
        include_user_collections: false,
        include_user_tags: false,
        use_genres: options.use_genres,
        only_my_genres: options.only_my_genres,
        include_cover_art_archive: false,
        include_work_details: false,
    };

    let acoustid_lookup = prepare_acoustid_lookup(
        &options.identifiers,
        &options.acoustid_endpoint,
        options.enable_logged_in_features_acoustid,
        options.auth_file.as_deref(),
        resolved_input.as_deref(),
        env_pairs,
        &media_tagger_cache,
    );

    let media_facts = probe_media_facts(resolved_input.as_deref(), env_pairs).await;

    let fetch = RuntimeResolutionFetch {
        shape: mb_fetch_shape.clone(),
        bearer_token: None,
        acoustid_hint: tokio::sync::OnceCell::new(),
        acoustid_lookup: std::sync::Mutex::new(acoustid_lookup),
    };

    let resolution = resolve::resolve_identity(&options.identifiers, &media_facts, &fetch)
        .await
        .map_err(|error| {
            // Preserve specific top-level messages that existing callers/tests
            // match on (decode/acoustid failures were previously top-level before
            // lazy acoustid resolution moved them inside resolve_identity).
            let msg = format!("{error:#}");
            if msg.contains("decoding media for fingerprinting")
                || msg.contains("AcoustID identification is required")
                || msg.contains("resolving recording identity through AcoustID endpoint")
            {
                error
            } else {
                error.context("resolving MusicBrainz identity")
            }
        })?;

    for diagnostic in &resolution.diagnostics {
        if diagnostic.is_warn() {
            tracing::warn!(target: "mediapm::media_tagger", "{}", diagnostic.message());
        } else {
            tracing::info!(target: "mediapm::media_tagger", "{}", diagnostic.message());
        }
    }

    let _resolved_release_group = resolution.release_group.as_ref().map(|rg| rg.id.as_str());
    let _resolved_track = resolution.track.as_ref().map(|track| track.track_mbid.as_str());
    let recording_mbid = resolution.recording.id.clone();

    let mb_labels = GateLabels {
        service: "MusicBrainz",
        disabled_flag: "--enable-logged-in-features-musicbrainz",
        missing_login_hint: "no MusicBrainz login is available (run 'mediapm auth login musicbrainz')",
    };
    let want_user_genres = options.metadata_selection.include_user_genres
        || (options.use_genres && options.only_my_genres);
    let want_user_tags = options.metadata_selection.include_user_tags
        || (options.use_genres && options.only_my_genres);
    let wanted_user_fields = [
        ("user-genres", want_user_genres),
        ("user-ratings", options.metadata_selection.include_user_ratings),
        ("user-collections", options.metadata_selection.include_user_collections),
        ("user-tags", want_user_tags),
    ];
    let any_wanted_user_field = wanted_user_fields.iter().any(|(_, wanted)| *wanted);
    let mut mb_token: Option<String> = None;
    let mut mb_auth_state: Option<AuthState> = None;
    let mut mb_auth_error: Option<String> = None;
    if any_wanted_user_field && options.enable_logged_in_features_musicbrainz {
        if let Some(auth_file) = options.auth_file.as_deref() {
            match crate::auth::musicbrainz::ensure_access_token(auth_file).await {
                Ok(token) => {
                    mb_token = Some(token);
                    mb_auth_state = Some(AuthState::LoggedIn);
                }
                Err(err) => {
                    mb_auth_error = Some(err.to_string());
                    mb_auth_state = Some(AuthState::LoggedOut);
                }
            }
        } else {
            mb_auth_state = Some(AuthState::LoggedOut);
        }
    }
    let mut include_user_genres = false;
    let mut include_user_ratings = false;
    let mut include_user_collections = false;
    let mut include_user_tags = false;
    for (field, wanted) in wanted_user_fields {
        let need = if wanted { Need::Optional(field) } else { Need::None };
        let outcome =
            resolve_gate(options.enable_logged_in_features_musicbrainz, need, mb_labels, || {
                mb_auth_state.unwrap_or(AuthState::LoggedOut)
            });
        match outcome {
            GateOutcome::Use => {
                if let Some(message) = mb_auth_error.as_ref() {
                    bail!("{message}");
                }
                match field {
                    "user-genres" if wanted => include_user_genres = true,
                    "user-ratings" if wanted => include_user_ratings = true,
                    "user-collections" if wanted => include_user_collections = true,
                    "user-tags" if wanted => include_user_tags = true,
                    _ => {}
                }
            }
            GateOutcome::Dropped { field, service } => {
                tracing::info!(
                    "dropped {field} because logged-in features for {service} are disabled"
                );
            }
            GateOutcome::Fail { message } => {
                if let Some(auth_error) = mb_auth_error.as_ref() {
                    bail!("{auth_error}");
                }
                bail!("{message}");
            }
        }
    }
    let bearer_token = if include_user_genres
        || include_user_ratings
        || include_user_collections
        || include_user_tags
    {
        if mb_token.is_none() {
            let auth_file = options.auth_file.as_deref().ok_or_else(|| {
                anyhow::anyhow!(
                    "MusicBrainz user-data fields are wanted but no auth file is available"
                )
            })?;
            mb_token = Some(
                crate::auth::musicbrainz::ensure_access_token(auth_file)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            );
        }
        mb_token.as_deref()
    } else {
        None
    };

    let metadata_payload = musicbrainz::MusicBrainzPayload {
        recording: resolution.recording.clone(),
        release: resolution.release.clone(),
        recording_user_data: musicbrainz::MusicBrainzUserData::default(),
        release_user_data: musicbrainz::MusicBrainzUserData::default(),
    };

    // Re-fetch with user-data includes when authenticated features are wanted.
    let metadata_payload = if bearer_token.is_some()
        || include_user_genres
        || include_user_ratings
        || include_user_collections
        || include_user_tags
    {
        fetch_musicbrainz_payloads(
            &MusicBrainzFetchShape {
                include_extended_tags: options.write_tags.needs_extended_fetch(),
                release_ars: options.release_ars,
                track_ars: options.track_ars,
                endpoint: options.musicbrainz_endpoint.clone(),
                include_user_genres,
                include_user_ratings,
                include_user_collections,
                include_user_tags,
                use_genres: options.use_genres,
                only_my_genres: options.only_my_genres,
                include_cover_art_archive: options.save_images_to_tags,
                include_work_details: options.write_tags.needs_work_fetch(),
            },
            &recording_mbid,
            resolution.release.as_ref().map(|r| r.id.as_str()),
            MUSICBRAINZ_FETCH_DEADLINE,
            &media_tagger_cache,
            bearer_token,
        )
        .await
        .with_context(|| {
            format!(
                "fetching MusicBrainz entities from '{}' for recording '{}'",
                options.musicbrainz_endpoint, recording_mbid
            )
        })?
    } else {
        metadata_payload
    };

    let mut ffmetadata_map = build_ffmetadata_map(
        &metadata_payload,
        &options.write_tags,
        options.enable_ratings,
        &GenreConfig {
            use_genres: options.use_genres,
            only_my_genres: options.only_my_genres,
            max_genres: options.max_genres,
            min_genre_usage: options.min_genre_usage,
            genres_filter: options.genres_filter.clone(),
            join_genres: options.join_genres.clone(),
            artists_genres: options.artists_genres,
            standalone_artist_genres: options.standalone_artist_genres,
            folksonomy_tags: options.folksonomy_tags,
        },
    )
    .context("building FFmetadata mapping from MusicBrainz payload")?;

    let mut selected_cover_art = Vec::new();
    let cover_art_deadline = tokio::time::Instant::now() + COVER_ART_PHASE_BUDGET;
    if options.save_images_to_tags {
        let discovered_cover_art = collect_musicbrainz_cover_art(
            &metadata_payload,
            &media_tagger_cache,
            &options.caa_endpoint,
            &options.ca_providers,
            &options.write_images,
            &options.caa_image_size,
            options.caa_approved_only,
            options.release_ars,
            cover_art_deadline,
        )
        .await
        .context("collecting MusicBrainz cover-art entries")?;
        selected_cover_art = select_cover_art_for_tag_embedding(
            &discovered_cover_art,
            options.embed_only_one_front_image,
        );
        // Order: tag deletion (Task 7) runs before writes; image/link tag emission
        // follows write_images selection so coverart_* tags match embedded types.
        insert_musicbrainz_image_tags(
            &mut ffmetadata_map,
            &selected_cover_art,
            &options.write_images,
        );
    }

    if !options.delete_tags.all
        && let Some(input_path) = resolved_input.as_deref()
    {
        let mut existing_metadata = extract_existing_ffmetadata_map(input_path, env_pairs).await?;
        if !options.delete_tags.is_empty() {
            existing_metadata.retain(|(name, _)| !options.delete_tags.matches(name));
        }
        if !existing_metadata.is_empty() {
            ffmetadata_map = merge_ffmetadata_maps(existing_metadata, ffmetadata_map);
        }
    }

    ensure_ffmetadata_entry_count_within_limit(&ffmetadata_map)?;

    if ffmetadata_map.is_empty() {
        bail!("resolved metadata payload did not produce any FFmetadata entries");
    }

    persist_cover_art_slot_artifacts(
        &options.output_path,
        &selected_cover_art,
        options.cover_art_slot_count,
        &media_tagger_cache,
        cover_art_deadline,
    )
    .await
    .context("writing media-tagger cover-art slot artifacts")?;

    let payload_path = options.output_path.with_file_name("output.tags.json");
    write_ffmetadata_document(&options.output_path, &ffmetadata_map)?;
    write_tag_payload_document(&payload_path, &ffmetadata_map)?;
    Ok(())
}

struct RuntimeResolutionFetch {
    shape: MusicBrainzFetchShape,
    /// Task 5 wires authenticated lookup/fetch paths through resolution; Task 4
    /// keeps identity resolution on the unauthenticated shape.
    bearer_token: Option<String>,
    acoustid_hint: tokio::sync::OnceCell<Option<resolve::AcoustIdHint>>,
    acoustid_lookup: std::sync::Mutex<Option<AcoustIdLazyLookup>>,
}

struct AcoustIdLazyLookup {
    endpoint: String,
    cache: MediaTaggerNetworkCache,
    resolved_input: Option<PathBuf>,
    env_pairs: Vec<(String, String)>,
    enable_logged_in_features: bool,
    auth_file: Option<PathBuf>,
    recording_identifier_is_none: bool,
    unresolved_required: Vec<&'static str>,
}

impl AcoustIdLazyLookup {
    /// Runs the AcoustID gate, fingerprinting, and lookup on demand.
    ///
    /// The gate lives here rather than in [`prepare_acoustid_lookup`] so a
    /// non-AcoustID rung (discid/isrc/iswc) can satisfy a Required field
    /// without AcoustID prerequisites ever being checked.
    async fn lookup_acoustid(&self) -> anyhow::Result<resolve::AcoustIdHint> {
        let names = self.unresolved_required.join(", ");
        if self.recording_identifier_is_none {
            bail!(
                "required identifier(s) {names} could not be resolved because AcoustID lookup is unavailable when musicbrainz_recording_id is 'none'"
            );
        }

        let acoustid_credential = std::cell::Cell::new(None::<AcoustIdCredential>);
        let acoustid_gate_outcome = resolve_gate(
            self.enable_logged_in_features,
            Need::Required("AcoustID identification"),
            GateLabels {
                service: "AcoustID",
                disabled_flag: "--enable-logged-in-features-acoustid",
                missing_login_hint: "no AcoustID login is available (run 'mediapm auth login acoustid')",
            },
            || {
                let credential = self.auth_file.as_deref().and_then(|path| {
                    match crate::auth::acoustid::credentials(path) {
                        Ok(credential) => credential,
                        Err(error) => {
                            tracing::warn!(
                                error = %error,
                                "could not read AcoustID credentials from the auth file"
                            );
                            None
                        }
                    }
                });
                let state =
                    if credential.is_some() { AuthState::LoggedIn } else { AuthState::LoggedOut };
                acoustid_credential.set(credential);
                state
            },
        );
        let acoustid_credential = match acoustid_gate_outcome {
            GateOutcome::Use => acoustid_credential
                .into_inner()
                .context("AcoustID gate returned Use but no credential was captured")?,
            GateOutcome::Dropped { .. } => {
                unreachable!("required AcoustID gate cannot produce a dropped outcome")
            }
            GateOutcome::Fail { message } => {
                bail!(
                    "required identifier(s) {names} could not be resolved because AcoustID lookup was not performed: {message}"
                );
            }
        };

        let Some(resolved_input) = self.resolved_input.as_deref() else {
            bail!(
                "required identifier(s) {names} could not be resolved because AcoustID lookup was not performed: input media is required for AcoustID autodetection"
            );
        };

        let fingerprint_payload = decode_and_fingerprint_audio(resolved_input, &self.env_pairs)
            .await
            .context("decoding media for fingerprinting")?;
        let match_result = lookup_acoustid_match(
            &self.endpoint,
            &acoustid_credential.api_key,
            &acoustid_credential.user_api_key,
            &fingerprint_payload.fingerprint,
            fingerprint_payload.duration_seconds,
            &self.cache,
        )
        .await
        .with_context(|| {
            format!("resolving recording identity through AcoustID endpoint '{}'", self.endpoint)
        })?;
        Ok(resolve::AcoustIdHint {
            recording_mbid: match_result.recording_mbid,
            release_mbid: match_result.release_mbid,
        })
    }
}

#[async_trait::async_trait]
impl resolve::ResolutionFetch for RuntimeResolutionFetch {
    async fn fetch_recording(
        &self,
        mbid: &str,
    ) -> anyhow::Result<musicbrainz_rs::entity::recording::Recording> {
        musicbrainz::fetch_recording_entity(&self.shape, mbid, self.bearer_token.as_deref()).await
    }

    async fn fetch_release(
        &self,
        mbid: &str,
    ) -> anyhow::Result<musicbrainz_rs::entity::release::Release> {
        musicbrainz::fetch_release_entity(&self.shape, mbid, self.bearer_token.as_deref()).await
    }

    async fn fetch_release_group(
        &self,
        mbid: &str,
    ) -> anyhow::Result<musicbrainz_rs::entity::release_group::ReleaseGroup> {
        musicbrainz::fetch_release_group_entity(&self.shape, mbid, self.bearer_token.as_deref())
            .await
    }

    async fn lookup_discid(
        &self,
        discid: &str,
    ) -> anyhow::Result<Vec<musicbrainz_rs::entity::release::Release>> {
        musicbrainz::lookup_discid_releases(&self.shape, discid, self.bearer_token.as_deref()).await
    }

    async fn lookup_isrc(
        &self,
        isrc: &str,
    ) -> anyhow::Result<Vec<musicbrainz_rs::entity::recording::Recording>> {
        musicbrainz::lookup_isrc_recordings(&self.shape, isrc, self.bearer_token.as_deref()).await
    }

    async fn lookup_iswc(
        &self,
        iswc: &str,
    ) -> anyhow::Result<Vec<musicbrainz_rs::entity::recording::Recording>> {
        musicbrainz::lookup_iswc_recordings(&self.shape, iswc, self.bearer_token.as_deref()).await
    }

    async fn lookup_acoustid(&self) -> anyhow::Result<resolve::AcoustIdHint> {
        let hint = self
            .acoustid_hint
            .get_or_try_init(|| async {
                let lookup = self
                    .acoustid_lookup
                    .lock()
                    .expect("acoustid lazy lookup mutex poisoned")
                    .take();
                let Some(lookup) = lookup else {
                    return Ok::<Option<resolve::AcoustIdHint>, anyhow::Error>(None);
                };
                let hint = lookup.lookup_acoustid().await?;
                Ok(Some(hint))
            })
            .await?;
        hint.clone().context("AcoustID lookup was not performed")
    }
}

fn prepare_acoustid_lookup(
    identifiers: &crate::config::MediaIdentifiers,
    acoustid_endpoint: &str,
    enable_logged_in_features_acoustid: bool,
    auth_file: Option<&Path>,
    resolved_input: Option<&Path>,
    env_pairs: &[(String, String)],
    cache: &MediaTaggerNetworkCache,
) -> Option<AcoustIdLazyLookup> {
    // D14: AcoustID runs only when at least one Required field remains
    // unresolved after non-AcoustID rungs. Infer never calls AcoustID.
    // resolve.rs is the authoritative gate; it calls lookup_acoustid() only
    // when D14 holds. We arm the lazy lookup whenever any Required field exists
    // that might still be unresolved after non-AcoustID rungs. The gate,
    // credential, and input checks run inside the lazy lookup, so a discid/isrc/
    // iswc rung can resolve the field first.
    let unresolved_required: Vec<&'static str> = [
        (
            "musicbrainz_recording_id",
            identifiers.musicbrainz_recording_id_effective().is_required()
                && identifiers.explicit_musicbrainz_recording_id().is_none(),
        ),
        (
            "musicbrainz_release_id",
            identifiers.musicbrainz_release_id_effective().is_required()
                && identifiers.explicit_musicbrainz_release_id().is_none(),
        ),
        (
            "musicbrainz_release_group_id",
            identifiers.musicbrainz_release_group_id_effective().is_required()
                && identifiers.explicit_musicbrainz_release_group_id().is_none(),
        ),
        (
            "musicbrainz_track_id",
            identifiers.musicbrainz_track_id_effective().is_required()
                && identifiers.explicit_musicbrainz_track_id().is_none(),
        ),
    ]
    .into_iter()
    .filter_map(|(name, unresolved)| unresolved.then_some(name))
    .collect();
    if unresolved_required.is_empty() {
        return None;
    }

    Some(AcoustIdLazyLookup {
        endpoint: acoustid_endpoint.to_string(),
        cache: cache.clone(),
        resolved_input: resolved_input.map(Path::to_path_buf),
        env_pairs: env_pairs.to_vec(),
        enable_logged_in_features: enable_logged_in_features_acoustid,
        auth_file: auth_file.map(Path::to_path_buf),
        recording_identifier_is_none: identifiers.musicbrainz_recording_id_effective().is_none(),
        unresolved_required,
    })
}

async fn probe_media_facts(
    input_path: Option<&Path>,
    env_pairs: &[(String, String)],
) -> resolve::MediaFacts {
    let Some(input_path) = input_path else {
        return resolve::MediaFacts::default();
    };
    let mut facts = resolve::MediaFacts::default();

    if let Ok(existing) = extract_existing_ffmetadata_map(input_path, env_pairs).await {
        populate_media_facts_from_ffmetadata_map(&existing, &mut facts);
    }

    facts.duration_ms = probe_media_duration_ms(input_path, env_pairs).await;
    facts
}

/// Populates track/disc/count facts from an extracted FFmetadata key/value map.
///
/// This is used by runtime probing and covered by unit tests so discid D14 can
/// disambiguate by media track count without requiring an external ffprobe
/// process in the test.
fn populate_media_facts_from_ffmetadata_map(
    entries: &[(String, String)],
    facts: &mut resolve::MediaFacts,
) {
    for (key, value) in entries {
        let lower = key.to_ascii_lowercase();
        if (facts.track_number.is_none() || facts.track_count.is_none())
            && (lower == "track" || lower == "tracknumber" || lower == "track_number")
        {
            let (number, total) = parse_slash_separated_u32_pair(value);
            if facts.track_number.is_none() {
                facts.track_number = number;
            }
            if facts.track_count.is_none() {
                facts.track_count = total;
            }
        }
        if facts.track_count.is_none()
            && (lower == "tracktotal" || lower == "totaltracks" || lower == "track_total")
        {
            facts.track_count = value.trim().parse::<u32>().ok().filter(|n| *n > 0);
        }
        if facts.disc_number.is_none()
            && (lower == "disc" || lower == "discnumber" || lower == "disc_number")
        {
            let (number, _total) = parse_slash_separated_u32_pair(value);
            facts.disc_number = number;
        }
    }
}

/// Probes media duration in whole milliseconds.
///
/// Uses `ffprobe` when available so D13 duration disambiguation has a real
/// signal in production. Failures are non-fatal: resolution can still proceed
/// with track/disc hints or warn on ambiguity.
async fn probe_media_duration_ms(input_path: &Path, env_pairs: &[(String, String)]) -> Option<u32> {
    let ffprobe_executable = resolve_ffprobe_executable_for_media_tagger();
    // child_env: env_pairs are already filtered through the child_env whitelist.
    let mut cmd = Command::new(&ffprobe_executable);
    cmd.env_clear();
    for (key, value) in env_pairs {
        cmd.env(key, value);
    }
    let output = cmd
        .arg("-v")
        .arg("error")
        .arg("-show_entries")
        .arg("format=duration")
        .arg("-of")
        .arg("default=noprint_wrappers=1:nokey=1")
        .arg(input_path)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    parse_ffprobe_duration_ms(text.trim())
}

fn parse_ffprobe_duration_ms(value: &str) -> Option<u32> {
    let seconds = value.trim().parse::<f64>().ok()?;
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    let millis = (seconds * 1000.0).round();
    if millis > f64::from(u32::MAX) {
        return Some(u32::MAX);
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "millis is finite, non-negative, and capped at u32::MAX"
    )]
    Some(millis as u32)
}

/// Parses `N`, `N/M`, or `N of M` numeric fields into `(number, total)`.
///
/// Used by runtime media-fact probing for track/disc fields. Totals of zero
/// are ignored because they do not provide a usable count.
fn parse_slash_separated_u32_pair(value: &str) -> (Option<u32>, Option<u32>) {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return (None, None);
    }
    let (left, right) = if let Some((l, r)) = trimmed.split_once('/') {
        (l, Some(r))
    } else if let Some((l, r)) = trimmed.split_once(" of ") {
        (l, Some(r))
    } else {
        (trimmed, None)
    };
    let number = left.trim().parse::<u32>().ok().filter(|n| *n > 0);
    let total = right.and_then(|r| r.trim().parse::<u32>().ok()).filter(|n| *n > 0);
    (number, total)
}

/// Resolves ffprobe executable for internal tagger probes.
///
/// Derived from the configured ffmpeg executable when possible so managed
/// runtime paths stay coherent; falls back to `ffprobe` on PATH.
fn resolve_ffprobe_executable_for_media_tagger() -> String {
    resolve_ffprobe_executable_from_ffmpeg_executable(&resolve_ffmpeg_executable())
}

fn resolve_ffprobe_executable_from_ffmpeg_executable(ffmpeg: &str) -> String {
    let ffmpeg_path = Path::new(ffmpeg);
    let Some(name) = ffmpeg_path.file_name().and_then(|n| n.to_str()) else {
        return "ffprobe".to_string();
    };
    let ffprobe_name = if name.eq_ignore_ascii_case("ffmpeg.exe") {
        "ffprobe.exe".to_string()
    } else if name.eq_ignore_ascii_case("ffmpeg") {
        "ffprobe".to_string()
    } else {
        return "ffprobe".to_string();
    };
    let sibling = ffmpeg_path.with_file_name(ffprobe_name);
    if sibling.is_file() {
        return sibling.to_string_lossy().into_owned();
    }
    "ffprobe".to_string()
}

/// Builds fallback FFmetadata content from existing input media metadata.
///
/// When input media is available, fallback output should preserve existing tags
/// to avoid destructive metadata clears in downstream ffmpeg apply stages. The
/// probe child runs with the same cleared, whitelisted environment as every
/// other runtime spawn.
async fn fallback_ffmetadata_map(
    input_path: Option<&Path>,
    env_pairs: &[(String, String)],
) -> Vec<(String, String)> {
    let Some(input_path) = input_path else {
        return Vec::new();
    };

    extract_existing_ffmetadata_map(input_path, env_pairs).await.unwrap_or_default()
}

/// Extracts current global metadata from one media file through ffmpeg
/// FFmetadata export and decodes it into a key/value map.
///
/// The child runs with a cleared environment: only the inherited host
/// environment pairs the caller resolved reach it.
async fn extract_existing_ffmetadata_map(
    input_path: &Path,
    env_pairs: &[(String, String)],
) -> anyhow::Result<Vec<(String, String)>> {
    let ffmpeg_executable = resolve_ffmpeg_executable();
    let mut cmd = Command::new(&ffmpeg_executable);
    // Apply the child_env whitelist: clear the ambient environment, then set
    // only the resolved host pairs.
    cmd.env_clear();
    for (key, value) in env_pairs {
        cmd.env(key, value);
    }
    let output = cmd
        .arg("-v")
        .arg("error")
        // Probe just enough for container metadata so we avoid wasting time
        // on large stream tables when the FFmetadata muxer only needs tags.
        .arg("-probesize")
        .arg("32k")
        .arg("-analyzeduration")
        .arg("0")
        .arg("-i")
        .arg(input_path)
        // Skip codec initialization: the FFmetadata muxer reads only
        // container-level tags and does not need to decode any streams.
        .arg("-vn")
        .arg("-an")
        .arg("-sn")
        .arg("-dn")
        .arg("-f")
        .arg("ffmetadata")
        .arg("-")
        .output()
        .await
        .with_context(|| {
            format!(
                "running '{ffmpeg_executable}' to extract existing metadata from '{}'",
                input_path.display()
            )
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "ffmpeg metadata extraction failed for '{}' with status {}: {stderr}",
            input_path.display(),
            output.status
        );
    }

    let text = String::from_utf8(output.stdout).with_context(|| {
        format!(
            "ffmpeg metadata extraction output for '{}' was not valid UTF-8",
            input_path.display()
        )
    })?;

    ffmetadata::parse_global_only(&text)
}

#[cfg(test)]
mod divergences {
    use super::*;

    /// (default_name, mediapm, picard, rationale) — D20 allow-list.
    /// Covers known DEFAULT_* consts that diverge from Picard 3.0.4 defaults.
    const DIVERGENCES: &[(&str, &str, &str, &str)] = &[
        ("DEFAULT_MAX_GENRES", "100", "5", "Picard ceiling; mediapm stores more genres (D16)."),
        (
            "DEFAULT_MIN_GENRE_USAGE",
            "0",
            "90",
            "Picard drops all but top genre at 90; mediapm stores more (D16).",
        ),
        (
            "DEFAULT_WRITE_TAGS",
            "all",
            "(n/a)",
            "Mediapm writes all tags by default (D17); Picard has no direct write-tags selector.",
        ),
        (
            "DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE",
            "false",
            "true",
            "Mediapm keeps every cover image (D17).",
        ),
        (
            "DEFAULT_WRITE_IMAGES",
            "all",
            "front",
            "Mediapm writes all CAA image types by default (D17/R34); Picard defaults to front.",
        ),
        ("DEFAULT_CAA_IMAGE_SIZE", "full", "500", "Mediapm keeps full resolution (D17)."),
        ("DEFAULT_ENABLE_RATINGS", "true", "false", "Mediapm stores ratings by default (D16/D17)."),
        (
            "DEFAULT_TRACK_ARS",
            "true",
            "false",
            "Mediapm requests track relations by default (D15).",
        ),
        (
            "DEFAULT_ARTISTS_GENRES",
            "true",
            "false",
            "Mediapm uses artist genre fallback by default (D15).",
        ),
        (
            "DEFAULT_STANDALONE_ARTIST_GENRES",
            "true",
            "(n/a)",
            "Mediapm keeps standalone-recording artist genres; Picard only falls back for album tracks. Intentional divergence, documented option.",
        ),
        (
            "DEFAULT_FOLKSONOMY_TAGS",
            "true",
            "false",
            "Mediapm uses folksonomy merged source by default (D15).",
        ),
        (
            "DEFAULT_USE_GENRES",
            "true",
            "false",
            "Comprehensive metadata by default (R27; more, never drop).",
        ),
    ];

    /// DEFAULT_* consts that match Picard 3.0.4 or are mediapm-internal (not a Picard option).
    const MATCHES_PICARD_OR_INTERNAL: &[(&str, &str)] = &[
        ("DEFAULT_MUSICBRAINZ_ENDPOINT", "mediapm endpoint default"),
        ("DEFAULT_CAA_ENDPOINT", "mediapm endpoint default"),
        ("DEFAULT_COVER_ART_SLOT_COUNT", "mediapm-internal slot count"),
        ("DEFAULT_SAVE_IMAGES_TO_TAGS", "matches Picard default true"),
        ("DEFAULT_CA_PROVIDERS", "mediapm provider selection"),
        ("DEFAULT_CAA_APPROVED_ONLY", "mediapm default; parity fixture may pin differently"),
        ("DEFAULT_PRESERVE_EXISTING_IMAGES", "mediapm-internal preservation"),
        ("DEFAULT_PRESERVE_EXISTING_TAGS", "mediapm-internal preservation"),
        ("DEFAULT_PRESERVE_EXISTING_STREAM_TAGS", "mediapm-internal preservation"),
        ("DEFAULT_ENABLE_TAG_SAVING", "mediapm-internal toggle"),
        ("DEFAULT_RELEASE_ARS", "matches Picard default true"),
        ("DEFAULT_CACHE_EXPIRY_SECONDS", "mediapm-internal cache policy"),
        ("DEFAULT_USE_CACHE", "mediapm-internal cache policy (R47: default on)"),
        ("DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ", "mediapm auth default"),
        ("DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID", "mediapm auth default"),
        ("DEFAULT_ONLY_MY_GENRES", "matches Picard default false"),
        ("DEFAULT_GENRES_FILTER", "matches Picard default filter list"),
        ("DEFAULT_JOIN_GENRES", "matches Picard default empty"),
    ];

    #[test]
    fn divergences_allow_list_matches_defaults() {
        let actual: std::collections::BTreeMap<&str, String> = std::collections::BTreeMap::from([
            ("DEFAULT_MAX_GENRES", DEFAULT_MAX_GENRES.to_string()),
            ("DEFAULT_MIN_GENRE_USAGE", DEFAULT_MIN_GENRE_USAGE.to_string()),
            ("DEFAULT_WRITE_TAGS", DEFAULT_WRITE_TAGS.to_string()),
            ("DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE", DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE.to_string()),
            ("DEFAULT_WRITE_IMAGES", DEFAULT_WRITE_IMAGES.to_string()),
            ("DEFAULT_CAA_IMAGE_SIZE", DEFAULT_CAA_IMAGE_SIZE.to_string()),
            ("DEFAULT_ENABLE_RATINGS", DEFAULT_ENABLE_RATINGS.to_string()),
            ("DEFAULT_TRACK_ARS", DEFAULT_TRACK_ARS.to_string()),
            ("DEFAULT_ARTISTS_GENRES", DEFAULT_ARTISTS_GENRES.to_string()),
            ("DEFAULT_STANDALONE_ARTIST_GENRES", DEFAULT_STANDALONE_ARTIST_GENRES.to_string()),
            ("DEFAULT_FOLKSONOMY_TAGS", DEFAULT_FOLKSONOMY_TAGS.to_string()),
            ("DEFAULT_USE_GENRES", DEFAULT_USE_GENRES.to_string()),
        ]);
        for (name, mediapm, _picard, reason) in DIVERGENCES {
            let value = actual.get(name).unwrap_or_else(|| panic!("missing {name}"));
            assert_eq!(value, mediapm, "{name} diverged without updating allow-list");
            assert!(!reason.trim().is_empty(), "{name} missing rationale");
        }
        assert_eq!(
            DIVERGENCES.len(),
            actual.len(),
            "divergences allow-list must cover known divergent DEFAULT_* consts"
        );
    }

    fn scan_default_const_names(source: &str) -> std::collections::BTreeSet<String> {
        let mut names = std::collections::BTreeSet::new();
        for line in source.lines() {
            let Some(rest) = line.trim_start().strip_prefix("pub const DEFAULT_") else {
                continue;
            };
            let name_end = rest
                .find(|ch: char| !(ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_'))
                .unwrap_or(rest.len());
            let suffix = &rest[..name_end];
            if suffix.is_empty() {
                continue;
            }
            names.insert(format!("DEFAULT_{suffix}"));
        }
        names
    }

    fn collect_classified_default_names() -> std::collections::BTreeSet<&'static str> {
        let mut classified: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
        for (name, _, _, _) in DIVERGENCES {
            assert!(classified.insert(name), "duplicate divergence {name}");
        }
        for (name, reason) in MATCHES_PICARD_OR_INTERNAL {
            assert!(!reason.trim().is_empty(), "{name} missing reason");
            assert!(classified.insert(name), "duplicate classification {name}");
        }
        classified
    }

    #[test]
    fn all_default_consts_are_classified() {
        let classified = collect_classified_default_names();
        let all_defaults = scan_default_const_names(include_str!("mod.rs"));
        for name in &all_defaults {
            assert!(
                classified.contains(name.as_str()),
                "DEFAULT_* const {name} is not classified in D20"
            );
        }
        for name in &classified {
            assert!(
                all_defaults.contains(*name),
                "classified DEFAULT_* const {name} is not declared in mod.rs"
            );
        }
        assert_eq!(
            classified.len(),
            all_defaults.len(),
            "D20 classification has extra/missing entries"
        );
    }

    #[test]
    fn default_const_classification_guard_rejects_unclassified_fixture() {
        let classified = collect_classified_default_names();
        let source =
            concat!(include_str!("mod.rs"), "\npub const DEFAULT_UNCLASSIFIED_X: bool = true;\n");
        let all_defaults = scan_default_const_names(source);
        let unclassified: Vec<_> = all_defaults
            .iter()
            .filter(|name| !classified.contains(name.as_str()))
            .cloned()
            .collect();
        assert_eq!(
            unclassified,
            vec!["DEFAULT_UNCLASSIFIED_X".to_string()],
            "guard must reject an unclassified DEFAULT_* const from a scanned fixture"
        );
    }

    #[test]
    fn divergences_allow_list_rejects_undocumented_change() {
        const { assert!(DEFAULT_MAX_GENRES == 100) };
        const { assert!(DEFAULT_MIN_GENRE_USAGE == 0) };
        assert_eq!(DEFAULT_WRITE_TAGS, "all");
        const { assert!(!DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE) };
        const { assert!(DEFAULT_ENABLE_RATINGS) };
        const { assert!(DEFAULT_TRACK_ARS) };
        const { assert!(DEFAULT_ARTISTS_GENRES) };
        const { assert!(DEFAULT_STANDALONE_ARTIST_GENRES) };
        const { assert!(DEFAULT_FOLKSONOMY_TAGS) };
    }
}
