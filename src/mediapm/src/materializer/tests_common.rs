//! Fixtures and helpers the materializer's themed test modules share.

use crate::config::hierarchy_types::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, PlaylistFormat,
};
use crate::config::source_types::{MediaStep, MediaStepTool};
use crate::config::{GenericOutputVariantConfig, OutputVariantValue};
use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

use super::*;

/// Builds a ZIP payload holding `members`, stored without compression.
///
/// Stored rather than deflated on purpose: it keeps the archive readable
/// back through the same `ZipArchive` the materializer uses, and it does
/// not ask for a compression backend the crate's features do not name.
pub(super) fn zip_payload(members: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::Write as _;

    let mut buffer = std::io::Cursor::new(Vec::new());
    let mut writer = zip::ZipWriter::new(&mut buffer);
    for (name, content) in members {
        writer
            .start_file::<&str, ()>(name, zip::write::SimpleFileOptions::default())
            .expect("a stored member starts");
        writer.write_all(content).expect("the member is written");
    }
    writer.finish().expect("the archive closes");
    buffer.into_inner()
}

/// A playlist at `playlists/broken.m3u8` whose only item names a hierarchy
/// id no media entry declares, so the arm fails while resolving references
/// and never reaches the write.
pub(super) fn playlist_with_unknown_reference_document() -> MediaPmDocument {
    MediaPmDocument {
        hierarchy: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from("playlists")),
            kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Folder),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Missing,
            variant: mediapm_utils::Value::Raw::Missing,
            variants: mediapm_utils::Value::Raw::Stated(vec![]),
            rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::Value::Raw::Stated(vec![]),
            sanitize_names: mediapm_utils::Value::Raw::Stated(
                crate::config::SanitizeNamesConfig::Default,
            ),
            children: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
                path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from("broken.m3u8")),
                kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Playlist),
                id: mediapm_utils::Value::Raw::Missing,
                media_id: mediapm_utils::Value::Raw::Missing,
                variant: mediapm_utils::Value::Raw::Missing,
                variants: mediapm_utils::Value::Raw::Stated(vec![]),
                rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
                format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
                ids: mediapm_utils::Value::Raw::Stated(vec![PlaylistItemRef::Shorthand(
                    "absent.local.1".to_string(),
                )]),
                sanitize_names: mediapm_utils::Value::Raw::Stated(
                    crate::config::SanitizeNamesConfig::Default,
                ),
                children: mediapm_utils::Value::Raw::Stated(vec![]),
            }]),
        }]),
        ..MediaPmDocument::default()
    }
}

/// A media folder at `album` whose single variant writes one file, and a
/// playlist at `playlists/rickroll.m3u8` that references the media entry
/// beside it.
///
/// The playlist names the media entry by its hierarchy id, which is why
/// the media node carries an explicit `id`.
pub(super) fn folder_and_playlist_document(variant_hash: &str) -> MediaPmDocument {
    let media_node = |id: Option<&str>| HierarchyNode {
        path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple("song")),
        kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
        id: id
            .map(str::to_string)
            .map(mediapm_utils::Value::Raw::Stated)
            .unwrap_or(mediapm_utils::Value::Raw::Missing),
        media_id: mediapm_utils::Value::Raw::Stated("src1".to_string()),
        variant: mediapm_utils::Value::Raw::Stated("default".into()),
        variants: mediapm_utils::Value::Raw::Stated(vec![]),
        rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
        format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::Value::Raw::Stated(vec![]),
        sanitize_names: mediapm_utils::Value::Raw::Stated(
            crate::config::SanitizeNamesConfig::Default,
        ),
        children: mediapm_utils::Value::Raw::Stated(vec![]),
    };
    MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            "src1".to_string(),
            MediaSourceSpec {
                steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
                    tool: MediaStepTool::Import,
                    input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
                    output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                        "default".into(),
                        OutputVariantValue::Generic(GenericOutputVariantConfig {
                            kind: "primary".to_string(),
                            ..Default::default()
                        }),
                    )])),
                    options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                }]),
                variant_hashes: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                    "default".to_string(),
                    variant_hash.into(),
                )])),
                ..MediaSourceSpec::default()
            },
        )])),
        hierarchy: mediapm_utils::Value::Raw::Stated(vec![
            media_node(Some("song.local.1")),
            HierarchyNode {
                path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple("album")),
                kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::MediaFolder),
                id: mediapm_utils::Value::Raw::Missing,
                media_id: mediapm_utils::Value::Raw::Stated("src1".to_string()),
                variant: mediapm_utils::Value::Raw::Stated("default".into()),
                variants: mediapm_utils::Value::Raw::Stated(vec![]),
                rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
                format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
                ids: mediapm_utils::Value::Raw::Stated(vec![]),
                sanitize_names: mediapm_utils::Value::Raw::Stated(
                    crate::config::SanitizeNamesConfig::Default,
                ),
                children: mediapm_utils::Value::Raw::Stated(vec![]),
            },
            HierarchyNode {
                path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from("playlists")),
                kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Folder),
                id: mediapm_utils::Value::Raw::Missing,
                media_id: mediapm_utils::Value::Raw::Missing,
                variant: mediapm_utils::Value::Raw::Missing,
                variants: mediapm_utils::Value::Raw::Stated(vec![]),
                rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
                format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
                ids: mediapm_utils::Value::Raw::Stated(vec![]),
                sanitize_names: mediapm_utils::Value::Raw::Stated(
                    crate::config::SanitizeNamesConfig::Default,
                ),
                children: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
                    path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from("rickroll.m3u8")),
                    kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Playlist),
                    id: mediapm_utils::Value::Raw::Missing,
                    media_id: mediapm_utils::Value::Raw::Missing,
                    variant: mediapm_utils::Value::Raw::Missing,
                    variants: mediapm_utils::Value::Raw::Stated(vec![]),
                    rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
                    format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
                    ids: mediapm_utils::Value::Raw::Stated(vec![PlaylistItemRef::Shorthand(
                        "song.local.1".to_string(),
                    )]),
                    sanitize_names: mediapm_utils::Value::Raw::Stated(
                        crate::config::SanitizeNamesConfig::Default,
                    ),
                    children: mediapm_utils::Value::Raw::Stated(vec![]),
                }]),
            },
        ]),
        ..MediaPmDocument::default()
    }
}

/// Builds a one-media-entry document whose hierarchy path is `path`.
pub(super) fn single_media_document(media_id: &str, path: HierarchyPath) -> MediaPmDocument {
    MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            media_id.to_string(),
            MediaSourceSpec {
                steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
                    tool: MediaStepTool::Import,
                    input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
                    output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                        "default".into(),
                        OutputVariantValue::Generic(GenericOutputVariantConfig {
                            kind: "primary".to_string(),
                            ..Default::default()
                        }),
                    )])),
                    options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                }]),
                ..MediaSourceSpec::default()
            },
        )])),
        hierarchy: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(path),
            kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Stated(media_id.to_string()),
            variant: mediapm_utils::Value::Raw::Stated("default".into()),
            variants: mediapm_utils::Value::Raw::Stated(vec![]),
            rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::Value::Raw::Stated(vec![]),
            sanitize_names: mediapm_utils::Value::Raw::Stated(
                crate::config::SanitizeNamesConfig::Default,
            ),
            children: mediapm_utils::Value::Raw::Stated(vec![]),
        }]),
        ..MediaPmDocument::default()
    }
}

/// A one-media-entry document whose variant resolves from `variant_hash`, so
/// a `sync_hierarchy` over it writes rather than finding nothing to commit.
///
/// Derived from [`folder_and_playlist_document`] by dropping the nodes the
/// materializer would reach through a different arm, which leaves the single
/// media entry the short-circuit tests re-sync.
pub(super) fn resolvable_media_document(variant_hash: &str) -> MediaPmDocument {
    let mut document = folder_and_playlist_document(variant_hash);
    document
        .hierarchy_list_mut()
        .retain(|node| matches!(node.kind_value(), HierarchyNodeKind::Media));
    document
}

/// Media id the zip-member fixture binds its entry to.
pub(super) const ZIP_MEMBER_MEDIA_ID: &str = "src1";

/// Variant name the zip-member fixture selects, produced by extracting a
/// member out of the variant's ZIP pack.
pub(super) const ZIP_MEMBER_VARIANT: &str = "extracted";

/// Member suffix the zip-member fixture extracts, which is how a subtitles
/// variant names the track inside its pack.
pub(super) const ZIP_MEMBER_SUFFIX: &str = ".en.vtt";

/// Hierarchy path of the zip-member fixture's media entry, which is also the
/// key `state.managed_files` records it under.
pub(super) const ZIP_MEMBER_PATH: &str = "song";

/// A one-media-entry document whose selected variant resolves from
/// `pack_hash` and whose binding names the member [`ZIP_MEMBER_SUFFIX`] inside
/// that pack.
///
/// The variant hash is the pack's, not the member's, which is the shape every
/// variant with a `zip_member` binding has: the workflow records the archive
/// it produced, and the materializer writes one member out of it. `input_hash`
/// stands in for the variant the extracting step consumes, so the step has a
/// declared input the document can resolve.
pub(super) fn zip_member_media_document(input_hash: &str, pack_hash: &str) -> MediaPmDocument {
    MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            ZIP_MEMBER_MEDIA_ID.to_string(),
            MediaSourceSpec {
                steps: mediapm_utils::Value::Raw::Stated(vec![
                    MediaStep {
                        tool: MediaStepTool::Import,
                        input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
                        output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                            "default".into(),
                            OutputVariantValue::Generic(GenericOutputVariantConfig {
                                kind: "primary".to_string(),
                                ..Default::default()
                            }),
                        )])),
                        options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                    },
                    MediaStep {
                        tool: MediaStepTool::Ffmpeg,
                        input_variants: mediapm_utils::Value::Raw::Stated(vec![
                            "default".to_string(),
                        ]),
                        output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                            ZIP_MEMBER_VARIANT.into(),
                            OutputVariantValue::Generic(GenericOutputVariantConfig {
                                kind: "primary".to_string(),
                                zip_member: mediapm_utils::Value::Raw::Stated(
                                    ZIP_MEMBER_SUFFIX.to_string(),
                                ),
                                extension: mediapm_utils::Value::Raw::Stated("vtt".to_string()),
                                ..Default::default()
                            }),
                        )])),
                        options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                    },
                ]),
                variant_hashes: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                    ("default".to_string(), input_hash.to_string()),
                    (ZIP_MEMBER_VARIANT.to_string(), pack_hash.to_string()),
                ])),
                ..MediaSourceSpec::default()
            },
        )])),
        hierarchy: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple(ZIP_MEMBER_PATH)),
            kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Stated(ZIP_MEMBER_MEDIA_ID.to_string()),
            variant: mediapm_utils::Value::Raw::Stated(ZIP_MEMBER_VARIANT.into()),
            variants: mediapm_utils::Value::Raw::Stated(vec![]),
            rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::Value::Raw::Stated(vec![]),
            sanitize_names: mediapm_utils::Value::Raw::Stated(
                crate::config::SanitizeNamesConfig::Default,
            ),
            children: mediapm_utils::Value::Raw::Stated(vec![]),
        }]),
        ..MediaPmDocument::default()
    }
}

/// The directory a nested zip-member fixture nests its entry under.
pub(super) const ZIP_MEMBER_NESTED_DIR: &str = "nested";

/// The hierarchy path the nested zip-member fixture writes, two components
/// deep so the target's parent directory is not the hierarchy root.
pub(super) const ZIP_MEMBER_NESTED_PATH: &str = "nested/song";

/// A zip-member document whose entry sits one directory below the hierarchy
/// root, so the target's parent does not exist when a run starts.
///
/// Every other zip-member fixture declares a single-component path, which puts
/// the target directly under the hierarchy root: that directory exists before
/// the run, so the write path's parent-directory creation is never what makes
/// the write possible. A `Folder` parent node is what nests the path, because a
/// media node carrying children is rejected at the config boundary; the leaf
/// keeps the same media id, variant and member binding as
/// [`zip_member_media_document`].
pub(super) fn nested_zip_member_media_document(
    input_hash: &str,
    pack_hash: &str,
) -> MediaPmDocument {
    let mut document = zip_member_media_document(input_hash, pack_hash);
    let leaf = document.hierarchy_list_mut().remove(0);
    document.hierarchy = mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
        path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple(ZIP_MEMBER_NESTED_DIR)),
        kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Folder),
        id: mediapm_utils::Value::Raw::Missing,
        media_id: mediapm_utils::Value::Raw::Missing,
        variant: mediapm_utils::Value::Raw::Missing,
        variants: mediapm_utils::Value::Raw::Stated(vec![]),
        rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
        format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::Value::Raw::Stated(vec![]),
        sanitize_names: mediapm_utils::Value::Raw::Stated(
            crate::config::SanitizeNamesConfig::Default,
        ),
        children: mediapm_utils::Value::Raw::Stated(vec![leaf]),
    }]);
    document
}

/// A one-folder-entry document whose single variant resolves from
/// `variant_hash`, so a `sync_hierarchy` over it reaches the folder arm.
///
/// Kept apart from [`resolvable_media_document`] because the two arms write
/// differently. A media entry writes one file at its own hierarchy path; a
/// folder writes one file per variant under its path, so a test that occupies
/// one name inside the folder has to say which arm it is aiming at.
pub(super) fn folder_only_document(variant_hash: &str) -> MediaPmDocument {
    let mut document = folder_and_playlist_document(variant_hash);
    document
        .hierarchy_list_mut()
        .retain(|node| matches!(node.kind_value(), HierarchyNodeKind::MediaFolder));
    document
}

/// A document holding the media entry [`folder_and_playlist_document`]
/// declares and the folder beside it, so a run reaches both arms at once.
///
/// The playlist node and the `playlists` folder that held it are dropped,
/// which leaves exactly two entries: one media file at `song` and one folder at
/// `album`. Two entries are what lets a counter be read unambiguously. The
/// counters count managed files, so a folder's contribution is a number rather
/// than one path; the media entry's single file is the fixed part the folder's
/// count is read against, which a document holding nothing but the folder could
/// not provide.
pub(super) fn folder_and_media_document(variant_hash: &str) -> MediaPmDocument {
    let mut document = folder_and_playlist_document(variant_hash);
    document.hierarchy_list_mut().retain(|node| {
        matches!(node.kind_value(), HierarchyNodeKind::Media | HierarchyNodeKind::MediaFolder)
    });
    document
}

/// A one-folder-entry document whose media source declares no output
/// variants and carries no variant hashes.
///
/// Both places a variant name can come from are emptied, so the folder's
/// selected list is empty before the loop rather than blocked inside it. No
/// name reaches the loop, so nothing in it can report having written. The
/// hash the folder fixture starts from is cleared on the way out, so the
/// document never carries a variant the materializer could resolve.
pub(super) fn folder_without_variants_document() -> MediaPmDocument {
    let mut document = folder_only_document("");
    for source in document.media_map_mut().values_mut() {
        if let Some(hashes) = source.variant_hashes.as_stated_mut() {
            hashes.clear();
        }
        if let Some(steps) = source.steps.as_stated_mut() {
            for step in steps {
                if let Some(outputs) = step.output_variants.as_stated_mut() {
                    outputs.clear();
                }
            }
        }
    }
    document
}

/// A one-folder-entry document with two variants, [`BLOCKED_VARIANT`] and
/// the `default` variant [`folder_only_document`] already carries, of which
/// only `default` resolves from `good_hash`.
///
/// Both carry the same hash, so what refuses the first is the directory
/// a test puts at its path rather than its content, which is what lets one
/// test hold the resolution path constant and vary the conflict.
///
/// Two variants are what makes this fixture answer a question a
/// single-variant folder cannot. Every member is a file row of its own, so
/// an entry that wrote one file and refused another records one completed
/// row and one that ended without its file, and the run says which.
pub(super) fn folder_with_blocked_and_good_variants_document(good_hash: &str) -> MediaPmDocument {
    let mut document = folder_only_document(good_hash);
    for source in document.media_map_mut().values_mut() {
        let hashes = match source.variant_hashes.as_stated_mut() {
            Some(h) => h,
            None => {
                source.variant_hashes = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
                source.variant_hashes.as_stated_mut().expect("just set")
            }
        };
        hashes.insert(BLOCKED_VARIANT.to_string(), good_hash.to_string());
        let steps = match source.steps.as_stated_mut() {
            Some(s) => s,
            None => {
                source.steps = mediapm_utils::Value::Raw::Stated(Vec::new());
                source.steps.as_stated_mut().expect("just set")
            }
        };
        for step in steps {
            let outputs = match step.output_variants.as_stated_mut() {
                Some(o) => o,
                None => {
                    step.output_variants = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
                    step.output_variants.as_stated_mut().expect("just set")
                }
            };
            outputs.insert(
                BLOCKED_VARIANT.to_string(),
                OutputVariantValue::Generic(GenericOutputVariantConfig {
                    kind: "primary".to_string(),
                    ..Default::default()
                }),
            );
        }
    }
    document
}

/// A one-media-entry document and the playlist beside it, with the album node
/// of [`folder_and_playlist_document`] dropped, so the run reaches the media
/// arm and the playlist arm and nothing else.
///
/// The referenced media entry has to stay. A playlist resolves its references
/// through the media index, which holds `Media` entries and nothing else, so a
/// document holding a playlist alone could not name a path for it. That is why
/// every counter a playlist test reads also carries the media entry, and why
/// the tests say which entry each count is about.
pub(super) fn playlist_document(variant_hash: &str) -> MediaPmDocument {
    let mut document = folder_and_playlist_document(variant_hash);
    document
        .hierarchy_list_mut()
        .retain(|node| !matches!(node.kind_value(), HierarchyNodeKind::MediaFolder));
    document
}

/// Variant name a test occupies with a directory so the folder arm refuses to
/// write it.
pub(super) const BLOCKED_VARIANT: &str = "blocked";

/// Hierarchy path of the folder entries these fixtures declare, which is the
/// directory the folder arm writes its members into.
pub(super) const FOLDER_PATH: &str = "album";

/// Variant name those folder fixtures give their resolvable variant, and so
/// the file name a single-variant folder writes inside [`FOLDER_PATH`].
pub(super) const FOLDER_VARIANT: &str = "default";

/// Hierarchy path of the playlist [`playlist_document`] declares.
pub(super) const PLAYLIST_PATH: &str = "playlists/rickroll.m3u8";

/// Byte the M3U8 body [`playlist_document`] renders starts with, which is how
/// a reader tells a playlist body from whatever else is on disk.
const PLAYLIST_FIRST_BYTE: u8 = b'#';

/// A workspace holding an entry a first run already wrote, kept together so a
/// re-sync can be asked for without repeating the setup each time.
///
/// One shape for both arms that resolve their content from the document rather
/// than from a single CAS object, because what a caller does with the result is
/// the same for either: disturb `output`, re-sync, read the counters.
pub(super) struct WrittenEntry {
    /// Workspace owning the tree on disk. Dropping it removes the tree, so it
    /// is held for as long as any test reads a path inside it.
    _workspace: mediapm_utils::temp::ManagedTempDir,
    /// Layout of that workspace, which is what `sync_hierarchy` takes.
    paths: MediaPmPaths,
    /// The file the first run wrote, which is a folder directory for a folder
    /// entry and the playlist body for a playlist entry.
    pub(super) output: PathBuf,
    /// Document every run reads, and the one whose entries the first run wrote.
    document: MediaPmDocument,
    /// Records the first run left, which a re-sync has to match.
    state: MediaPmState,
    /// Store every run reads from.
    cas: FileSystemCas,
}

impl WrittenEntry {
    /// The layout of the workspace, so a caller can reach the cache file the
    /// first run wrote beside the other workspace metadata.
    pub(super) fn paths(&self) -> &MediaPmPaths {
        &self.paths
    }

    /// Runs `sync_hierarchy` again over the same document and the records the
    /// first run left.
    pub(super) async fn resync(
        &mut self,
        progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
        overall_bar: Option<Arc<dyn ProgressBarApi>>,
    ) -> MaterializeReport {
        run_sync(
            &self.paths,
            &self.document,
            &mut self.state,
            &self.cas,
            progress_group,
            overall_bar,
        )
        .await
    }
}

/// A folder the first run has written from `members`, ready to be disturbed
/// and re-synced.
///
/// The payload is a stored ZIP rather than plain bytes because a plain variant
/// writes one file per variant, and a folder with one member is a case a
/// single-file check would already cover. Two members are what makes "every
/// member verifies" a question with more than one answer.
///
/// Asserts that both members landed, so a caller whose archive did not produce
/// two files finds out here rather than in an assertion about drift.
pub(super) async fn write_folder_over_archive(members: &[(&str, &[u8])]) -> WrittenEntry {
    let workspace = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(workspace.path());
    let cas = open_hierarchy_cas(&paths).await;
    let archive = cas.put(bytes::Bytes::from(zip_payload(members))).await.unwrap();
    let document = folder_only_document(&archive.to_string());
    let mut state = MediaPmState::default();

    let first = run_sync(&paths, &document, &mut state, &cas, None, None).await;
    assert_eq!(
        (first.materialized_paths, first.skipped_paths, first.missing_paths),
        (members.len(), 0, 0),
        "the first run has nothing recorded for the folder, so it must write every member: \
         {first:?}"
    );

    let folder = paths.hierarchy_root_dir.join(FOLDER_PATH);
    for (name, payload) in members {
        assert_eq!(
            std::fs::read(folder.join(name)).unwrap(),
            *payload,
            "the archive member '{name}' has to be on disk, or the case its caller is about to \
             stage was never set up"
        );
    }

    WrittenEntry { _workspace: workspace, paths, output: folder, document, state, cas }
}

/// A playlist the first run has written, ready to be disturbed and re-synced.
///
/// Asserts the body landed and reads as a playlist, so a caller whose document
/// failed to reference anything finds out here rather than in an assertion
/// about drift.
pub(super) async fn write_playlist() -> WrittenEntry {
    let workspace = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(workspace.path());
    let cas = open_hierarchy_cas(&paths).await;
    let payload = b"playlist media payload";
    let hash = cas.put(bytes::Bytes::from_static(payload)).await.unwrap();
    let document = playlist_document(&hash.to_string());
    let mut state = MediaPmState::default();

    let first = run_sync(&paths, &document, &mut state, &cas, None, None).await;
    assert_eq!(
        (first.materialized_paths, first.skipped_paths, first.missing_paths),
        (2, 0, 0),
        "the first run has nothing recorded for either entry, so it must write both: {first:?}"
    );

    assert_eq!(
        state.managed_files.get(PLAYLIST_PATH).map(|record| record.variant.as_str()),
        Some("playlist"),
        "the rendered playlist is a managed file like any other, so the state manifest records it \
         under the synthetic variant: {:?}",
        state.managed_files
    );

    let playlist = paths.hierarchy_root_dir.join(PLAYLIST_PATH);
    let body = std::fs::read(&playlist).unwrap();
    assert_eq!(
        body.first().copied(),
        Some(PLAYLIST_FIRST_BYTE),
        "the first run has to have written a playlist body at {}, or the case about to be staged \
         was never set up: {body:?}",
        playlist.display()
    );

    WrittenEntry { _workspace: workspace, paths, output: playlist, document, state, cas }
}

/// Opens a CAS under the workspace runtime root for a `sync_hierarchy` call.
pub(super) async fn open_hierarchy_cas(paths: &MediaPmPaths) -> FileSystemCas {
    let cas_root = paths.runtime_root.join("store");
    tokio::fs::create_dir_all(&cas_root).await.unwrap();
    FileSystemCas::open(&cas_root).await.unwrap()
}

/// Returns the host platform's default inherited environment pairs for
/// materializer tests that spawn no real probe but must satisfy the
/// whitelisted-child contract.
pub(super) fn test_inherited_env_pairs() -> Vec<(String, String)> {
    let platform = mediapm_conductor::config::host_platform_inherited_env_var_key();
    let names = mediapm_conductor::config::default_platform_inherited_env_var_names(platform);
    mediapm_utils::child_env::host_env_pairs(names)
}

/// Runs `sync_hierarchy` over `document` with no progress output, or with the
/// tracker's own bars when one is supplied.
pub(super) async fn run_sync(
    paths: &MediaPmPaths,
    document: &MediaPmDocument,
    state: &mut MediaPmState,
    cas: &FileSystemCas,
    progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
    overall_bar: Option<Arc<dyn ProgressBarApi>>,
) -> MaterializeReport {
    sync_hierarchy(
        paths,
        document,
        state,
        cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        progress_group,
        overall_bar,
        None,
        test_inherited_env_pairs(),
    )
    .await
    .expect("a run over one resolvable entry either writes it or skips it")
}

/// Clears the read-only bit the materializer sets on every managed output, so
/// a test can stand in for something outside mediapm writing into the library.
pub(super) fn clear_readonly(path: &Path) {
    let mut permissions = std::fs::metadata(path).unwrap().permissions();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let mode = permissions.mode();
        let writable_mode = mode | 0o200;
        if writable_mode != mode {
            permissions.set_mode(writable_mode);
        }
    }

    #[cfg(not(unix))]
    {
        #[expect(
            clippy::permissions_set_readonly_false,
            reason = "on non-Unix platforms the readonly flag blocks the external write this helper exists to stage"
        )]
        {
            permissions.set_readonly(false);
        }
    }

    std::fs::set_permissions(path, permissions).expect("the permissions are restored");
}

/// The terminal op of the bar the tracker opened under `label`, or `None`
/// when that bar never finished.
///
/// A ZIP folder variant opens one row per member and no folder row of its
/// own, so a count of finished rows cannot say which member a row made. A row
/// is named by the entry name it installs as its suffix, and a row that never
/// installed one by its `AddBar` seed: the seed is the variant, which two
/// files of one variant share, so the suffix is what tells them apart.
pub(super) fn finish_of_bar_opened_as(
    tracker: &RecordingProgressTracker,
    label: &str,
) -> Option<ProgressOp> {
    let recorded = tracker.recorded();
    let bar = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::SetTruncation { suffix, .. } if suffix == label => Some(entry.bar),
            _ => None,
        })
        .or_else(|| {
            recorded.iter().find_map(|entry| match &entry.op {
                ProgressOp::AddBar { label: opened, .. } if opened == label => Some(entry.bar),
                _ => None,
            })
        })?;
    recorded.iter().rev().find_map(|entry| {
        if entry.bar != bar {
            return None;
        }
        match entry.op {
            ProgressOp::FinishSuccess | ProgressOp::FinishWarning | ProgressOp::FinishError => {
                Some(entry.op.clone())
            }
            _ => None,
        }
    })
}

/// The terminal op of one handle's own bar, or `None` when it never finished.
///
/// Keyed on the [`BarId`] of the handle rather than found by scanning, because
/// the overall bar and the entry bars share one op vocabulary and an
/// unfiltered search reports whichever finished first.
pub(super) fn overall_finish(
    tracker: &RecordingProgressTracker,
    overall: &mediapm_utils::progress::recording::RecordingTrackedHandle,
) -> Option<ProgressOp> {
    let bar = overall.bar();
    tracker.recorded().iter().find_map(|entry| {
        if entry.bar != bar {
            return None;
        }
        match entry.op {
            ProgressOp::FinishSuccess | ProgressOp::FinishWarning | ProgressOp::FinishError => {
                Some(entry.op.clone())
            }
            _ => None,
        }
    })
}
