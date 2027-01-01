//! # Distinct output declarations produce distinct instances and both materialize
//!
//! Instance key version 8 includes the output specification (output names and
//! capture tokens) in key material, so two steps that declare different output
//! names are different instances even when they ingest the same payload under
//! the same options. Both steps still execute once, both declared artifacts
//! materialize, and a second unchanged sync re-executes and rematerializes
//! nothing.
//!
//! The scenario stays hermetic with the builtin `import` tool: one offline
//! source fans out into two hierarchy entries bound to different variants.

use std::collections::BTreeMap;

use crate::common::{seed_cas, service_with_cache, sync_library_with_test_terminal};
use bytes::Bytes;
use mediapm::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaPmError, MediaPmService,
    MediaRuntimeStorage, MediaSourceSpec, MediaStep, MediaStepTool, OutputVariantValue,
    PlaylistFormat, SanitizeNamesConfig, TransformInputValue, YtDlpOutputVariantConfig,
    load_mediapm_document, media_id_from_uri, save_mediapm_document,
};
use url::Url;

/// URI of the single offline source; its id is the media id both steps publish.
const SOURCE_URI: &str = "local:capture-union-probe";

/// Output variant names the two import steps declare, one each.
const VARIANTS: [&str; 2] = ["alpha", "beta"];

/// Hierarchy paths the two variants materialize at.
const HIERARCHY_PATHS: [&str; 2] = ["union_alpha", "union_beta"];

/// Payload both steps ingest, which both captures therefore name.
const PAYLOAD: &[u8] = b"capture-union probe payload";

/// Builds one `import` step ingesting `hash` and publishing `variant`.
///
/// The two steps differ only in the name they publish: their options and their
/// `cas_hash` input are identical, which is what gives them one instance key.
fn import_step(hash: &str, variant: &str) -> MediaStep {
    MediaStep {
        tool: MediaStepTool::Import,
        input_variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
        output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            variant.to_string(),
            OutputVariantValue::YtDlp(YtDlpOutputVariantConfig::default()),
        )])),
        options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
            ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
            ("hash".to_string(), TransformInputValue::String(hash.to_string())),
        ])),
    }
}

/// Seeds the payload in CAS, one two-step import source, and the two hierarchy
/// entries that bind the two published variants.
async fn seed_union_workspace(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
    uri: &Url,
) -> Result<(), MediaPmError> {
    let hash = seed_cas(service, Bytes::copy_from_slice(PAYLOAD), "union payload").await?;
    service
        .add_media_source(
            &MediaSourceSpec {
                identifiers: mediapm_utils::value::Raw::Stated(
                    mediapm::config::MediaIdentifiers::default(),
                ),
                steps: mediapm_utils::Value::Raw::Stated(
                    VARIANTS
                        .iter()
                        .map(|variant| import_step(&hash.to_string(), variant))
                        .collect(),
                ),
                ..MediaSourceSpec::default()
            },
            media_id_from_uri(uri),
            uri,
            None,
            None,
        )
        .map_err(|source| MediaPmError::Workflow(format!("adding the union source: {source}")))?;

    let paths = service.paths().clone();
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    for (variant, path) in VARIANTS.iter().zip(HIERARCHY_PATHS) {
        document.hierarchy_list_mut().push(HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple(path)),
            kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Stated(media_id_from_uri(uri)),
            variant: mediapm_utils::Value::Raw::Stated((*variant).to_string()),
            variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
            rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
            sanitize_names: mediapm_utils::Value::Raw::Stated(SanitizeNamesConfig::Default),
            children: mediapm_utils::Value::Raw::Stated(Vec::new()),
        });
    }
    save_mediapm_document(&paths.mediapm_ncl, &document)?;
    Ok(())
}

/// Two steps declaring different outputs over the same input work produce
/// distinct instances, both materialize, and the second sync re-executes
/// nothing.
///
/// The user-level guarantee: each declared output is captured and reusable on a
/// steady-state re-run even when another step ingests the same source bytes.
#[tokio::test]
async fn two_steps_over_identical_work_share_one_instance_and_both_names_materialize()
-> Result<(), MediaPmError> {
    let (mut service, root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;

    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_union_workspace(&mut service, &uri).await?;

    let first = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(
        (first.workflow.executed, first.materialize.missing),
        (2, 0),
        "both steps execute once and both paths resolve from recorded instances: {first:?}",
    );
    assert_eq!(
        first.materialize.paths,
        HIERARCHY_PATHS.len(),
        "every hierarchy entry must materialize: {first:?}",
    );
    for path in HIERARCHY_PATHS {
        let materialized = root.path().join(path);
        let bytes = std::fs::read(&materialized).map_err(|source| MediaPmError::Io {
            operation: "reading the materialized union output".to_string(),
            path: materialized.clone(),
            source,
        })?;
        assert_eq!(bytes, PAYLOAD, "{} must hold the ingested payload", materialized.display());
    }

    let state_path = service.paths().conductor_state_config.clone();
    let state_bytes = std::fs::read(&state_path).map_err(|source| MediaPmError::Io {
        operation: "reading conductor state file".to_string(),
        path: state_path.clone(),
        source,
    })?;
    let state = mediapm_conductor::decode_state_json(&state_bytes)
        .map_err(|error| MediaPmError::Workflow(format!("decoding conductor state: {error}")))?;
    assert_eq!(
        state.tool_call_instances.len(),
        2,
        "v8 keys output specifications, so distinct output declarations must produce distinct instances: {:?}",
        state.tool_call_instances.keys().collect::<Vec<_>>(),
    );
    let recorded: std::collections::BTreeSet<_> = state
        .tool_call_instances
        .values()
        .flat_map(|instance| instance.outputs.keys().cloned())
        .collect();
    for variant in VARIANTS {
        assert!(
            recorded.contains(variant),
            "the recorded instances must include '{variant}', got {recorded:?}",
        );
    }

    let second = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(
        (second.workflow.executed, second.materialize.paths, second.materialize.missing),
        (0, 0, 0),
        "an unchanged re-run must execute and materialize nothing: {second:?}",
    );
    assert_eq!(
        second.materialize.skipped,
        HIERARCHY_PATHS.len(),
        "both materialized paths must be declined on the re-run: {second:?}",
    );

    // Release the CAS store lock before the workspace TempDir removes the tree.
    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// The wiring, not the writer: a sync over two steps that captured stdout
/// reports its conductor-written run folders on the summary and prints no
/// end-of-sync `step outputs:` lines.
///
/// The conductor's own tests cover the writer; this drives the whole sync so a
/// field that is never populated would fail here, while the report is asserted
/// to stay at its three step lines.
#[tokio::test]
async fn step_output_folders_are_reported_without_end_of_sync_lines() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_union_workspace(&mut service, &uri).await?;

    let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        !summary.step_outputs_dirs.is_empty(),
        "both steps captured stdout, so the conductor writes a run folder: {summary:?}"
    );
    let report_lines = [
        mediapm::output::render_sync_step_line(mediapm::SyncStep::Tools, &summary),
        mediapm::output::render_sync_step_line(mediapm::SyncStep::Workflow, &summary),
        mediapm::output::render_sync_step_line(mediapm::SyncStep::Materialize, &summary),
    ];
    let report = report_lines.join("\n");
    assert_eq!(
        report.matches("step outputs:").count(),
        0,
        "the run folders are announced before their runs, not as step summary lines:\n{report}"
    );
    assert_eq!(report_lines.len(), 3, "three step lines:\n{report}");

    for directory in &summary.step_outputs_dirs {
        assert!(directory.is_dir(), "the printed directory must exist: {}", directory.display());
        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(directory.join("manifest.json")).expect("manifest"),
        )
        .expect("the manifest is JSON");
        assert_eq!(manifest["version"], 1, "the manifest shape is version 1");
        let rows = manifest["outputs"].as_array().expect("manifest rows");
        let stdout_rows: Vec<_> = rows.iter().filter(|row| row["capture"] == "stdout").collect();
        let steps: std::collections::BTreeSet<&str> =
            stdout_rows.iter().filter_map(|row| row["step"].as_str()).collect();
        assert_eq!(steps.len(), 2, "both steps captured stdout: {rows:?}");
        for row in stdout_rows {
            let file = row["file"].as_str().expect("a text stdout capture names its file");
            assert!(directory.join(file).is_file(), "{file} must exist under the run folder");
        }
    }

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// The wiring, not the writer: a conductor `RunSummary.warnings` entry reaches
/// the sync summary's conductor-owned warning channel.
///
/// A file where the conductor's outputs root belongs is a controlled failure
/// seam: retention pruning cannot read it, and the conductor reports that as a
/// warning on the run summary instead of failing the workflow.
#[tokio::test]
async fn conductor_step_output_warning_reaches_the_sync_summary() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let outputs_root = service.paths().runtime_root.join("outputs");
    std::fs::create_dir_all(outputs_root.parent().expect("runtime root has a parent"))
        .expect("create the runtime root");
    std::fs::write(&outputs_root, b"a file where the outputs root should be")
        .expect("block the outputs root");

    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_union_workspace(&mut service, &uri).await?;

    let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        summary
            .conductor_warnings
            .iter()
            .any(|warning| warning.contains("step outputs") && warning.contains("pruning")),
        "the conductor's prune warning must reach the sync summary: {:?}",
        summary.conductor_warnings
    );
    assert!(
        !summary.warnings.iter().any(|warning| warning.contains("step outputs")),
        "mediapm-owned warnings must not duplicate the conductor warning: {:?}",
        summary.warnings
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}
