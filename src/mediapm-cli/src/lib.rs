//! Clap command definition for the `mediapm` binary.
//!
//! The definition lives in its own crate so that a build script can construct
//! the command tree. A build script cannot depend on the package it builds, so
//! a definition that lived in `mediapm` would be unreachable from `mediapm`'s
//! own build script. Nothing in this crate depends on `mediapm`, which is what
//! keeps the tree reachable from there.
//!
//! The crate declares types and nothing else: no storage, no I/O, no dispatch.
//! `mediapm` parses with these types and dispatches the result.
//!
//! Every doc comment on a clap type here is a user-facing string: clap renders
//! it into the help text, and a multi-paragraph one additionally becomes
//! `long_about`, which switches the whole command to long-help formatting. They
//! are kept as the definition carried them, and the reasoning that would
//! otherwise go in them belongs in this module's docs instead.

pub mod env_registry;

use std::path::PathBuf;

use clap::{ArgAction, Args, CommandFactory, Parser, Subcommand, ValueEnum};
use clap_complete::Shell;

/// The default values the `builtin media-tagger` options carry.
///
/// These duplicate values that also live in `mediapm`'s builtin, because a clap
/// attribute is evaluated in the crate that defines the field, so the
/// definition cannot name the library's constants there. They are literals
/// rather than the fields being narrowed to `Option` on purpose: narrowing
/// would stop `builtin media-tagger --help` printing `[default: ...]`, which is
/// a user-visible change to the surface this extraction has to preserve. The
/// duplication is held in step by a parity test in `mediapm` that renders the
/// help text and compares each displayed default against the constant the
/// runtime actually reads.
#[cfg(feature = "media-tagger")]
mod defaults {
    /// `AcoustID` lookup endpoint.
    pub const DEFAULT_ACOUSTID_ENDPOINT: &str = "https://api.acoustid.org/v2/lookup";
    /// `MusicBrainz` web-service endpoint.
    pub const DEFAULT_MUSICBRAINZ_ENDPOINT: &str = "https://musicbrainz.org/ws/2";
    /// `Cover Art Archive` endpoint.
    pub const DEFAULT_CAA_ENDPOINT: &str = "https://coverartarchive.org";
    /// How long a cache entry stays valid, in seconds.
    pub const DEFAULT_CACHE_EXPIRY_SECONDS: i64 = 24 * 60 * 60;
    /// Whether identified images are written into the file's tags.
    pub const DEFAULT_SAVE_IMAGES_TO_TAGS: bool = true;
    /// Whether only one front image is embedded.
    pub const DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE: bool = false;
    /// Cover-art providers consulted, in order.
    pub const DEFAULT_CA_PROVIDERS: &str = "caa_release,url_relationships,caa_release_group";
    /// Cover-art image types kept (all 18 CAA types).
    pub const DEFAULT_WRITE_IMAGES: &str = "all";
    /// Cover-art image size requested.
    pub const DEFAULT_CAA_IMAGE_SIZE: &str = "full";
    /// Whether only approved cover-art entries are used.
    pub const DEFAULT_CAA_APPROVED_ONLY: bool = false;
    /// Whether existing embedded images and attachments are preserved.
    pub const DEFAULT_PRESERVE_EXISTING_IMAGES: bool = true;
    /// Whether tag writing is enabled.
    pub const DEFAULT_ENABLE_TAG_SAVING: bool = true;
    /// Whether rating tags are emitted.
    pub const DEFAULT_ENABLE_RATINGS: bool = true;
    /// Whether release relationships are processed.
    pub const DEFAULT_RELEASE_ARS: bool = true;
    /// Whether track-level relationships are processed.
    pub const DEFAULT_TRACK_ARS: bool = true;
    /// How many cover-art slots are written.
    pub const DEFAULT_COVER_ART_SLOT_COUNT: usize = 64;
    /// Managed default for allowing `MusicBrainz` login-gated features.
    pub const DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ: bool = true;
    /// Managed default for allowing `AcoustID` login-gated features.
    pub const DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID: bool = true;
    /// Managed default for `MusicBrainz` genre usage.
    ///
    /// Picard default: `use_genres = false`. mediapm defaults to `true` for
    /// comprehensive metadata by default (R27; more, never drop).
    pub const DEFAULT_USE_GENRES: bool = true;
    /// Managed default for restricting genres to the authenticated user's genres.
    pub const DEFAULT_ONLY_MY_GENRES: bool = false;
    /// Managed default for using artist genres as fallback.
    pub const DEFAULT_ARTISTS_GENRES: bool = true;
    /// Managed default for keeping the artist-genre fallback on release-less
    /// recordings (mediapm divergence from Picard, which only falls back for
    /// album tracks).
    pub const DEFAULT_STANDALONE_ARTIST_GENRES: bool = true;
    /// Managed default for using folksonomy tags as genre source.
    pub const DEFAULT_FOLKSONOMY_TAGS: bool = true;
    /// Managed default maximum number of genre tags.
    pub const DEFAULT_MAX_GENRES: usize = 100;
    /// Managed default minimum genre usage percentage.
    pub const DEFAULT_MIN_GENRE_USAGE: u8 = 0;
    /// Managed default genre filter list.
    pub const DEFAULT_GENRES_FILTER: &str = "-seen live\n-favorites\n-fixme\n-owned";
    /// Managed default genre join separator.
    pub const DEFAULT_JOIN_GENRES: &str = "";
}

#[cfg(feature = "media-tagger")]
use defaults::{
    DEFAULT_ACOUSTID_ENDPOINT, DEFAULT_ARTISTS_GENRES, DEFAULT_CA_PROVIDERS,
    DEFAULT_CAA_APPROVED_ONLY, DEFAULT_CAA_ENDPOINT, DEFAULT_CAA_IMAGE_SIZE,
    DEFAULT_CACHE_EXPIRY_SECONDS, DEFAULT_COVER_ART_SLOT_COUNT, DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
    DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID, DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
    DEFAULT_ENABLE_RATINGS, DEFAULT_ENABLE_TAG_SAVING, DEFAULT_FOLKSONOMY_TAGS,
    DEFAULT_GENRES_FILTER, DEFAULT_JOIN_GENRES, DEFAULT_MAX_GENRES, DEFAULT_MIN_GENRE_USAGE,
    DEFAULT_MUSICBRAINZ_ENDPOINT, DEFAULT_ONLY_MY_GENRES, DEFAULT_PRESERVE_EXISTING_IMAGES,
    DEFAULT_RELEASE_ARS, DEFAULT_SAVE_IMAGES_TO_TAGS, DEFAULT_STANDALONE_ARTIST_GENRES,
    DEFAULT_TRACK_ARS, DEFAULT_USE_GENRES, DEFAULT_WRITE_IMAGES,
};

/// `mediapm` orchestration CLI.
#[derive(Debug, Parser)]
#[command(name = "mediapm", author, version, about = "mediapm orchestration CLI")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "the clap definition mirrors conductor's five independent operator switches whose names and defaults are the CLI contract"
)]
pub struct Cli {
    /// workspace root that hosts `mediapm.ncl` and `.mediapm/` runtime state.
    #[arg(long, default_value = ".", env = crate::env_registry::names::MEDIAPM_ROOT)]
    pub root: PathBuf,
    /// overrides `runtime.mediapm_dir` for this command invocation.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_DIR)]
    pub mediapm_dir: Option<PathBuf>,
    /// override for `runtime.hierarchy_root_dir`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_HIERARCHY_ROOT_DIR)]
    pub hierarchy_root_dir: Option<PathBuf>,
    /// override for `runtime.conductor_config`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_CONDUCTOR_CONFIG)]
    pub conductor_config: Option<PathBuf>,
    /// override for `runtime.conductor_generated_config`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_CONDUCTOR_GENERATED_CONFIG)]
    pub conductor_generated_config: Option<PathBuf>,
    /// override for `runtime.conductor_state_config`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_CONDUCTOR_STATE_CONFIG)]
    pub conductor_state_config: Option<PathBuf>,
    /// override for `runtime.env_file`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_ENV_FILE)]
    pub env_file: Option<PathBuf>,
    /// override for `runtime.env_generated_file`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_ENV_GENERATED_FILE)]
    pub env_generated_file: Option<PathBuf>,
    /// override for `runtime.auth_file`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_AUTH_FILE)]
    pub auth_file: Option<PathBuf>,
    /// override for `runtime.mediapm_schemas_dir`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_MEDIAPM_SCHEMAS_DIR)]
    pub mediapm_schemas_dir: Option<PathBuf>,
    /// override for `runtime.media_state_config`.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_MEDIA_STATE_CONFIG)]
    pub media_state_config: Option<PathBuf>,
    /// User-scope cache root directory for this run.
    ///
    /// Overrides the default OS cache directory (`<cache dir>/mediapm`).
    #[arg(long, env = crate::env_registry::names::MEDIAPM_USER_CACHE_DIR)]
    pub user_cache_dir: Option<PathBuf>,
    /// User-scope config root directory for this run.
    ///
    /// Overrides the default OS config directory (`<config dir>/mediapm`).
    #[arg(long, env = crate::env_registry::names::MEDIAPM_USER_CONFIG_DIR)]
    pub user_config_dir: Option<PathBuf>,
    /// overrides the generic user cache entry TTL, in seconds: a cache domain
    /// without a dedicated TTL uses it, `0` makes every entry stale, and unset
    /// keeps the user config document's value (7 days when it says nothing).
    #[arg(long, env = crate::env_registry::names::MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS)]
    pub user_cache_entry_ttl_seconds: Option<u64>,
    /// overrides the user-wide tool content cache TTL, in seconds: older
    /// downloaded payload entries are pruned and refetched, `0` makes every
    /// entry stale, and unset keeps the user config document's value.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS)]
    pub user_tool_content_cache_ttl_seconds: Option<u64>,
    /// overrides the user-wide tool metadata cache TTL, in seconds: older
    /// metadata entries are refetched, `0` makes every entry stale, and unset
    /// keeps the user config document's value. independent of `--recheck`,
    /// which only decides whether a recorded deployment is reused.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS)]
    pub user_tool_metadata_cache_ttl_seconds: Option<u64>,
    /// overrides the background cache prune interval, in seconds. it schedules
    /// the background prune loop only; a manual `global tool-cache prune`
    /// always runs.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS)]
    pub user_cache_prune_interval_seconds: Option<u64>,
    /// overrides the workspace provisioned-tool TTL, in seconds: unused
    /// provisioned tool entries at least this old are swept, `0` expires
    /// every entry at the next sweep, and unset keeps the document's value
    /// (1 day when it says nothing).
    #[arg(long, env = crate::env_registry::names::MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS)]
    pub provisioned_tool_ttl_seconds: Option<u64>,
    /// use a conductor-owned secret for instance-key derivation.
    #[arg(
        long,
        env = crate::env_registry::names::MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET,
        default_value_t = true,
        default_missing_value = "true",
        num_args = 0..=1,
        require_equals = true,
        action = ArgAction::Set,
        conflicts_with = "no_use_instance_key_secret"
    )]
    pub use_instance_key_secret: bool,
    /// disable conductor-owned secret use for instance-key derivation.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET)]
    pub no_use_instance_key_secret: bool,
    /// require the generated secret format and entropy sanity check.
    #[arg(
        long,
        env = crate::env_registry::names::MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT,
        default_value_t = true,
        action = ArgAction::Set
    )]
    pub require_generated_instance_key_secret_format: bool,
    /// generate a secret when state says no secret was used.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET)]
    pub force_generate_instance_key_secret: bool,
    /// continue without a secret when state says one was used.
    #[arg(long, env = crate::env_registry::names::MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET)]
    pub force_disable_instance_key_secret: bool,
    /// top-level command selector.
    #[command(subcommand)]
    pub command: Command,
}

/// top-level `mediapm` commands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// reconciles desired state and materializes the media library.
    ///
    /// default policy checks remote updates for tag-only selectors unless
    /// `--no-check-tag-updates` is provided.
    Sync(SyncArgs),
    /// tool lifecycle commands.
    #[command(name = "tool", visible_alias = "tools")]
    Tool {
        /// tool subcommand selector.
        #[command(subcommand)]
        command: ToolCommand,
    },
    /// media-source registry commands.
    Media {
        /// media subcommand selector.
        #[command(subcommand)]
        command: MediaCommand,
    },
    /// hierarchy registry commands.
    Hierarchy {
        /// hierarchy subcommand selector.
        #[command(subcommand)]
        command: HierarchyCommand,
    },
    /// user-scoped global `mediapm` directory management commands.
    Global {
        /// global subcommand selector.
        #[command(subcommand)]
        command: GlobalCommand,
    },
    /// passthrough to the `mediapm-cas` CLI.
    Cas(PassthroughArgs),
    /// passthrough to the conductor CLI.
    Conductor(PassthroughArgs),
    /// authentication commands for upstream services.
    Auth {
        /// skip remote validation or revocation for this auth action.
        #[arg(long, global = true)]
        offline: bool,
        /// auth subcommand selector.
        #[command(subcommand)]
        command: AuthCommand,
    },
    /// generates shell completion scripts for the `mediapm` CLI.
    Completions {
        /// target shell for completion script generation.
        shell: Shell,
    },
}

/// tool lifecycle and bundled-tool commands.
#[derive(Debug, Subcommand)]
pub enum ToolCommand {
    /// adds one tool requirement entry to `mediapm.ncl` by logical name.
    ///
    /// the tool must appear in the built-in downloader catalog. if a
    /// requirement for this name already exists, the command is a no-op.
    /// after adding, run `tool sync` to download and register the tool.
    Add {
        /// logical tool name (e.g. `yt-dlp`, `ffmpeg`, `deno`, `rsgain`,
        /// `media-tagger`, `sd`).
        name: String,
    },
    /// reconciles desired tool requirements only (no workflow/materialization
    /// run).
    ///
    /// default policy checks remote updates for tag-only selectors unless
    /// `--no-check-tag-updates` is provided.
    Sync(SyncArgs),
    /// lists registered tools and binary status.
    List,
    /// removes one tool requirement entry from `mediapm.ncl`.
    ///
    /// this updates desired tool state only.
    Remove {
        /// logical tool name.
        name: String,
    },
    /// removes one installed tool binary while keeping metadata.
    ///
    /// pass `--metadata` to also remove tool metadata from the machine
    /// document and the tool registry entirely.
    Prune {
        /// immutable tool id.
        id: String,
        /// also remove tool metadata from the machine document and registry.
        #[arg(long)]
        metadata: bool,
    },
    /// runs one managed tool binary directly.
    Run {
        /// immutable tool id or logical tool name.
        tool: String,
        /// trailing arguments passed to the managed tool executable.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// refreshes machine-managed runtime path defaults and dotenv scaffolding.
    RefreshRuntime,
    /// runs the `media-tagger` tool that ships inside the mediapm binary.
    ///
    /// a workflow step spawns exactly this argv as its payload process; there
    /// is no in-process route.
    #[cfg(feature = "media-tagger")]
    MediaTagger(Box<InternalMediaTaggerArgs>),
    /// runs the `media-tag-edit` tool that ships inside the mediapm binary.
    ///
    /// a workflow step spawns exactly this argv as its payload process; there
    /// is no in-process route.
    #[cfg(feature = "media-tag-edit")]
    MediaTagEdit(Box<InternalMediaTagEditArgs>),
}

/// media-source registry commands.
#[derive(Debug, Subcommand)]
pub enum MediaCommand {
    /// adds one media source registered in `mediapm.ncl`.
    Add(Box<MediaAddArgs>),
    /// removes one media source from `mediapm.ncl` by id.
    Remove {
        /// media source id to remove.
        media_id: String,
    },
    /// invalidates cached tool output for a specific media step.
    ///
    /// after invalidation, run `mediapm sync` to regenerate outputs.
    Invalidate(MediaInvalidateArgs),
}

/// arguments for `media add <preset> <source>`.
#[derive(Debug, Args)]
pub struct MediaAddArgs {
    /// preset defining which toolchain to use.
    #[arg(value_enum)]
    pub preset: MediaAddPreset,
    /// media source URL or local file path.
    pub source: String,
    /// optional human-readable title for the media source.
    #[arg(long)]
    pub title: Option<String>,
    /// optional artist name override.
    #[arg(long)]
    pub artist: Option<String>,
    /// optional description for the media source.
    #[arg(long)]
    pub description: Option<String>,
    /// `MusicBrainz` recording identifier.
    #[arg(long)]
    pub musicbrainz_recording_id: Option<String>,
    /// `MusicBrainz` release identifier.
    #[arg(long)]
    pub musicbrainz_release_id: Option<String>,
    /// `MusicBrainz` release-group identifier.
    #[arg(long)]
    pub musicbrainz_release_group_id: Option<String>,
    /// `MusicBrainz` track identifier.
    #[arg(long)]
    pub musicbrainz_track_id: Option<String>,
    /// International Standard Recording Code.
    #[arg(long)]
    pub isrc: Option<String>,
    /// `MusicBrainz` disc ID.
    #[arg(long)]
    pub discid: Option<String>,
    /// International Standard Musical Work Code.
    #[arg(long)]
    pub iswc: Option<String>,
    /// overwrite existing media source if media id already exists.
    #[arg(long)]
    pub overwrite: bool,
    /// insert position for the new entry.
    #[arg(long, default_value = "sorted")]
    pub insert_position: AddInsertPositionArg,
    /// optional album name override.
    #[arg(long)]
    pub album: Option<String>,
    /// ffprobe command path (local preset only).
    #[arg(long)]
    pub ffprobe_command: Option<String>,
}

/// preset for media add operations.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum MediaAddPreset {
    /// use yt-dlp to download and process media.
    YtDlp,
    /// add a local file as a media source.
    Local,
}

/// insertion position for media/hierarchy add operations.
#[derive(Debug, Clone, Copy, Default, ValueEnum)]
pub enum AddInsertPositionArg {
    /// insert in sorted (alphabetical) position.
    #[default]
    Sorted,
    /// insert at the beginning of the list.
    Beginning,
    /// insert at the end of the list.
    End,
}

/// arguments for `media invalidate <media-id> <step-index>`.
///
/// the command sets one marker: the recorded instances of the named step miss
/// the probe, so the next sync re-executes them. `--undo` clears the same
/// marker. `--invalidate-calls` and `--regenerate` stay accepted because they
/// named the two halves of the command that used to differ — clearing recorded
/// progress and queuing the run — and neither half exists any more: there is no
/// progress to clear, and the marker is not a queue.
#[derive(Debug, Args)]
pub struct MediaInvalidateArgs {
    /// media source id that owns the step.
    pub media_id: String,
    /// zero-based step index to mark (or unmark with `--undo`).
    ///
    /// the index addresses this media's own workflow, so marking step 0 here
    /// never marks another media's step 0, even when both workflows number
    /// their steps the same way.
    pub step_index: usize,
    /// clear the marker instead of setting it.
    #[arg(long, conflicts_with_all = ["invalidate_calls", "regenerate"])]
    pub undo: bool,
    /// accepted for compatibility; marking is what this command does.
    #[arg(long)]
    pub invalidate_calls: bool,
    /// accepted for compatibility; marking is what this command does.
    #[arg(long)]
    pub regenerate: bool,
}

/// hierarchy registry commands.
#[derive(Debug, Subcommand)]
pub enum HierarchyCommand {
    /// adds one predefined hierarchy preset entry.
    Add(HierarchyAddArgs),
    /// removes one hierarchy node by media id.
    Remove {
        /// hierarchy preset to remove from.
        #[arg(long, value_enum)]
        preset: Option<HierarchyPresetArg>,
        /// root folder for hierarchy nodes.
        #[arg(long, default_value = "media/")]
        root_folder: String,
        /// media id of the hierarchy node to remove.
        media_id: String,
    },
}

/// arguments for `hierarchy add --preset <preset>`.
#[derive(Debug, Args)]
pub struct HierarchyAddArgs {
    /// predefined hierarchy preset.
    #[arg(value_enum)]
    pub preset: HierarchyPresetArg,
    /// root folder name for hierarchy nodes.
    #[arg(long, default_value = "media/")]
    pub root_folder: String,
    /// overwrite existing hierarchy node.
    #[arg(long)]
    pub overwrite: bool,
    /// insert position for the new entry.
    #[arg(long, default_value = "sorted")]
    pub insert_position: AddInsertPositionArg,
    /// optional media id to associate with the hierarchy node.
    pub media_id: Option<String>,
}

/// hierarchy preset selector with user-friendly names.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum HierarchyPresetArg {
    /// local-file library.
    Local,
    /// yt-dlp channel-based library.
    #[value(name = "yt-dlp")]
    YtDlp,
}

/// global directory management commands.
#[derive(Debug, Subcommand)]
pub enum GlobalCommand {
    /// print global directory paths.
    Path,
    /// creates the global directory layout if absent.
    Init,
    /// tool-cache management commands.
    ToolCache {
        /// tool-cache subcommand selector.
        #[command(subcommand)]
        command: GlobalToolCacheCommand,
    },
}

/// global tool-cache management commands.
#[derive(Debug, Subcommand)]
pub enum GlobalToolCacheCommand {
    /// print tool-cache status information.
    Status,
    /// prune expired entries from the global tool cache.
    Prune,
    /// clear the global tool cache entirely.
    Clear,
}

/// authentication commands for upstream services.
#[derive(Debug, Subcommand)]
pub enum AuthCommand {
    /// log in to a service.
    Login {
        /// service to log in to.
        service: AuthService,
        /// loopback OAuth callback port for the `MusicBrainz` browser flow.
        ///
        /// honoured only for `musicbrainz`; `acoustid` and `github` reject it.
        /// when unset, `MEDIAPM_OAUTH_CALLBACK_PORT` is read, then an ephemeral
        /// loopback port is used.
        #[arg(long = "oauth-callback-port")]
        callback_port: Option<u16>,
    },
    /// report whether a service, or every service, is logged in.
    Status {
        /// service to inspect; omitted reports all of them.
        service: Option<AuthService>,
    },
    /// log out of a service.
    Logout {
        /// service to log out of.
        service: AuthService,
    },
}

/// upstream service an auth command targets.
///
/// declared alphabetically by display label, which is the order `auth --help`
/// and shell completions list; `auth` reports sort by the same label.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum AuthService {
    /// `AcoustID` API keys.
    #[value(name = "acoustid")]
    AcoustId,
    /// `GitHub` personal access token.
    #[value(name = "github")]
    GitHub,
    /// `MusicBrainz` OAuth.
    #[value(name = "musicbrainz")]
    MusicBrainz,
}

/// arguments for `tool media-tagger`.
#[cfg(feature = "media-tagger")]
#[derive(Debug, Args)]
#[expect(clippy::struct_excessive_bools, reason = "media-tagger has many option toggles")]
pub struct InternalMediaTaggerArgs {
    /// input media file path.
    #[arg(short, long, default_value = "")]
    pub input: String,
    /// output file path.
    #[arg(short, long, default_value = "")]
    pub output: String,
    /// sandbox directory (payload-tool mode).
    #[arg(long)]
    pub sandbox: Option<String>,
    /// `AcoustID` endpoint URL.
    #[arg(long, default_value = DEFAULT_ACOUSTID_ENDPOINT)]
    pub acoustid_endpoint: String,
    /// `MusicBrainz` endpoint URL.
    #[arg(long, default_value = DEFAULT_MUSICBRAINZ_ENDPOINT)]
    pub musicbrainz_endpoint: String,
    /// `Cover Art Archive` endpoint URL.
    #[arg(long, default_value = DEFAULT_CAA_ENDPOINT)]
    pub caa_endpoint: String,
    /// cache directory path.
    #[arg(long)]
    pub cache_dir: Option<String>,
    /// path to the exported `cache-media-tagger-network-index/v1.schema.json`
    /// file used to compute the cache index `$schema` reference.
    #[arg(long)]
    pub cache_index_schema_file: Option<String>,
    /// path to the auth.json credential store.
    #[arg(long)]
    pub auth_file: Option<String>,
    /// cache expiry in seconds.
    #[arg(long, default_value_t = DEFAULT_CACHE_EXPIRY_SECONDS as u64)]
    pub cache_expiry_seconds: u64,
    /// whether to use the on-disk metadata cache.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    pub use_cache: bool,
    /// write tags selection expression (all, all,-name, or name,name,...).
    #[arg(long, default_value = "all")]
    pub write_tags: String,
    /// write images selection expression (all, all,-name, or name,name,...).
    #[arg(long, default_value = DEFAULT_WRITE_IMAGES)]
    pub write_images: String,
    /// save images to tags.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_SAVE_IMAGES_TO_TAGS)]
    pub save_images_to_tags: bool,
    /// embed only one front image.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE)]
    pub embed_only_one_front_image: bool,
    /// cover art providers.
    #[arg(long, default_value_t = DEFAULT_CA_PROVIDERS.to_string())]
    pub ca_providers: String,
    /// CAA image size.
    #[arg(long, default_value_t = DEFAULT_CAA_IMAGE_SIZE.to_string())]
    pub caa_image_size: String,
    /// restrict CAA entries to approved-only.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_CAA_APPROVED_ONLY)]
    pub caa_approved_only: bool,
    /// preserve existing embedded images and attachments.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_PRESERVE_EXISTING_IMAGES)]
    pub preserve_existing_images: bool,
    /// global tags to delete before applying (`all` or comma list).
    #[arg(long)]
    pub delete_tags: Option<String>,
    /// per-stream Matroska tags/blocks to delete before applying (`all` or comma list).
    #[arg(long)]
    pub delete_stream_tags: Option<String>,
    /// enable tag writing.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_ENABLE_TAG_SAVING)]
    pub enable_tag_saving: bool,
    /// enable rating tag emission.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_ENABLE_RATINGS)]
    pub enable_ratings: bool,
    /// release relationship processing.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_RELEASE_ARS)]
    pub release_ars: bool,
    /// track-level relationship processing.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_TRACK_ARS)]
    pub track_ars: bool,
    /// enable genre tag generation.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_USE_GENRES)]
    pub use_genres: bool,
    /// restrict genres to the authenticated user's own genres and tags.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_ONLY_MY_GENRES)]
    pub only_my_genres: bool,
    /// use artist genres as a fallback when track/album/release-group genres are empty.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_ARTISTS_GENRES)]
    pub artists_genres: bool,
    /// keep the artist-genre fallback for recordings with no release (mediapm
    /// divergence; false matches Picard).
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_STANDALONE_ARTIST_GENRES)]
    pub standalone_artist_genres: bool,
    /// use folksonomy tags as the merged genre source.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_FOLKSONOMY_TAGS)]
    pub folksonomy_tags: bool,
    /// maximum number of genre tags to emit.
    #[arg(long, default_value_t = DEFAULT_MAX_GENRES)]
    pub max_genres: usize,
    /// minimum genre usage percentage relative to the top genre.
    #[arg(long, default_value_t = DEFAULT_MIN_GENRE_USAGE)]
    pub min_genre_usage: u8,
    /// newline-delimited genre filter patterns.
    #[arg(long, default_value = DEFAULT_GENRES_FILTER, allow_hyphen_values = true)]
    pub genres_filter: String,
    /// separator used to join genre values; empty emits multi-value tags.
    #[arg(long, default_value = DEFAULT_JOIN_GENRES, allow_hyphen_values = true)]
    pub join_genres: String,
    /// allow `MusicBrainz` login-gated features when credentials are available.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ)]
    pub enable_logged_in_features_musicbrainz: bool,
    /// allow `AcoustID` login-gated features when credentials are available.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID)]
    pub enable_logged_in_features_acoustid: bool,
    /// include `MusicBrainz` user genres when available.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    pub include_user_genres: bool,
    /// include `MusicBrainz` user ratings when available.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    pub include_user_ratings: bool,
    /// include `MusicBrainz` user collections when available.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    pub include_user_collections: bool,
    /// include `MusicBrainz` user tags when available.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    pub include_user_tags: bool,
    /// cover art slot count.
    #[arg(long, default_value_t = DEFAULT_COVER_ART_SLOT_COUNT)]
    pub cover_art_slot_count: usize,
    /// `MusicBrainz` recording identifier.
    #[arg(long)]
    pub musicbrainz_recording_id: Option<String>,
    /// `MusicBrainz` release identifier.
    #[arg(long)]
    pub musicbrainz_release_id: Option<String>,
    /// `MusicBrainz` release-group identifier.
    #[arg(long)]
    pub musicbrainz_release_group_id: Option<String>,
    /// `MusicBrainz` track identifier.
    #[arg(long)]
    pub musicbrainz_track_id: Option<String>,
    /// International Standard Recording Code.
    #[arg(long)]
    pub isrc: Option<String>,
    /// `MusicBrainz` disc ID.
    #[arg(long)]
    pub discid: Option<String>,
    /// International Standard Musical Work Code.
    #[arg(long)]
    pub iswc: Option<String>,
}

/// arguments for `tool media-tag-edit`.
#[cfg(feature = "media-tag-edit")]
#[derive(Debug, Args)]
pub struct InternalMediaTagEditArgs {
    /// sandbox directory (payload-tool mode). when set, the other `--*_content`
    /// flags name files relative to this directory.
    #[arg(long)]
    pub sandbox: Option<String>,
    /// input content file, relative to `--sandbox` (payload-tool mode).
    #[arg(long)]
    pub input_content: Option<String>,
    /// cover-art content file, relative to `--sandbox` (payload-tool mode).
    #[arg(long)]
    pub cover_art_content: Option<String>,
    /// action (`apply`, `export_ffmetadata`, `apply_ffmetadata`).
    #[arg(long)]
    pub action: Option<String>,
    /// ffmetadata content file, relative to `--sandbox` (payload-tool mode).
    #[arg(long)]
    pub ffmetadata_content: Option<String>,
    /// extra metadata key=value lines (payload-tool mode).
    #[arg(long)]
    pub metadata: Option<String>,

    /// input media file path (manual mode).
    #[arg(short, long)]
    pub input: Option<String>,
    /// tag payload JSON file path (apply mode, manual mode).
    #[arg(long)]
    pub payload: Option<String>,
    /// ffmetadata file path. read for apply-ffmetadata; written for `--export` (manual mode).
    #[arg(long)]
    pub ffmetadata: Option<String>,
    /// output file path. defaults to the input for apply modes.
    #[arg(short, long)]
    pub output: Option<String>,
    /// export tags from the input as an ffmetadata document.
    #[arg(long)]
    pub export: bool,
    /// Matroska `SimpleTag` name normalization (`strict` or `preserve`).
    #[arg(long, default_value = "strict")]
    pub tag_name_policy: String,
    /// global tags to delete before applying the payload (`all` or comma list).
    #[arg(long)]
    pub delete_tags: Option<String>,
    /// per-stream Matroska tags/blocks to delete before applying (`all` or comma list).
    #[arg(long)]
    pub delete_stream_tags: Option<String>,
}

/// generic passthrough argument holder.
#[derive(Debug, Args)]
pub struct PassthroughArgs {
    /// trailing passthrough arguments.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub args: Vec<String>,
}

/// optional recheck policy override flags for sync commands.
#[derive(Debug, Args, Clone, Copy, Default)]
pub struct RecheckPolicyArgs {
    /// force re-resolve all version selectors from remote sources.
    #[arg(long, conflicts_with = "no_force_re_resolve")]
    pub force_re_resolve: bool,
    /// use cached metadata; do not force re-resolve.
    #[arg(long)]
    pub no_force_re_resolve: bool,
}

/// optional verify-materialization override flags for sync commands.
#[derive(Debug, Args, Clone, Copy, Default)]
pub struct VerifyMaterializationArgs {
    /// enables materialization verification.
    #[arg(long, conflicts_with = "no_verify_materialization")]
    pub verify_materialization: bool,
    /// disables materialization verification.
    #[arg(long)]
    pub no_verify_materialization: bool,
}

impl VerifyMaterializationArgs {
    /// Resolves effective verify-materialization policy using command-specific
    /// default.
    #[must_use]
    pub fn resolve(self, default_value: bool) -> bool {
        if self.verify_materialization {
            true
        } else if self.no_verify_materialization {
            false
        } else {
            default_value
        }
    }
}

/// One phase a `mediapm sync` can run.
///
/// The values are the `--only` vocabulary: `tools`, `workflow`, and
/// `materialize`. The library has its own enum for the same three phases, and
/// the binary maps this one onto it, because this crate cannot name library
/// types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncStep {
    /// Tool provisioning and removal.
    Tools,
    /// Managed-workflow execution.
    Workflow,
    /// Hierarchy materialization.
    Materialize,
}

/// Parses one `--only` value, trimming the whitespace a comma list leaves.
///
/// Trimming is the chosen spelling for `--only tools, workflow`: the value is
/// the step name with surrounding space, not a different step. An empty value
/// is rejected like any other unknown one, so `--only ""` cannot quietly mean
/// "no selection".
fn parse_sync_step(value: &str) -> Result<SyncStep, String> {
    match value.trim() {
        "tools" => Ok(SyncStep::Tools),
        "workflow" => Ok(SyncStep::Workflow),
        "materialize" => Ok(SyncStep::Materialize),
        other => {
            Err(format!("invalid step '{other}': expected one of tools, workflow, materialize"))
        }
    }
}

/// arguments for top-level `mediapm sync`.
#[derive(Debug, Args, Clone, Default)]
pub struct SyncArgs {
    /// optional override for tool recheck policy.
    #[command(flatten)]
    pub recheck_policy: RecheckPolicyArgs,
    /// optional override for materialization verification.
    #[command(flatten)]
    pub verify_materialization: VerifyMaterializationArgs,
    /// run only the named steps, repeatable and comma-separated.
    ///
    /// values are `tools`, `workflow`, and `materialize`; whitespace around a
    /// comma is trimmed. omitting the flag runs every step. repeating a step is
    /// harmless.
    #[arg(long, value_delimiter = ',', value_parser = parse_sync_step)]
    pub only: Vec<SyncStep>,
    /// suppress all progress bar output (for headless/scripted use).
    #[arg(long, env = crate::env_registry::names::MEDIAPM_NO_PROGRESS)]
    pub no_progress: bool,
    /// repin every managed workflow step to the active tool deployment.
    ///
    /// a step whose work is unchanged keeps its previous tool deployment by
    /// default, so a tool upgrade alone rewrites nothing. this flag drops that
    /// reuse hypothesis for every step, rewrites each to the active tool id, and
    /// thereby derives a new instance key.
    #[arg(long)]
    pub repin_tools: bool,
}

/// Builds the `mediapm` command tree.
///
/// This is the definition a build script renders completion scripts from, and
/// the binary parses with the same types, so the two cannot describe different
/// commands. The name is pinned on [`Cli`] because clap would otherwise derive
/// it from this crate's package name.
///
/// The return type is spelled `clap::Command` rather than imported, because
/// this module also defines a [`Command`] of its own.
#[must_use]
pub fn command() -> clap::Command {
    Cli::command()
}

#[cfg(test)]
mod auth_shape_tests {
    use clap::Parser;

    use crate::{AuthCommand, AuthService, Cli, Command};

    #[test]
    fn auth_takes_the_action_before_the_service() {
        let cli = Cli::parse_from(["mediapm", "auth", "login", "musicbrainz"]);
        let Command::Auth { offline, command } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(!offline);
        assert!(matches!(
            command,
            AuthCommand::Login { service: AuthService::MusicBrainz, callback_port: None }
        ));
    }

    #[test]
    fn auth_status_accepts_no_service_and_parses_to_none() {
        let cli = Cli::parse_from(["mediapm", "auth", "status"]);
        let Command::Auth { command, .. } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(
            matches!(command, AuthCommand::Status { service: None }),
            "a bare status must target every service: {command:?}"
        );
    }

    #[test]
    fn auth_status_still_accepts_one_service() {
        let cli = Cli::parse_from(["mediapm", "auth", "status", "acoustid"]);
        let Command::Auth { command, .. } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::AcoustId) }));
    }

    #[test]
    fn auth_login_and_logout_still_require_a_service() {
        for action in ["login", "logout"] {
            let error = Cli::try_parse_from(["mediapm", "auth", action])
                .expect_err("login and logout name one service");
            assert_eq!(error.kind(), clap::error::ErrorKind::MissingRequiredArgument, "{action}");
        }
    }

    /// D17: brand service names are pinned as wire/CLI values.
    #[test]
    fn auth_service_wire_names_are_pinned() {
        let musicbrainz = Cli::parse_from(["mediapm", "auth", "status", "musicbrainz"]);
        let Command::Auth { command, .. } = musicbrainz.command else {
            panic!("auth subcommand expected");
        };
        assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::MusicBrainz) }));

        let acoustid = Cli::parse_from(["mediapm", "auth", "status", "acoustid"]);
        let Command::Auth { command, .. } = acoustid.command else {
            panic!("auth subcommand expected");
        };
        assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::AcoustId) }));

        let github = Cli::parse_from(["mediapm", "auth", "status", "github"]);
        let Command::Auth { command, .. } = github.command else {
            panic!("auth subcommand expected");
        };
        assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::GitHub) }));

        for bad in ["music-brainz", "acoust_id", "acoust-id", "git-hub", "github."] {
            let err = Cli::try_parse_from(["mediapm", "auth", "status", bad])
                .expect_err("wrong brand form must be rejected");
            assert_eq!(err.kind(), clap::error::ErrorKind::InvalidValue, "{bad}");
        }
    }

    #[test]
    fn auth_trailing_offline_flag_is_parsed() {
        let cli = Cli::parse_from(["mediapm", "auth", "status", "--offline"]);
        let Command::Auth { offline, command } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(offline);
        assert!(matches!(command, AuthCommand::Status { service: None }));

        let cli = Cli::parse_from(["mediapm", "auth", "status", "acoustid", "--offline"]);
        let Command::Auth { offline, command } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(offline);
        assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::AcoustId) }));

        let cli = Cli::parse_from(["mediapm", "auth", "login", "acoustid", "--offline"]);
        let Command::Auth { offline, command } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(offline);
        assert!(matches!(
            command,
            AuthCommand::Login { service: AuthService::AcoustId, callback_port: None }
        ));

        let cli = Cli::parse_from(["mediapm", "auth", "logout", "acoustid", "--offline"]);
        let Command::Auth { offline, command } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(offline);
        assert!(matches!(command, AuthCommand::Logout { service: AuthService::AcoustId }));
    }

    #[test]
    fn auth_rejects_the_retired_service_first_order() {
        let error = Cli::try_parse_from(["mediapm", "auth", "musicbrainz", "login"])
            .expect_err("the service-first order is not a command");
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidSubcommand);
    }

    #[test]
    fn auth_login_parses_callback_port_for_musicbrainz() {
        let cli = Cli::parse_from([
            "mediapm",
            "auth",
            "login",
            "musicbrainz",
            "--oauth-callback-port",
            "49312",
        ]);
        let Command::Auth { command, .. } = cli.command else {
            panic!("auth subcommand expected");
        };
        assert!(matches!(
            command,
            AuthCommand::Login { service: AuthService::MusicBrainz, callback_port: Some(49312) }
        ));
    }

    #[test]
    fn auth_login_rejects_a_bad_callback_port_value() {
        let error = Cli::try_parse_from([
            "mediapm",
            "auth",
            "login",
            "musicbrainz",
            "--oauth-callback-port",
            "not-a-port",
        ])
        .expect_err("a bad callback port must be rejected");
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    /// I16: clap parses `--oauth-callback-port` on the login subcommand for any
    /// service. Dispatch rejection for `AcoustID` is by-design not testable in
    /// this crate because `mediapm-cli` is a definition-only crate (no storage,
    /// no I/O, no dispatch; see the crate doc). This test pins the parse side
    /// and the exact command shape that `mediapm` dispatch consumes; the
    /// dispatch rejection is pinned in
    /// `mediapm::auth::cli::tests::run_rejects_callback_port_for_acoustid_login`
    /// and
    /// `mediapm::auth::service::tests::endpoint_overrides_run_rejects_callback_port_for_acoustid_login`.
    #[test]
    fn auth_login_parses_callback_port_for_acoustid_dispatch_by_design_in_mediapm() {
        let cli = Cli::parse_from([
            "mediapm",
            "auth",
            "login",
            "acoustid",
            "--oauth-callback-port",
            "49312",
        ]);
        let Command::Auth { command, .. } = cli.command else {
            panic!("auth subcommand expected");
        };
        // Parse pin: the CLI carries the port through to dispatch.
        assert!(matches!(
            command,
            AuthCommand::Login { service: AuthService::AcoustId, callback_port: Some(49312) }
        ));
        // By-design pin: mediapm-cli exposes no dispatch API; dispatch is owned
        // by `mediapm::auth::cli::run` / `mediapm::auth::service`, which reject
        // this shape for AcoustID (pinned by the tests named in the doc above).
        let crate_doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/lib.rs"));
        assert!(
            crate_doc.contains("no storage, no I/O, no dispatch"),
            "I16 by-design: mediapm-cli must remain definition-only; if dispatch was added, \
             move the dispatch-rejection test into this crate"
        );
    }

    #[test]
    fn media_add_parses_identifier_flags() {
        let cli = Cli::parse_from([
            "mediapm",
            "media",
            "add",
            "local",
            "/tmp/a.flac",
            "--musicbrainz-recording-id",
            "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae",
            "--musicbrainz-release-id",
            "e2b7e8c6-7f8a-4f8e-9b1a-2b3c4d5e6f70",
            "--isrc",
            "USRC17607839",
        ]);
        let Command::Media { command } = cli.command else {
            panic!("media subcommand expected");
        };
        let crate::MediaCommand::Add(args) = command else {
            panic!("media add expected");
        };
        assert_eq!(
            args.musicbrainz_recording_id.as_deref(),
            Some("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae")
        );
        assert_eq!(
            args.musicbrainz_release_id.as_deref(),
            Some("e2b7e8c6-7f8a-4f8e-9b1a-2b3c4d5e6f70")
        );
        assert_eq!(args.isrc.as_deref(), Some("USRC17607839"));
    }

    #[cfg(feature = "media-tag-edit")]
    #[test]
    fn builtin_media_tag_edit_parses_tag_name_policy() {
        let cli = Cli::parse_from([
            "mediapm",
            "tool",
            "media-tag-edit",
            "--input",
            "in.mkv",
            "--payload",
            "p.json",
            "--tag-name-policy",
            "preserve",
        ]);
        let Command::Tool { command } = cli.command else {
            panic!("tool subcommand expected");
        };
        let crate::ToolCommand::MediaTagEdit(args) = command else {
            panic!("media-tag-edit subcommand expected");
        };
        assert_eq!(args.tag_name_policy, "preserve");

        let default = Cli::parse_from([
            "mediapm",
            "tool",
            "media-tag-edit",
            "--input",
            "in.mkv",
            "--payload",
            "p.json",
        ]);
        let Command::Tool { command } = default.command else {
            panic!("tool subcommand expected");
        };
        let crate::ToolCommand::MediaTagEdit(args) = command else {
            panic!("media-tag-edit subcommand expected");
        };
        assert_eq!(args.tag_name_policy, "strict");
    }
}

#[cfg(test)]
mod sync_only_tests {
    use clap::Parser;

    use crate::{Cli, Command, SyncStep};

    /// Parses one `mediapm sync` invocation and returns its `--only` values.
    fn only_values(argv: &[&str]) -> Vec<SyncStep> {
        let mut full = vec!["mediapm", "sync"];
        full.extend_from_slice(argv);
        let cli = Cli::parse_from(full);
        let Command::Sync(sync) = cli.command else {
            panic!("sync subcommand expected");
        };
        sync.only
    }

    /// One step is one value.
    #[test]
    fn only_parses_a_single_step() {
        assert_eq!(only_values(&["--only", "tools"]), vec![SyncStep::Tools]);
    }

    /// A comma list is one flag carrying several steps.
    #[test]
    fn only_parses_a_comma_separated_list() {
        assert_eq!(
            only_values(&["--only", "tools,workflow"]),
            vec![SyncStep::Tools, SyncStep::Workflow]
        );
    }

    /// Repeating the flag accumulates instead of replacing.
    #[test]
    fn only_accumulates_across_repeats() {
        assert_eq!(
            only_values(&["--only", "tools", "--only", "workflow"]),
            vec![SyncStep::Tools, SyncStep::Workflow]
        );
    }

    /// No flag is the empty selection, which the service reads as every step.
    #[test]
    fn only_defaults_to_no_explicit_selection() {
        assert_eq!(only_values(&[]), Vec::new());
    }

    /// Whitespace around a comma is trimmed, not rejected: the same list
    /// spelled with a space is the same selection.
    #[test]
    fn only_trims_whitespace_around_commas() {
        assert_eq!(
            only_values(&["--only", "tools, workflow"]),
            vec![SyncStep::Tools, SyncStep::Workflow]
        );
    }

    /// An unknown step names all three valid values in the error.
    #[test]
    fn only_rejects_an_unknown_step_naming_the_valid_ones() {
        let error = Cli::try_parse_from(["mediapm", "sync", "--only", "nope"])
            .expect_err("an unknown step must fail");
        let message = error.to_string();
        for valid in ["tools", "workflow", "materialize"] {
            assert!(message.contains(valid), "the error must name '{valid}': {message}");
        }
    }

    /// An empty value fails too; it is not "no selection".
    #[test]
    fn only_rejects_an_empty_step() {
        let error = Cli::try_parse_from(["mediapm", "sync", "--only", ""])
            .expect_err("an empty step must fail");
        let message = error.to_string();
        for valid in ["tools", "workflow", "materialize"] {
            assert!(message.contains(valid), "the error must name '{valid}': {message}");
        }
    }

    /// The vocabulary is case-sensitive: `Tools` is not `tools`.
    #[test]
    fn only_rejects_a_miscased_step() {
        let error = Cli::try_parse_from(["mediapm", "sync", "--only", "Tools"])
            .expect_err("a miscased step must fail");
        let message = error.to_string();
        for valid in ["tools", "workflow", "materialize"] {
            assert!(message.contains(valid), "the error must name '{valid}': {message}");
        }
    }

    /// A trailing comma leaves an empty step, which is rejected like any other
    /// empty value; it is not silently dropped.
    #[test]
    fn only_rejects_a_trailing_comma() {
        let error = Cli::try_parse_from(["mediapm", "sync", "--only", "tools,"])
            .expect_err("a trailing comma must not be ignored");
        let message = error.to_string();
        for valid in ["tools", "workflow", "materialize"] {
            assert!(message.contains(valid), "the error must name '{valid}': {message}");
        }
    }
}

#[cfg(test)]
mod ttl_flag_tests {
    use std::sync::Mutex;

    use clap::{CommandFactory, Parser};

    use crate::Cli;

    /// Serializes the tests that touch the TTL environment variables, since
    /// the environment is process-global and `cargo test` runs them in threads.
    /// (`nextest` isolates each test in its own process, so this only matters
    /// for the plain runner.)
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    /// Restores one environment variable on every exit path.
    struct EnvRestore(&'static str, Option<std::ffi::OsString>);

    impl EnvRestore {
        fn capture(name: &'static str) -> Self {
            Self(name, std::env::var_os(name))
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: every test using this guard holds `ENV_LOCK` for its
            // whole body, so no other test thread reads or writes env.
            unsafe {
                match &self.1 {
                    Some(value) => std::env::set_var(self.0, value),
                    None => std::env::remove_var(self.0),
                }
            }
        }
    }

    /// The four user cache timing variables, in field order.
    const USER_TTL_ENV: [(&str, &str); 4] = [
        ("user_cache_entry_ttl_seconds", "MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS"),
        ("user_tool_content_cache_ttl_seconds", "MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS"),
        ("user_tool_metadata_cache_ttl_seconds", "MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS"),
        ("user_cache_prune_interval_seconds", "MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS"),
    ];

    /// Every user cache timing flag is a run-wide option accepted before the
    /// subcommand.
    #[test]
    fn ttl_flags_parse_before_the_subcommand() {
        let cli = Cli::try_parse_from([
            "mediapm",
            "--user-cache-entry-ttl-seconds",
            "60",
            "--user-tool-content-cache-ttl-seconds",
            "90",
            "--user-tool-metadata-cache-ttl-seconds",
            "70",
            "--user-cache-prune-interval-seconds",
            "80",
            "--provisioned-tool-ttl-seconds",
            "120",
            "sync",
        ])
        .expect("every TTL flag parses ahead of the subcommand");
        assert_eq!(cli.user_cache_entry_ttl_seconds, Some(60));
        assert_eq!(cli.user_tool_content_cache_ttl_seconds, Some(90));
        assert_eq!(cli.user_tool_metadata_cache_ttl_seconds, Some(70));
        assert_eq!(cli.user_cache_prune_interval_seconds, Some(80));
        assert_eq!(cli.provisioned_tool_ttl_seconds, Some(120));
    }

    /// Absent flags stay `None`, which the caller resolves to the user config
    /// document; they are not defaulted here, so `0` remains distinguishable.
    #[test]
    fn ttl_flags_default_to_unset() {
        let _env = ENV_LOCK.lock().expect("env lock");
        let guards: Vec<_> = USER_TTL_ENV
            .iter()
            .map(|(_, name)| EnvRestore::capture(name))
            .chain(std::iter::once(EnvRestore::capture("MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS")))
            .collect();
        // SAFETY: `ENV_LOCK` is held and every guard restores its variable.
        unsafe {
            for (_, name) in USER_TTL_ENV {
                std::env::remove_var(name);
            }
            std::env::remove_var("MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS");
        }
        let cli = Cli::try_parse_from(["mediapm", "sync"]).expect("sync parses");
        assert_eq!(cli.user_cache_entry_ttl_seconds, None);
        assert_eq!(cli.user_tool_content_cache_ttl_seconds, None);
        assert_eq!(cli.user_tool_metadata_cache_ttl_seconds, None);
        assert_eq!(cli.user_cache_prune_interval_seconds, None);
        assert_eq!(cli.provisioned_tool_ttl_seconds, None);
        drop(guards);
    }

    /// The precedence table for every TTL is CLI > env > (for the four cache
    /// timings) the user config document, or > the document (for the provision
    /// TTL): clap reads the environment into the same field, and an explicit
    /// flag wins over it; the document is applied later, never by the CLI
    /// definition. An invalid environment value fails at parse exactly like an
    /// invalid flag.
    #[test]
    fn ttl_precedence_is_cli_over_env() {
        let _env = ENV_LOCK.lock().expect("env lock");
        let guards: Vec<_> = USER_TTL_ENV
            .iter()
            .map(|(_, name)| EnvRestore::capture(name))
            .chain(std::iter::once(EnvRestore::capture("MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS")))
            .collect();
        // SAFETY: `ENV_LOCK` is held and the guards restore every variable.
        unsafe {
            std::env::set_var("MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS", "60");
            std::env::set_var("MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS", "90");
            std::env::set_var("MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS", "70");
            std::env::set_var("MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS", "80");
            std::env::set_var("MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS", "180");
        }

        let from_env = Cli::try_parse_from(["mediapm", "sync"]).expect("env-backed TTLs parse");
        assert_eq!(
            (
                from_env.user_cache_entry_ttl_seconds,
                from_env.user_tool_content_cache_ttl_seconds,
                from_env.user_tool_metadata_cache_ttl_seconds,
                from_env.user_cache_prune_interval_seconds,
                from_env.provisioned_tool_ttl_seconds,
            ),
            (Some(60), Some(90), Some(70), Some(80), Some(180)),
            "the environment supplies the value when no flag does"
        );

        let from_cli = Cli::try_parse_from([
            "mediapm",
            "--user-cache-entry-ttl-seconds",
            "120",
            "--user-tool-content-cache-ttl-seconds",
            "240",
            "--user-tool-metadata-cache-ttl-seconds",
            "360",
            "--user-cache-prune-interval-seconds",
            "480",
            "--provisioned-tool-ttl-seconds",
            "600",
            "sync",
        ])
        .expect("flags win over env");
        assert_eq!(
            (
                from_cli.user_cache_entry_ttl_seconds,
                from_cli.user_tool_content_cache_ttl_seconds,
                from_cli.user_tool_metadata_cache_ttl_seconds,
                from_cli.user_cache_prune_interval_seconds,
                from_cli.provisioned_tool_ttl_seconds,
            ),
            (Some(120), Some(240), Some(360), Some(480), Some(600)),
            "an explicit flag beats the environment"
        );

        // SAFETY: `ENV_LOCK` is still held; the guards restore the value.
        unsafe { std::env::set_var("MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS", "not-a-number") };
        let error = Cli::try_parse_from(["mediapm", "sync"]).expect_err("an invalid env TTL fails");
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        drop(guards);
    }

    /// `0` is a real TTL (every entry stale), not "unset".
    #[test]
    fn ttl_flags_accept_zero() {
        let cli = Cli::try_parse_from([
            "mediapm",
            "--user-cache-entry-ttl-seconds",
            "0",
            "--user-tool-content-cache-ttl-seconds",
            "0",
            "--user-tool-metadata-cache-ttl-seconds",
            "0",
            "--user-cache-prune-interval-seconds",
            "0",
            "--provisioned-tool-ttl-seconds",
            "0",
            "sync",
        ])
        .expect("zero is a valid TTL");
        assert_eq!(cli.user_cache_entry_ttl_seconds, Some(0));
        assert_eq!(cli.user_tool_content_cache_ttl_seconds, Some(0));
        assert_eq!(cli.user_tool_metadata_cache_ttl_seconds, Some(0));
        assert_eq!(cli.user_cache_prune_interval_seconds, Some(0));
        assert_eq!(cli.provisioned_tool_ttl_seconds, Some(0));
    }

    /// Invalid values fail at clap parse: a TTL is a non-negative integer.
    #[test]
    fn ttl_flags_reject_invalid_values() {
        for flag in [
            "--user-cache-entry-ttl-seconds",
            "--user-tool-content-cache-ttl-seconds",
            "--user-tool-metadata-cache-ttl-seconds",
            "--user-cache-prune-interval-seconds",
            "--provisioned-tool-ttl-seconds",
        ] {
            for bad in ["-1", "1.5", "abc", ""] {
                let assignment = format!("{flag}={bad}");
                let error = Cli::try_parse_from(["mediapm", &assignment, "sync"])
                    .expect_err(&format!("{flag} {bad:?} must fail"));
                assert_eq!(
                    error.kind(),
                    clap::error::ErrorKind::ValueValidation,
                    "{flag} {bad:?} must be a value error: {error}"
                );
            }
        }
    }

    /// The old cache TTL flags are gone with no aliases or backcompat.
    #[test]
    fn the_old_cache_ttl_flags_are_rejected() {
        for flag in ["--metadata-cache-ttl-seconds", "--content-cache-ttl-seconds"] {
            let error = Cli::try_parse_from(["mediapm", flag, "60", "sync"])
                .expect_err(&format!("{flag} must no longer exist"));
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "{flag} must be an unknown argument: {error}"
            );
        }
    }

    /// Each flag reads its documented environment variable; `clap` then ranks
    /// CLI over env, which is why the resolver receives one `Option` per TTL.
    #[test]
    fn ttl_flags_read_their_env_names() {
        let command = Cli::command();
        for (flag, variable) in USER_TTL_ENV.into_iter().chain(std::iter::once((
            "provisioned_tool_ttl_seconds",
            "MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS",
        ))) {
            let arg = command
                .get_arguments()
                .find(|candidate| candidate.get_id().as_str() == flag)
                .unwrap_or_else(|| panic!("the mediapm CLI declares no {flag}"));
            assert_eq!(
                arg.get_env().and_then(|env| env.to_str()),
                Some(variable),
                "{flag} must read {variable}"
            );
        }
    }
}

#[cfg(all(test, feature = "media-tagger"))]
mod media_tagger_arg_tests {
    use clap::{CommandFactory, Parser};

    use crate::{Cli, Command, ToolCommand};

    /// The sandbox/step cache-index schema path is a first-class CLI option so the
    /// workflow's `--cache-index-schema-file` binding parses (regression: exit 2
    /// "unexpected argument '--cache-index-schema-file'").
    #[test]
    fn media_tagger_accepts_cache_index_schema_file_flag() {
        let cli = Cli::try_parse_from([
            "mediapm",
            "tool",
            "media-tagger",
            "--input",
            "in.mkv",
            "--output",
            "out.ffmeta",
            "--cache-index-schema-file",
            "/tmp/cache-media-tagger-network-index/v1.schema.json",
        ])
        .expect("media-tagger must accept --cache-index-schema-file");
        let Command::Tool { command } = cli.command else {
            panic!("expected tool command");
        };
        let ToolCommand::MediaTagger(args) = command else {
            panic!("expected media-tagger command");
        };
        assert_eq!(
            args.cache_index_schema_file.as_deref(),
            Some("/tmp/cache-media-tagger-network-index/v1.schema.json")
        );
    }

    /// The absent flag stays unset so env/default precedence is applied by the
    /// runtime, not by clap.
    #[test]
    fn media_tagger_cache_index_schema_file_defaults_to_unset() {
        let cli = Cli::try_parse_from([
            "mediapm",
            "tool",
            "media-tagger",
            "--input",
            "in.mkv",
            "--output",
            "out.ffmeta",
        ])
        .expect("baseline media-tagger args must parse");
        let Command::Tool { command } = cli.command else {
            panic!("expected tool command");
        };
        let ToolCommand::MediaTagger(args) = command else {
            panic!("expected media-tagger command");
        };
        assert_eq!(args.cache_index_schema_file, None);
    }

    /// The rendered help names the flag and its schema purpose.
    #[test]
    fn media_tagger_help_mentions_cache_index_schema_file() {
        let mut command = Cli::command();
        let tool = command
            .find_subcommand_mut("tool")
            .expect("tool subcommand")
            .find_subcommand_mut("media-tagger")
            .expect("media-tagger subcommand");
        let mut help = Vec::new();
        tool.write_long_help(&mut help).expect("render help");
        let help = String::from_utf8(help).expect("utf8 help");
        assert!(
            help.contains("--cache-index-schema-file"),
            "help must mention --cache-index-schema-file: {help}"
        );
        assert!(
            help.contains("cache-media-tagger-network-index"),
            "help must describe the cache index schema file: {help}"
        );
    }
}
