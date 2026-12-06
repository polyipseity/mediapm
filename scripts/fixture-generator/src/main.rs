use std::path::PathBuf;

use anyhow::Context as _;
use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "fixture-generator", about = "Generate committed test fixtures for mediapm")]
struct Cli {
    #[command(subcommand)]
    command: CommandName,
}

#[derive(Debug, Subcommand)]
enum CommandName {
    /// Silent FLAC fixture used by media-tag-edit tests (generated at test time, not committed).
    SilentFlac { path: PathBuf },
    /// Silent MP3 fixture used by media-tag-edit tests (generated at test time, not committed).
    SilentMp3 { path: PathBuf },
    /// Silent M4A fixture used by media-tag-edit tests (generated at test time, not committed).
    SilentM4a { path: PathBuf },
    /// Silent MKV fixture used by media-tag-edit tests (generated at test time, not committed).
    SilentMkv { path: PathBuf },
    /// Committed demo.mkv: 640x360 H.264 + AAC stereo 44.1kHz ~3s, <= ~61 KiB. Source: Internet Archive NeverGonnaGiveYouUp4K.mp4.
    DemoMkv {
        #[arg(default_value = "src/mediapm/tests/fixtures/media/demo.mkv")]
        path: PathBuf,
    },
    /// Committed sample-av.mp4: 320x240 H.264 yuv420p + AAC mono 48kHz ~1s, 25000 bytes. Source: ffmpeg lavfi.
    SampleAvMp4 {
        #[arg(default_value = "src/mediapm/tests/fixtures/media/sample-av.mp4")]
        path: PathBuf,
    },
    /// Committed crc-tags.mkv: silent Matroska with valid Tags-level and nested Tag CRC32 elements.
    CrcTagsMkv {
        #[arg(default_value = "src/mediapm/tests/fixtures/media/crc-tags.mkv")]
        path: PathBuf,
    },
    /// Generate all committed fixtures.
    All,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let env = fixture_generator::host_env_pairs();
    match cli.command {
        CommandName::SilentFlac { path } => fixture_generator::write_silent_flac(&path, &env),
        CommandName::SilentMp3 { path } => fixture_generator::write_silent_mp3(&path, &env),
        CommandName::SilentM4a { path } => fixture_generator::write_silent_m4a(&path, &env),
        CommandName::SilentMkv { path } => fixture_generator::write_silent_mkv(&path, &env),
        CommandName::DemoMkv { path } => fixture_generator::write_demo_mkv(&path, &env),
        CommandName::SampleAvMp4 { path } => fixture_generator::write_sample_av_mp4(&path, &env),
        CommandName::CrcTagsMkv { path } => fixture_generator::write_crc_tags_mkv(&path, &env)?,
        CommandName::All => {
            std::fs::create_dir_all("src/mediapm/tests/fixtures/media")
                .context("create fixture dir")?;
            fixture_generator::write_demo_mkv(
                PathBuf::from("src/mediapm/tests/fixtures/media/demo.mkv").as_path(),
                &env,
            );
            fixture_generator::write_sample_av_mp4(
                PathBuf::from("src/mediapm/tests/fixtures/media/sample-av.mp4").as_path(),
                &env,
            );
            fixture_generator::write_crc_tags_mkv(
                PathBuf::from("src/mediapm/tests/fixtures/media/crc-tags.mkv").as_path(),
                &env,
            )?;
        }
    }
    Ok(())
}
