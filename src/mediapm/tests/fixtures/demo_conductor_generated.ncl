# ===========================================================================
# GENERATED FILE - DO NOT EDIT
#
# This document is machine-generated and rewritten in full on every sync.
# Manual edits are overwritten and lost.
#
# User-owned configuration belongs in your hand-edited document
# (`mediapm.conductor.ncl` in mediapm workspaces, `conductor.ncl` in
# standalone mediapm-conductor).
# ===========================================================================
{
  external_data = {
    "blake3:1111111111111111111111111111111111111111111111111111111111111111" = {
      description = m%%"
managed tool content root for media-tagger
"%%,
      hash = "blake3:1111111111111111111111111111111111111111111111111111111111111111",
      save = true,
    },
    "blake3:2222222222222222222222222222222222222222222222222222222222222222" = {
      description = m%%"
managed tool content root for media-tag-edit
"%%,
      hash = "blake3:2222222222222222222222222222222222222222222222222222222222222222",
      save = true,
    },
    "blake3:1dd72c4f2214aa101d0ffd8034786726722ebdae27b3a1a43d8febf7b7c492df" = {
      description = m%%"
managed tool content root for ffmpeg
"%%,
      hash = "blake3:1dd72c4f2214aa101d0ffd8034786726722ebdae27b3a1a43d8febf7b7c492df",
      save = true,
    },
    "blake3:1f88e0efabb673588e0fb93bc882bca077eb4e8ecb1f77c3240b630ede2312ac" = {
      hash = "blake3:1f88e0efabb673588e0fb93bc882bca077eb4e8ecb1f77c3240b630ede2312ac",
      save = true,
    },
    "blake3:2a0af4cca3406c50132f3c982bdba0398e36dd78c393d4da21ccdab9f0dbfec1" = {
      description = m%%"
managed tool content root for rsgain
"%%,
      hash = "blake3:2a0af4cca3406c50132f3c982bdba0398e36dd78c393d4da21ccdab9f0dbfec1",
      save = true,
    },
    "blake3:2f35eeb65805dea80913c417868d9cc021fcf917ee89778a733f5efc249fb477" = {
      description = m%%"
managed tool content root for rsgain
"%%,
      hash = "blake3:2f35eeb65805dea80913c417868d9cc021fcf917ee89778a733f5efc249fb477",
      save = true,
    },
    "blake3:5395bd8b989dedef9fef28a79bd58f5ef275a4e85c397e7a2d03fcfc2e74b25b" = {
      description = m%%"
managed tool content root for ffmpeg
"%%,
      hash = "blake3:5395bd8b989dedef9fef28a79bd58f5ef275a4e85c397e7a2d03fcfc2e74b25b",
      save = true,
    },
    "blake3:8594ec45d55c0054fa066b2919ea86296710f3804a7570b1fa7f5ca9e08a5b06" = {
      description = m%%"
managed tool content root for ffmpeg
"%%,
      hash = "blake3:8594ec45d55c0054fa066b2919ea86296710f3804a7570b1fa7f5ca9e08a5b06",
      save = true,
    },
    "blake3:880cc271805d796e64b4677cd6c7be22e7ac186f6cc2cda04e928e2d29aebab0" = {
      description = m%%"
managed tool content root for sd
"%%,
      hash = "blake3:880cc271805d796e64b4677cd6c7be22e7ac186f6cc2cda04e928e2d29aebab0",
      save = true,
    },
    "blake3:ba398dbf68b249148e041df757bd2c277d254b7959fbafb35d4548af1c2ee004" = {
      description = m%%"
managed tool content root for rsgain
"%%,
      hash = "blake3:ba398dbf68b249148e041df757bd2c277d254b7959fbafb35d4548af1c2ee004",
      save = true,
    },
    "blake3:bb714ae291c318af4942985603760ea3ceb11dc4e2750f2afe435d92837267f5" = {
      description = m%%"
managed tool content root for sd
"%%,
      hash = "blake3:bb714ae291c318af4942985603760ea3ceb11dc4e2750f2afe435d92837267f5",
      save = true,
    },
    "blake3:e3a6643c314427f8537f21b9c63173777b7b372c1148124fdd29b6a4f57dae54" = {
      description = m%%"
managed tool content root for sd
"%%,
      hash = "blake3:e3a6643c314427f8537f21b9c63173777b7b372c1148124fdd29b6a4f57dae54",
      save = true,
    },
  },
  runtime = {},
  tools = {
    "archive@v1" = {
      builtin_id = "archive@v1",
      kind = "builtin",
      name = "archive",
      runtime = {
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
    },
    "echo@v1" = {
      builtin_id = "echo@v1",
      kind = "builtin",
      name = "echo",
      runtime = {
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
    },
    "export@v1" = {
      builtin_id = "export@v1",
      kind = "builtin",
      name = "export",
      runtime = {
        impure = true,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
    },
    "ffmpeg@blake3:54c0c8ce74ef011a3f4976740ef01b23560772ff19ee4f6c87ad94abe53cc527" = {
      command = [
        "${context.os == \"linux\" ? linux/ffmpeg-master-latest-linux64-gpl-shared/bin/ffmpeg : ${context.os == \"macos\" ? macos/ffmpeg : windows/ffmpeg-master-latest-win64-gpl-shared/bin/ffmpeg.exe}}",
        "${*inputs.leading_args}",
        "-y",
        "${*inputs.input_content_0 ? -i | ''}",
        "${*inputs.input_content_0 ? inputs.input_content_0:file(inputs/input-0.bin) | ''}",
        "${*inputs.ffmetadata_content ? -i | ''}",
        "${*inputs.ffmetadata_content ? inputs.ffmetadata_content:file(inputs/input.ffmeta) | ''}",
        "${*inputs.input_content_1 ? -i | ''}",
        "${*inputs.input_content_1 ? inputs.input_content_1:file(inputs/input-1.bin) | ''}",
        "${*inputs.input_content_2 ? -i | ''}",
        "${*inputs.input_content_2 ? inputs.input_content_2:file(inputs/input-2.bin) | ''}",
        "${*inputs.input_content_3 ? -i | ''}",
        "${*inputs.input_content_3 ? inputs.input_content_3:file(inputs/input-3.bin) | ''}",
        "${*inputs.input_content_4 ? -i | ''}",
        "${*inputs.input_content_4 ? inputs.input_content_4:file(inputs/input-4.bin) | ''}",
        "${*inputs.input_content_5 ? -i | ''}",
        "${*inputs.input_content_5 ? inputs.input_content_5:file(inputs/input-5.bin) | ''}",
        "${*inputs.input_content_6 ? -i | ''}",
        "${*inputs.input_content_6 ? inputs.input_content_6:file(inputs/input-6.bin) | ''}",
        "${*inputs.input_content_7 ? -i | ''}",
        "${*inputs.input_content_7 ? inputs.input_content_7:file(inputs/input-7.bin) | ''}",
        "${*inputs.input_content_8 ? -i | ''}",
        "${*inputs.input_content_8 ? inputs.input_content_8:file(inputs/input-8.bin) | ''}",
        "${*inputs.input_content_9 ? -i | ''}",
        "${*inputs.input_content_9 ? inputs.input_content_9:file(inputs/input-9.bin) | ''}",
        "${*inputs.input_content_10 ? -i | ''}",
        "${*inputs.input_content_10 ? inputs.input_content_10:file(inputs/input-10.bin) | ''}",
        "${*inputs.input_content_11 ? -i | ''}",
        "${*inputs.input_content_11 ? inputs.input_content_11:file(inputs/input-11.bin) | ''}",
        "${*inputs.input_content_12 ? -i | ''}",
        "${*inputs.input_content_12 ? inputs.input_content_12:file(inputs/input-12.bin) | ''}",
        "${*inputs.input_content_13 ? -i | ''}",
        "${*inputs.input_content_13 ? inputs.input_content_13:file(inputs/input-13.bin) | ''}",
        "${*inputs.input_content_14 ? -i | ''}",
        "${*inputs.input_content_14 ? inputs.input_content_14:file(inputs/input-14.bin) | ''}",
        "${*inputs.input_content_15 ? -i | ''}",
        "${*inputs.input_content_15 ? inputs.input_content_15:file(inputs/input-15.bin) | ''}",
        "${*inputs.option_args}",
        "${*inputs.an == \"true\" ? -an | ''}",
        "${*inputs.aspect ? -aspect | ''}",
        "${*inputs.aspect}",
        "${*inputs.ass_subtitles ? --ass-subtitles | ''}",
        "${*inputs.ass_subtitles}",
        "${*inputs.audio_bitrate ? -b:a | ''}",
        "${*inputs.audio_bitrate}",
        "${*inputs.audio_codec ? -c:a | ''}",
        "${*inputs.audio_codec}",
        "${*inputs.audio_filters ? -af | ''}",
        "${*inputs.audio_filters}",
        "${*inputs.audio_quality ? -q:a | ''}",
        "${*inputs.audio_quality}",
        "${*inputs.bitstream_filter ? -bsf | ''}",
        "${*inputs.bitstream_filter}",
        "${*inputs.bufsize ? -bufsize | ''}",
        "${*inputs.bufsize}",
        "${*inputs.channel_layout ? -channel_layout | ''}",
        "${*inputs.channel_layout}",
        "${*inputs.channels ? -ac | ''}",
        "${*inputs.channels}",
        "${*inputs.codec_audio ? --codec-audio | ''}",
        "${*inputs.codec_audio}",
        "${*inputs.codec_copy == \"true\" ? -c | ''}",
        "${*inputs.codec_copy == \"true\" ? copy | ''}",
        "${*inputs.codec_subtitle ? --codec-subtitle | ''}",
        "${*inputs.codec_subtitle}",
        "${*inputs.codec_video ? --codec-video | ''}",
        "${*inputs.codec_video}",
        "${*inputs.color_balance ? --color-balance | ''}",
        "${*inputs.color_balance}",
        "${*inputs.color_brightness ? --color-brightness | ''}",
        "${*inputs.color_brightness}",
        "${*inputs.color_contrast ? --color-contrast | ''}",
        "${*inputs.color_contrast}",
        "${*inputs.color_gamma ? --color-gamma | ''}",
        "${*inputs.color_gamma}",
        "${*inputs.color_saturation ? --color-saturation | ''}",
        "${*inputs.color_saturation}",
        "${*inputs.container ? -f | ''}",
        "${*inputs.container}",
        "${*inputs.copy_ts == \"true\" ? -copyts | ''}",
        "${*inputs.crf ? -crf | ''}",
        "${*inputs.crf}",
        "${*inputs.crop ? --crop | ''}",
        "${*inputs.crop}",
        "${*inputs.cues_to_front == \"true\" ? -cues_to_front | ''}",
        "${*inputs.cues_to_front == \"true\" ? 1 | ''}",
        "${*inputs.deinterlace ? --deinterlace | ''}",
        "${*inputs.deinterlace}",
        "${*inputs.denoise ? --denoise | ''}",
        "${*inputs.denoise}",
        "${*inputs.disposition ? -disposition | ''}",
        "${*inputs.disposition}",
        "${*inputs.dn == \"true\" ? -dn | ''}",
        "${*inputs.duration ? -t | ''}",
        "${*inputs.duration}",
        "${*inputs.faststart == \"true\" ? -movflags | ''}",
        "${*inputs.faststart == \"true\" ? +faststart | ''}",
        "${*inputs.filter_audio ? --filter-audio | ''}",
        "${*inputs.filter_audio}",
        "${*inputs.filter_complex ? -filter_complex | ''}",
        "${*inputs.filter_complex}",
        "${*inputs.filter_subtitle ? --filter-subtitle | ''}",
        "${*inputs.filter_subtitle}",
        "${*inputs.filter_video ? --filter-video | ''}",
        "${*inputs.filter_video}",
        "${*inputs.force_key_frames ? -force_key_frames | ''}",
        "${*inputs.force_key_frames}",
        "${*inputs.fps_mode ? -fps_mode | ''}",
        "${*inputs.fps_mode}",
        "${*inputs.frame_rate ? -r | ''}",
        "${*inputs.frame_rate}",
        "${*inputs.frames ? --frames | ''}",
        "${*inputs.frames}",
        "${*inputs.hflip ? --hflip | ''}",
        "${*inputs.hflip}",
        "${*inputs.hide_banner == \"true\" ? -hide_banner | ''}",
        "${*inputs.hwaccel ? -hwaccel | ''}",
        "${*inputs.hwaccel}",
        "${*inputs.id3v2_version ? -id3v2_version | ''}",
        "${*inputs.id3v2_version}",
        "${*inputs.level ? -level | ''}",
        "${*inputs.level}",
        "${*inputs.log_level ? -loglevel | ''}",
        "${*inputs.log_level}",
        "${*inputs.map ? -map | ''}",
        "${*inputs.map}",
        "${*inputs.map_channel ? -map_channel | ''}",
        "${*inputs.map_channel}",
        "${*inputs.map_chapters ? -map_chapters | ''}",
        "${*inputs.map_chapters}",
        "${*inputs.map_metadata ? -map_metadata | ''}",
        "${*inputs.map_metadata}",
        "${*inputs.max_muxing_queue_size ? -max_muxing_queue_size | ''}",
        "${*inputs.max_muxing_queue_size}",
        "${*inputs.maxrate ? -maxrate | ''}",
        "${*inputs.maxrate}",
        "${*inputs.metadata ? -metadata | ''}",
        "${*inputs.metadata}",
        "${*inputs.movflags ? -movflags | ''}",
        "${*inputs.movflags}",
        "${*inputs.no_overwrite == \"true\" ? -n | ''}",
        "${*inputs.overwrite_output ? --overwrite-output | ''}",
        "${*inputs.overwrite_output}",
        "${*inputs.pixel_format ? -pix_fmt | ''}",
        "${*inputs.pixel_format}",
        "${*inputs.preset ? -preset | ''}",
        "${*inputs.preset}",
        "${*inputs.profile ? -profile:v | ''}",
        "${*inputs.profile}",
        "${*inputs.progress ? -progress | ''}",
        "${*inputs.progress}",
        "${*inputs.resolution ? --resolution | ''}",
        "${*inputs.resolution}",
        "${*inputs.rotate ? --rotate | ''}",
        "${*inputs.rotate}",
        "${*inputs.sample_format ? -sample_fmt | ''}",
        "${*inputs.sample_format}",
        "${*inputs.sample_rate ? -ar | ''}",
        "${*inputs.sample_rate}",
        "${*inputs.sharpness ? --sharpness | ''}",
        "${*inputs.sharpness}",
        "${*inputs.shortest == \"true\" ? -shortest | ''}",
        "${*inputs.sn == \"true\" ? -sn | ''}",
        "${*inputs.ss ? --ss | ''}",
        "${*inputs.ss}",
        "${*inputs.start_at_zero == \"true\" ? -start_at_zero | ''}",
        "${*inputs.start_time ? -ss | ''}",
        "${*inputs.start_time}",
        "${*inputs.stats == \"true\" ? -stats | ''}",
        "${*inputs.stream_loop ? -stream_loop | ''}",
        "${*inputs.stream_loop}",
        "${*inputs.strict ? -strict | ''}",
        "${*inputs.strict}",
        "${*inputs.subtitles ? --subtitles | ''}",
        "${*inputs.subtitles}",
        "${*inputs.threads ? -threads | ''}",
        "${*inputs.threads}",
        "${*inputs.timestamp ? -timestamp | ''}",
        "${*inputs.timestamp}",
        "${*inputs.to ? -to | ''}",
        "${*inputs.to}",
        "${*inputs.tune ? -tune | ''}",
        "${*inputs.tune}",
        "${*inputs.vflip ? --vflip | ''}",
        "${*inputs.vflip}",
        "${*inputs.video_bitrate ? -b:v | ''}",
        "${*inputs.video_bitrate}",
        "${*inputs.video_codec ? -c:v | ''}",
        "${*inputs.video_codec}",
        "${*inputs.video_filters ? -vf | ''}",
        "${*inputs.video_filters}",
        "${*inputs.video_quality ? -q:v | ''}",
        "${*inputs.video_quality}",
        "${*inputs.vn == \"true\" ? -vn | ''}",
        "${*inputs.volume ? --volume | ''}",
        "${*inputs.volume}",
        "${*inputs.watermark ? --watermark | ''}",
        "${*inputs.watermark}",
        "${*inputs.watermark_position ? --watermark-position | ''}",
        "${*inputs.watermark_position}",
        "${inputs.container == \"mp4\" || inputs.container == \"mov\" || inputs.container == \"m4a\" || inputs.container == \"m4v\" || inputs.container == \"3gp\" || inputs.container == \"3g2\" || inputs.container == \"f4v\" || inputs.container == \"ism\" || inputs.container == \"ismv\" || inputs.container == \"ipod\" || inputs.container == \"psp\" ? -movflags | ''}",
        "${inputs.container == \"mp4\" || inputs.container == \"mov\" || inputs.container == \"m4a\" || inputs.container == \"m4v\" || inputs.container == \"3gp\" || inputs.container == \"3g2\" || inputs.container == \"f4v\" || inputs.container == \"ism\" || inputs.container == \"ismv\" || inputs.container == \"ipod\" || inputs.container == \"psp\" ? +faststart | ''}",
        "${inputs.container == \"matroska\" || inputs.container == \"mkv\" || inputs.container == \"mka\" || inputs.container == \"mks\" || inputs.container == \"mk3d\" || inputs.container == \"webm\" ? -cues_to_front | ''}",
        "${inputs.container == \"matroska\" || inputs.container == \"mkv\" || inputs.container == \"mka\" || inputs.container == \"mks\" || inputs.container == \"mk3d\" || inputs.container == \"webm\" ? 1 | ''}",
        "${*inputs.trailing_args}",
        "${*inputs.output_path_0}",
        "${*inputs.output_path_1}",
        "${*inputs.output_path_2}",
        "${*inputs.output_path_3}",
      ],
      default_inputs = {
        an = "false",
        aspect = "",
        ass_subtitles = "",
        audio_bitrate = "",
        audio_codec = "",
        audio_filters = "",
        audio_quality = "",
        bitstream_filter = "",
        bufsize = "",
        channel_layout = "",
        channels = "",
        codec_audio = "",
        codec_copy = "true",
        codec_subtitle = "",
        codec_video = "",
        color_balance = "",
        color_brightness = "",
        color_contrast = "",
        color_gamma = "",
        color_saturation = "",
        container = "",
        copy_ts = "false",
        crf = "",
        crop = "",
        cues_to_front = "",
        deinterlace = "",
        denoise = "",
        disposition = "",
        dn = "",
        duration = "",
        faststart = "false",
        ffmetadata_content = "",
        filter_audio = "",
        filter_complex = "",
        filter_subtitle = "",
        filter_video = "",
        force_key_frames = "",
        fps_mode = "",
        frame_rate = "",
        frames = "",
        hflip = "",
        hide_banner = "true",
        hwaccel = "",
        id3v2_version = "",
        input_content_0 = "",
        input_content_1 = "",
        input_content_10 = "",
        input_content_11 = "",
        input_content_12 = "",
        input_content_13 = "",
        input_content_14 = "",
        input_content_15 = "",
        input_content_2 = "",
        input_content_3 = "",
        input_content_4 = "",
        input_content_5 = "",
        input_content_6 = "",
        input_content_7 = "",
        input_content_8 = "",
        input_content_9 = "",
        leading_args = [],
        level = "",
        log_level = "",
        map = "",
        map_channel = "",
        map_chapters = "0",
        map_metadata = "0",
        max_muxing_queue_size = "",
        maxrate = "",
        metadata = "",
        movflags = "",
        no_overwrite = "false",
        option_args = [],
        output_path_0 = "",
        output_path_1 = "",
        output_path_2 = "",
        output_path_3 = "",
        overwrite_output = "",
        pixel_format = "",
        preset = "",
        profile = "",
        progress = "",
        resolution = "",
        rotate = "",
        sample_format = "",
        sample_rate = "",
        sharpness = "",
        shortest = "false",
        sn = "",
        ss = "",
        start_at_zero = "true",
        start_time = "",
        stats = "false",
        stream_loop = "",
        strict = "",
        subtitles = "",
        threads = "",
        timestamp = "",
        to = "",
        trailing_args = [],
        tune = "",
        vflip = "",
        video_bitrate = "",
        video_codec = "",
        video_filters = "",
        video_quality = "",
        vn = "false",
        volume = "",
        watermark = "",
        watermark_position = "",
      },
      inputs = {
        an = {
          kind = "string",
          required = false,
        },
        aspect = {
          kind = "string",
          required = false,
        },
        ass_subtitles = {
          kind = "string",
          required = false,
        },
        audio_bitrate = {
          kind = "string",
          required = false,
        },
        audio_codec = {
          kind = "string",
          required = false,
        },
        audio_filters = {
          kind = "string",
          required = false,
        },
        audio_quality = {
          kind = "string",
          required = false,
        },
        bitstream_filter = {
          kind = "string",
          required = false,
        },
        bufsize = {
          kind = "string",
          required = false,
        },
        channel_layout = {
          kind = "string",
          required = false,
        },
        channels = {
          kind = "string",
          required = false,
        },
        codec_audio = {
          kind = "string",
          required = false,
        },
        codec_copy = {
          kind = "string",
          required = false,
        },
        codec_subtitle = {
          kind = "string",
          required = false,
        },
        codec_video = {
          kind = "string",
          required = false,
        },
        color_balance = {
          kind = "string",
          required = false,
        },
        color_brightness = {
          kind = "string",
          required = false,
        },
        color_contrast = {
          kind = "string",
          required = false,
        },
        color_gamma = {
          kind = "string",
          required = false,
        },
        color_saturation = {
          kind = "string",
          required = false,
        },
        container = {
          kind = "string",
          required = false,
        },
        copy_ts = {
          kind = "string",
          required = false,
        },
        crf = {
          kind = "string",
          required = false,
        },
        crop = {
          kind = "string",
          required = false,
        },
        cues_to_front = {
          kind = "string",
          required = false,
        },
        deinterlace = {
          kind = "string",
          required = false,
        },
        denoise = {
          kind = "string",
          required = false,
        },
        disposition = {
          kind = "string",
          required = false,
        },
        dn = {
          kind = "string",
          required = false,
        },
        duration = {
          kind = "string",
          required = false,
        },
        faststart = {
          kind = "string",
          required = false,
        },
        ffmetadata_content = {
          kind = "string",
          required = false,
        },
        filter_audio = {
          kind = "string",
          required = false,
        },
        filter_complex = {
          kind = "string",
          required = false,
        },
        filter_subtitle = {
          kind = "string",
          required = false,
        },
        filter_video = {
          kind = "string",
          required = false,
        },
        force_key_frames = {
          kind = "string",
          required = false,
        },
        fps_mode = {
          kind = "string",
          required = false,
        },
        frame_rate = {
          kind = "string",
          required = false,
        },
        frames = {
          kind = "string",
          required = false,
        },
        hflip = {
          kind = "string",
          required = false,
        },
        hide_banner = {
          kind = "string",
          required = false,
        },
        hwaccel = {
          kind = "string",
          required = false,
        },
        id3v2_version = {
          kind = "string",
          required = false,
        },
        input_content_0 = {
          kind = "string",
          required = false,
        },
        input_content_1 = {
          kind = "string",
          required = false,
        },
        input_content_10 = {
          kind = "string",
          required = false,
        },
        input_content_11 = {
          kind = "string",
          required = false,
        },
        input_content_12 = {
          kind = "string",
          required = false,
        },
        input_content_13 = {
          kind = "string",
          required = false,
        },
        input_content_14 = {
          kind = "string",
          required = false,
        },
        input_content_15 = {
          kind = "string",
          required = false,
        },
        input_content_2 = {
          kind = "string",
          required = false,
        },
        input_content_3 = {
          kind = "string",
          required = false,
        },
        input_content_4 = {
          kind = "string",
          required = false,
        },
        input_content_5 = {
          kind = "string",
          required = false,
        },
        input_content_6 = {
          kind = "string",
          required = false,
        },
        input_content_7 = {
          kind = "string",
          required = false,
        },
        input_content_8 = {
          kind = "string",
          required = false,
        },
        input_content_9 = {
          kind = "string",
          required = false,
        },
        leading_args = {
          kind = "string_list",
          required = false,
        },
        level = {
          kind = "string",
          required = false,
        },
        log_level = {
          kind = "string",
          required = false,
        },
        map = {
          kind = "string",
          required = false,
        },
        map_channel = {
          kind = "string",
          required = false,
        },
        map_chapters = {
          kind = "string",
          required = false,
        },
        map_metadata = {
          kind = "string",
          required = false,
        },
        max_muxing_queue_size = {
          kind = "string",
          required = false,
        },
        maxrate = {
          kind = "string",
          required = false,
        },
        metadata = {
          kind = "string",
          required = false,
        },
        movflags = {
          kind = "string",
          required = false,
        },
        no_overwrite = {
          kind = "string",
          required = false,
        },
        option_args = {
          kind = "string_list",
          required = false,
        },
        output_path_0 = {
          kind = "string",
          required = false,
        },
        output_path_1 = {
          kind = "string",
          required = false,
        },
        output_path_2 = {
          kind = "string",
          required = false,
        },
        output_path_3 = {
          kind = "string",
          required = false,
        },
        overwrite_output = {
          kind = "string",
          required = false,
        },
        pixel_format = {
          kind = "string",
          required = false,
        },
        preset = {
          kind = "string",
          required = false,
        },
        profile = {
          kind = "string",
          required = false,
        },
        progress = {
          kind = "string",
          required = false,
        },
        resolution = {
          kind = "string",
          required = false,
        },
        rotate = {
          kind = "string",
          required = false,
        },
        sample_format = {
          kind = "string",
          required = false,
        },
        sample_rate = {
          kind = "string",
          required = false,
        },
        sharpness = {
          kind = "string",
          required = false,
        },
        shortest = {
          kind = "string",
          required = false,
        },
        sn = {
          kind = "string",
          required = false,
        },
        ss = {
          kind = "string",
          required = false,
        },
        start_at_zero = {
          kind = "string",
          required = false,
        },
        start_time = {
          kind = "string",
          required = false,
        },
        stats = {
          kind = "string",
          required = false,
        },
        stream_loop = {
          kind = "string",
          required = false,
        },
        strict = {
          kind = "string",
          required = false,
        },
        subtitles = {
          kind = "string",
          required = false,
        },
        threads = {
          kind = "string",
          required = false,
        },
        timestamp = {
          kind = "string",
          required = false,
        },
        to = {
          kind = "string",
          required = false,
        },
        trailing_args = {
          kind = "string_list",
          required = false,
        },
        tune = {
          kind = "string",
          required = false,
        },
        vflip = {
          kind = "string",
          required = false,
        },
        video_bitrate = {
          kind = "string",
          required = false,
        },
        video_codec = {
          kind = "string",
          required = false,
        },
        video_filters = {
          kind = "string",
          required = false,
        },
        video_quality = {
          kind = "string",
          required = false,
        },
        vn = {
          kind = "string",
          required = false,
        },
        volume = {
          kind = "string",
          required = false,
        },
        watermark = {
          kind = "string",
          required = false,
        },
        watermark_position = {
          kind = "string",
          required = false,
        },
      },
      kind = "executable",
      name = "ffmpeg",
      outputs = {
        content = {
          capture = "file_regex:^output-0(?:[.][^/\\\\]+)?$",
          name = "content",
        },
        content_0 = {
          capture = "file_regex:^output-0(?:[.][^/\\\\]+)?$",
          name = "content_0",
        },
        content_1 = {
          capture = "file_regex:^output-1(?:[.][^/\\\\]+)?$",
          name = "content_1",
        },
        content_2 = {
          capture = "file_regex:^output-2(?:[.][^/\\\\]+)?$",
          name = "content_2",
        },
        content_3 = {
          capture = "file_regex:^output-3(?:[.][^/\\\\]+)?$",
          name = "content_3",
        },
        primary = {
          capture = "file_regex:^output-0(?:[.][^/\\\\]+)?$",
          name = "primary",
        },
        primary_1 = {
          capture = "file_regex:^output-1(?:[.][^/\\\\]+)?$",
          name = "primary_1",
        },
        primary_2 = {
          capture = "file_regex:^output-2(?:[.][^/\\\\]+)?$",
          name = "primary_2",
        },
        primary_3 = {
          capture = "file_regex:^output-3(?:[.][^/\\\\]+)?$",
          name = "primary_3",
        },
        process_code = {
          capture = "process_code",
          name = "process_code",
        },
        sandbox_artifacts = {
          capture = "folder:inputs",
          name = "sandbox_artifacts",
        },
        stderr = {
          capture = "stderr",
          name = "stderr",
        },
        stdout = {
          capture = "stdout",
          name = "stdout",
        },
      },
      runtime = {
        content_map = {
          "linux/" = "8594ec45d55c0054fa066b2919ea86296710f3804a7570b1fa7f5ca9e08a5b06",
          "macos/" = "5395bd8b989dedef9fef28a79bd58f5ef275a4e85c397e7a2d03fcfc2e74b25b",
          "windows/" = "1dd72c4f2214aa101d0ffd8034786726722ebdae27b3a1a43d8febf7b7c492df",
        },
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "ffmpeg@blake3:74130e10cf8d179b907054bb969450417660e381a7f5b1666ab568426687a030" = {
      command = [
        "./legacy/ffmpeg/tool.bin",
      ],
      kind = "executable",
      name = "ffmpeg",
      runtime = {
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "fs@v1" = {
      builtin_id = "fs@v1",
      kind = "builtin",
      name = "fs",
      runtime = {
        impure = true,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
    },
    "import@v1" = {
      builtin_id = "import@v1",
      kind = "builtin",
      name = "import",
      runtime = {
        impure = true,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
    },
    "mediapm.tools.media-tagger@blake3:1111111111111111111111111111111111111111111111111111111111111111" = {
      command = [
        "./mediapm",
        "tool",
        "media-tagger",
      ],
      env_vars = {
      },
      kind = "executable",
      name = "mediapm.tools.media-tagger@blake3:1111111111111111111111111111111111111111111111111111111111111111",
      inputs = {
        acoustid_endpoint = {
          kind = "string",
          required = false,
        },
        artists_genres = {
          kind = "string",
          required = false,
        },
        ca_providers = {
          kind = "string",
          required = false,
        },
        caa_approved_only = {
          kind = "string",
          required = false,
        },
        caa_endpoint = {
          kind = "string",
          required = false,
        },
        caa_image_size = {
          kind = "string",
          required = false,
        },
        caa_image_types = {
          kind = "string",
          required = false,
        },
        cache_dir = {
          kind = "string",
          required = false,
        },
        cache_expiry_seconds = {
          kind = "string",
          required = false,
        },
        cover_art_slot_count = {
          kind = "string",
          required = false,
        },
        discid = {
          kind = "string",
          required = false,
        },
        embed_only_one_front_image = {
          kind = "string",
          required = false,
        },
        enable_logged_in_features_acoustid = {
          kind = "string",
          required = false,
        },
        enable_logged_in_features_musicbrainz = {
          kind = "string",
          required = false,
        },
        enable_ratings = {
          kind = "string",
          required = false,
        },
        enable_tag_saving = {
          kind = "string",
          required = false,
        },
        ffmpeg_bin = {
          kind = "string",
          required = false,
        },
        ffmpeg_version = {
          kind = "string",
          required = false,
        },
        folksonomy_tags = {
          kind = "string",
          required = false,
        },
        genres_filter = {
          kind = "string",
          required = false,
        },
        include_user_collections = {
          kind = "string",
          required = false,
        },
        include_user_genres = {
          kind = "string",
          required = false,
        },
        include_user_ratings = {
          kind = "string",
          required = false,
        },
        include_user_tags = {
          kind = "string",
          required = false,
        },
        isrc = {
          kind = "string",
          required = false,
        },
        iswc = {
          kind = "string",
          required = false,
        },
        join_genres = {
          kind = "string",
          required = false,
        },
        max_genres = {
          kind = "string",
          required = false,
        },
        min_genre_usage = {
          kind = "string",
          required = false,
        },
        musicbrainz_endpoint = {
          kind = "string",
          required = false,
        },
        musicbrainz_identity = {
          kind = "string",
          required = false,
        },
        musicbrainz_recording_id = {
          kind = "string",
          required = false,
        },
        musicbrainz_release_group_id = {
          kind = "string",
          required = false,
        },
        musicbrainz_release_id = {
          kind = "string",
          required = false,
        },
        musicbrainz_track_id = {
          kind = "string",
          required = false,
        },
        only_my_genres = {
          kind = "string",
          required = false,
        },
        output_container = {
          kind = "string",
          required = false,
        },
        preserve_existing_images = {
          kind = "string",
          required = false,
        },
        preserve_existing_stream_tags = {
          kind = "string",
          required = false,
        },
        preserve_existing_tags = {
          kind = "string",
          required = false,
        },
        release_ars = {
          kind = "string",
          required = false,
        },
        save_images_to_tags = {
          kind = "string",
          required = false,
        },
        track_ars = {
          kind = "string",
          required = false,
        },
        use_genres = {
          kind = "string",
          required = false,
        },
        write_all_images = {
          kind = "string",
          required = false,
        },
        write_tags = {
          kind = "string",
          required = false,
        },
      },
      outputs = {
        content = {
          capture = "file:metadata/output.ffmeta",
          name = "content",
        },
        process_code = {
          capture = "process_code",
          name = "process_code",
        },
        sandbox_artifacts = {
          allow_empty = true,
          capture = "folder:coverart",
          name = "sandbox_artifacts",
        },
        stderr = {
          capture = "stderr",
          name = "stderr",
        },
        stdout = {
          capture = "stdout",
          name = "stdout",
        },
      },
      runtime = {
        content_map = {
          "mediapm" = "blake3:1111111111111111111111111111111111111111111111111111111111111111",
        },
        impure = true,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "mediapm.tools.media-tag-edit@blake3:2222222222222222222222222222222222222222222222222222222222222222" = {
      command = [
        "./mediapm",
        "tool",
        "media-tag-edit",
      ],
      default_inputs = {
        action = "apply",
      },
      env_vars = {
      },
      kind = "executable",
      name = "mediapm.tools.media-tag-edit@blake3:2222222222222222222222222222222222222222222222222222222222222222",
      inputs = {
        action = {
          kind = "string",
          required = false,
        },
        content = {
          kind = "string",
          required = true,
        },
        cover_art_content = {
          kind = "string",
          required = false,
        },
        ffmetadata_content = {
          kind = "string",
          required = false,
        },
        metadata = {
          kind = "string",
          required = false,
        },
      },
      outputs = {
        content = {
          capture = "file:output/tagged",
          name = "content",
        },
      },
      runtime = {
        content_map = {
          "mediapm" = "blake3:2222222222222222222222222222222222222222222222222222222222222222",
        },
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "rsgain@blake3:2bb0cb8b71b630a93786770f6e657d73d86f54faf4d4d32c6de59809b2766a3f" = {
      command = [
        "./legacy/rsgain/tool.bin",
      ],
      kind = "executable",
      name = "rsgain",
      runtime = {
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "rsgain@blake3:754a0e4d9cf5df2cc61b5336d9d543b2765a85cbbbab890cca34a0eee4c2db98" = {
      command = [
        "${context.os == \"linux\" ? linux/rsgain-3.7-Linux/rsgain : ${context.os == \"macos\" ? macos/rsgain-3.7-macOS-x86_64/rsgain : windows/rsgain-3.7-win64/rsgain.exe}}",
        "${*inputs.leading_args}",
        "custom",
        "${*inputs.option_args}",
        "${*inputs.album == \"true\" ? --album | ''}",
        "${*inputs.album_aes77 == \"true\" ? --album-aes77 | ''}",
        "${*inputs.skip_existing == \"true\" ? --skip-existing | ''}",
        "${*inputs.tagmode ? --tagmode | ''}",
        "${*inputs.tagmode}",
        "${*inputs.target_lufs ? --loudness | ''}",
        "${*inputs.target_lufs}",
        "${*inputs.loudness ? --loudness | ''}",
        "${*inputs.loudness}",
        "${*inputs.clip_mode ? --clip-mode | ''}",
        "${*inputs.clip_mode}",
        "${*inputs.true_peak == \"true\" ? --true-peak | ''}",
        "${*inputs.dual_mono == \"true\" ? --dual-mono | ''}",
        "${*inputs.album_mode == \"true\" ? --album | ''}",
        "${*inputs.max_peak ? --max-peak | ''}",
        "${*inputs.max_peak}",
        "${*inputs.lowercase == \"true\" ? --lowercase | ''}",
        "${*inputs.id3v2_version ? --id3v2-version | ''}",
        "${*inputs.id3v2_version}",
        "${*inputs.opus_mode ? --opus-mode | ''}",
        "${*inputs.opus_mode}",
        "${*inputs.preset ? --preset | ''}",
        "${*inputs.preset}",
        "${*inputs.dry_run == \"true\" ? --dry-run | ''}",
        "${*inputs.output ? --output | ''}",
        "${*inputs.output}",
        "${*inputs.quiet == \"true\" ? --quiet | ''}",
        "${*inputs.skip_tags == \"true\" ? --tagmode | ''}",
        "${*inputs.skip_tags == \"true\" ? s | ''}",
        "${*inputs.preserve_mtime == \"true\" ? --preserve-mtimes | ''}",
        "${*inputs.preserve_mtimes == \"true\" ? --preserve-mtimes | ''}",
        "${*inputs.loudness_range ? --loudness-range | ''}",
        "${*inputs.loudness_range}",
        "${*inputs.integrated_loudness ? --integrated-loudness | ''}",
        "${*inputs.integrated_loudness}",
        "${*inputs.true_peak_level ? --true-peak-level | ''}",
        "${*inputs.true_peak_level}",
        "${*inputs.lra_loudness ? --lra-loudness | ''}",
        "${*inputs.lra_loudness}",
        "${*inputs.loudness_correction ? --loudness-correction | ''}",
        "${*inputs.loudness_correction}",
        "${*inputs.sample_peak ? --sample-peak | ''}",
        "${*inputs.sample_peak}",
        "${*inputs.bit_depth ? --bit-depth | ''}",
        "${*inputs.bit_depth}",
        "${*inputs.dynamic_range ? --dynamic-range | ''}",
        "${*inputs.dynamic_range}",
        "${*inputs.dynamic_range_max ? --dynamic-range-max | ''}",
        "${*inputs.dynamic_range_max}",
        "${*inputs.dynamic_range_count ? --dynamic-range-count | ''}",
        "${*inputs.dynamic_range_count}",
        "${*inputs.dynamic_range_avg ? --dynamic-range-avg | ''}",
        "${*inputs.dynamic_range_avg}",
        "${*inputs.dynamic_range_stdev ? --dynamic-range-stdev | ''}",
        "${*inputs.dynamic_range_stdev}",
        "${*inputs.dynamic_range_threshold ? --dynamic-range-threshold | ''}",
        "${*inputs.dynamic_range_threshold}",
        "${*inputs.dynamic_range_histogram ? --dynamic-range-histogram | ''}",
        "${*inputs.dynamic_range_histogram}",
        "${*inputs.dynamic_range_histogram_count ? --dynamic-range-histogram-count | ''}",
        "${*inputs.dynamic_range_histogram_count}",
        "${*inputs.dynamic_range_histogram_bins ? --dynamic-range-histogram-bins | ''}",
        "${*inputs.dynamic_range_histogram_bins}",
        "${*inputs.trailing_args}",
        "${*inputs.input_extension == \"flac\" ? inputs.input_content:file(inputs/input.flac) | ''}",
        "${*inputs.input_extension == \"ogg\" ? inputs.input_content:file(inputs/input.ogg) | ''}",
        "${*inputs.input_extension == \"oga\" ? inputs.input_content:file(inputs/input.oga) | ''}",
        "${*inputs.input_extension == \"spx\" ? inputs.input_content:file(inputs/input.spx) | ''}",
        "${*inputs.input_extension == \"opus\" ? inputs.input_content:file(inputs/input.opus) | ''}",
        "${*inputs.input_extension == \"mp2\" ? inputs.input_content:file(inputs/input.mp2) | ''}",
        "${*inputs.input_extension == \"mp3\" ? inputs.input_content:file(inputs/input.mp3) | ''}",
        "${*inputs.input_extension == \"mp4\" ? inputs.input_content:file(inputs/input.mp4) | ''}",
        "${*inputs.input_extension == \"m4a\" ? inputs.input_content:file(inputs/input.m4a) | ''}",
        "${*inputs.input_extension == \"wma\" ? inputs.input_content:file(inputs/input.wma) | ''}",
        "${*inputs.input_extension == \"wv\" ? inputs.input_content:file(inputs/input.wv) | ''}",
        "${*inputs.input_extension == \"ape\" ? inputs.input_content:file(inputs/input.ape) | ''}",
        "${*inputs.input_extension == \"wav\" ? inputs.input_content:file(inputs/input.wav) | ''}",
        "${*inputs.input_extension == \"aiff\" ? inputs.input_content:file(inputs/input.aiff) | ''}",
        "${*inputs.input_extension == \"aif\" ? inputs.input_content:file(inputs/input.aif) | ''}",
        "${*inputs.input_extension == \"snd\" ? inputs.input_content:file(inputs/input.snd) | ''}",
        "${*inputs.input_extension == \"tak\" ? inputs.input_content:file(inputs/input.tak) | ''}",
      ],
      default_inputs = {
        album = "false",
        album_aes77 = "false",
        album_mode = "false",
        bit_depth = "",
        clip_mode = "p",
        dry_run = "false",
        dual_mono = "false",
        dynamic_range = "",
        dynamic_range_avg = "",
        dynamic_range_count = "",
        dynamic_range_histogram = "",
        dynamic_range_histogram_bins = "",
        dynamic_range_histogram_count = "",
        dynamic_range_max = "",
        dynamic_range_stdev = "",
        dynamic_range_threshold = "",
        id3v2_version = "",
        input_extension = "flac",
        integrated_loudness = "",
        jobs = "",
        leading_args = [],
        loudness = "-18",
        loudness_correction = "",
        loudness_range = "",
        lowercase = "false",
        lra_loudness = "",
        max_peak = "0",
        mode = "",
        multithread = "",
        option_args = "",
        opus_mode = "",
        output = "",
        preserve_mtime = "false",
        preserve_mtimes = "true",
        preset = "",
        quiet = "false",
        sample_peak = "",
        skip_existing = "false",
        skip_tags = "false",
        tagmode = "i",
        target_lufs = "-18",
        trailing_args = [],
        true_peak = "true",
        true_peak_level = "",
      },
      inputs = {
        album = {
          kind = "string",
          required = false,
        },
        album_aes77 = {
          kind = "string",
          required = false,
        },
        album_mode = {
          kind = "string",
          required = false,
        },
        bit_depth = {
          kind = "string",
          required = false,
        },
        clip_mode = {
          kind = "string",
          required = false,
        },
        dry_run = {
          kind = "string",
          required = false,
        },
        dual_mono = {
          kind = "string",
          required = false,
        },
        dynamic_range = {
          kind = "string",
          required = false,
        },
        dynamic_range_avg = {
          kind = "string",
          required = false,
        },
        dynamic_range_count = {
          kind = "string",
          required = false,
        },
        dynamic_range_histogram = {
          kind = "string",
          required = false,
        },
        dynamic_range_histogram_bins = {
          kind = "string",
          required = false,
        },
        dynamic_range_histogram_count = {
          kind = "string",
          required = false,
        },
        dynamic_range_max = {
          kind = "string",
          required = false,
        },
        dynamic_range_stdev = {
          kind = "string",
          required = false,
        },
        dynamic_range_threshold = {
          kind = "string",
          required = false,
        },
        id3v2_version = {
          kind = "string",
          required = false,
        },
        input_content = {
          kind = "string",
          required = false,
        },
        input_extension = {
          kind = "string",
          required = false,
        },
        integrated_loudness = {
          kind = "string",
          required = false,
        },
        jobs = {
          kind = "string",
          required = false,
        },
        leading_args = {
          kind = "string_list",
          required = false,
        },
        loudness = {
          kind = "string",
          required = false,
        },
        loudness_correction = {
          kind = "string",
          required = false,
        },
        loudness_range = {
          kind = "string",
          required = false,
        },
        lowercase = {
          kind = "string",
          required = false,
        },
        lra_loudness = {
          kind = "string",
          required = false,
        },
        max_peak = {
          kind = "string",
          required = false,
        },
        mode = {
          kind = "string",
          required = false,
        },
        multithread = {
          kind = "string",
          required = false,
        },
        option_args = {
          kind = "string",
          required = false,
        },
        opus_mode = {
          kind = "string",
          required = false,
        },
        output = {
          kind = "string",
          required = false,
        },
        preserve_mtime = {
          kind = "string",
          required = false,
        },
        preserve_mtimes = {
          kind = "string",
          required = false,
        },
        preset = {
          kind = "string",
          required = false,
        },
        quiet = {
          kind = "string",
          required = false,
        },
        sample_peak = {
          kind = "string",
          required = false,
        },
        skip_existing = {
          kind = "string",
          required = false,
        },
        skip_tags = {
          kind = "string",
          required = false,
        },
        tagmode = {
          kind = "string",
          required = false,
        },
        target_lufs = {
          kind = "string",
          required = false,
        },
        trailing_args = {
          kind = "string_list",
          required = false,
        },
        true_peak = {
          kind = "string",
          required = false,
        },
        true_peak_level = {
          kind = "string",
          required = false,
        },
      },
      kind = "executable",
      name = "rsgain",
      outputs = {
        content = {
          capture = "file_regex:^input[.](?:flac|ogg|oga|spx|opus|mp2|mp3|mp4|m4a|wma|wv|ape|wav|aiff|aif|snd|tak)$",
          name = "content",
        },
        process_code = {
          capture = "process_code",
          name = "process_code",
        },
        sandbox_artifacts = {
          capture = "folder:inputs",
          name = "sandbox_artifacts",
        },
        stderr = {
          capture = "stderr",
          name = "stderr",
        },
        stdout = {
          capture = "stdout",
          name = "stdout",
        },
      },
      runtime = {
        content_map = {
          "linux/" = "2a0af4cca3406c50132f3c982bdba0398e36dd78c393d4da21ccdab9f0dbfec1",
          "macos/" = "ba398dbf68b249148e041df757bd2c277d254b7959fbafb35d4548af1c2ee004",
          "windows/" = "2f35eeb65805dea80913c417868d9cc021fcf917ee89778a733f5efc249fb477",
        },
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "sd@blake3:4b783bd5cf0793ed24a5a26b63c96464d528c5655487da84a35050398f02d86c" = {
      command = [
        "./legacy/sd/tool.bin",
      ],
      kind = "executable",
      name = "sd",
      runtime = {
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
    "sd@blake3:fe40a17cc348cba3e6a421bb2046bb373aacdebf831ea88108fe275372a6939a" = {
      command = [
        "${context.os == \"linux\" ? linux/sd-v1.1.0-x86_64-unknown-linux-gnu/sd : ${context.os == \"macos\" ? macos/sd-v1.1.0-aarch64-apple-darwin/sd : windows/sd-v1.1.0-x86_64-pc-windows-msvc/sd.exe}}",
        "${*inputs.leading_args}",
        "${*inputs.pattern}",
        "${*inputs.replacement}",
        "${inputs.input_content:file(inputs/input.ffmeta)}",
        "${*inputs.trailing_args}",
      ],
      default_inputs = {
        leading_args = [],
        pattern = "",
        replacement = "",
        trailing_args = [],
      },
      inputs = {
        input_content = {
          kind = "string",
          required = false,
        },
        leading_args = {
          kind = "string_list",
          required = false,
        },
        pattern = {
          kind = "string",
          required = false,
        },
        replacement = {
          kind = "string",
          required = false,
        },
        trailing_args = {
          kind = "string_list",
          required = false,
        },
      },
      kind = "executable",
      name = "sd",
      outputs = {
        content = {
          capture = "file:inputs/input.ffmeta",
          name = "content",
        },
        process_code = {
          capture = "process_code",
          name = "process_code",
        },
        sandbox_artifacts = {
          capture = "folder:inputs",
          name = "sandbox_artifacts",
        },
        stderr = {
          capture = "stderr",
          name = "stderr",
        },
        stdout = {
          capture = "stdout",
          name = "stdout",
        },
      },
      runtime = {
        content_map = {
          "linux/" = "bb714ae291c318af4942985603760ea3ceb11dc4e2750f2afe435d92837267f5",
          "macos/" = "e3a6643c314427f8537f21b9c63173777b7b372c1148124fdd29b6a4f57dae54",
          "windows/" = "880cc271805d796e64b4677cd6c7be22e7ac186f6cc2cda04e928e2d29aebab0",
        },
        impure = false,
        max_concurrent_calls = 0,
        max_retries = 0,
      },
      success_codes = [
        0,
      ],
    },
  },
  version = 2,
  workflows = [
    {
      description = m%%"
Local demo pipeline exercising import, ffmpeg, rsgain, and media-tagger
"%%,
      impure = false,
      name = "mediapm.media.demo.local.dQw4w9WgXcQ",
      steps = [
        {
          id = "step-0-0-import-video_untagged-to-video_untagged",
          inputs = {
            hash = "blake3:1f88e0efabb673588e0fb93bc882bca077eb4e8ecb1f77c3240b630ede2312ac",
            kind = "cas_hash",
          },
          max_retries = 0,
          outputs = {
            video_untagged = {
              capture = "stdout",
              name = "video_untagged",
            },
          },
          tool = "import",
        },
        {
          depends_on = [
            "step-0-0-import-video_untagged-to-video_untagged",
          ],
          id = "step-1-ffmpeg",
          inputs = {
            container = "mp4",
            input_content_0 = "${step_output.step-0-0-import-video_untagged-to-video_untagged.video_untagged}",
            output_path_0 = "output-0.m4a",
            vn = "true",
          },
          max_retries = 0,
          outputs = {
            primary = {
              capture = "file_regex:^output-0(?:[.][^/\\\\]+)?$",
              name = "primary",
            },
          },
          tool = "ffmpeg",
        },
        {
          depends_on = [
            "step-1-ffmpeg",
          ],
          id = "step-2-0-rsgain-audio-to-audio",
          inputs = {
            input_content = "${step_output.step-1-ffmpeg.primary}",
            input_extension = "m4a",
          },
          max_retries = 0,
          outputs = {
            output_content = {
              capture = "file_regex:^input[.](?:flac|ogg|oga|spx|opus|mp2|mp3|mp4|m4a|wma|wv|ape|wav|aiff|aif|snd|tak)$",
              name = "output_content",
            },
          },
          tool = "rsgain",
        },
        {
          depends_on = [
            "step-2-0-rsgain-audio-to-audio",
          ],
          id = "step-3-0-media-tagger-audio-to-audio-metadata",
          inputs = {
            ffmpeg_bin = "ffmpeg",
            input_content = "${step_output.step-2-0-rsgain-audio-to-audio.output_content}",
            musicbrainz_identity = "explicit",
            musicbrainz_recording_id = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae",
            write_all_images = "false",
          },
          max_retries = 0,
          outputs = {
            content = {
              capture = "file:metadata/output.ffmeta",
              name = "content",
              save = "full",
            },
            sandbox_artifacts = {
              allow_empty = true,
              capture = "folder:coverart",
              name = "sandbox_artifacts",
            },
          },
          tool = "mediapm.tools.media-tagger@blake3:1111111111111111111111111111111111111111111111111111111111111111",
        },
        {
          depends_on = [
            "step-2-0-rsgain-audio-to-audio",
          ],
          id = "step-3-0-media-tagger-audio-to-audio-apply",
          inputs = {
            codec_copy = "true",
            input_content_0 = "${step_output.step-2-0-rsgain-audio-to-audio.output_content}",
            leading_args = "[]",
            output_path_0 = "output-0.mkv",
            trailing_args = "[\"-map\",\"0\"]",
            vn = "false",
          },
          max_retries = 0,
          outputs = {
            primary = {
              capture = "file_regex:^output-0(?:[.][^/\\\\]+)?$",
              name = "primary",
            },
          },
          tool = "ffmpeg",
        },
        {
          depends_on = [
            "step-3-0-media-tagger-audio-to-audio-metadata",
            "step-3-0-media-tagger-audio-to-audio-apply",
          ],
          id = "step-3-0-media-tagger-audio-to-audio-media-tag-edit",
          inputs = {
            content = "${step_output.step-3-0-media-tagger-audio-to-audio-apply.primary}",
            cover_art_content = "${step_output.step-3-0-media-tagger-audio-to-audio-metadata.sandbox_artifacts}",
            ffmetadata_content = "${step_output.step-3-0-media-tagger-audio-to-audio-metadata.content}",
          },
          max_retries = 0,
          outputs = {
            content = {
              capture = "file:output/tagged",
              name = "content",
            },
          },
          tool = "mediapm.tools.media-tag-edit@blake3:2222222222222222222222222222222222222222222222222222222222222222",
        },
      ],
    },
  ],
}
