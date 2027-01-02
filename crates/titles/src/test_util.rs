//! Title and frame parts for tests: each function takes what a test is about and fills in the
//! rest, so a test states another field only when that field matters (`..video_stream(..)`).

use crate::disc::{
    AudioChannels, AudioStream, Clip, Codec, ColorSpace, Extent, FrameRate, HdrFormat,
    LabelPurpose, LabelQualifier, Resolution, SampleRate, SubtitleStream, VideoStream,
};
use crate::mux::ts::PesPacket;
use crate::pes::PesFrame;

/// A 1080p SDR stream at 23.976 fps.
pub(crate) fn video_stream(pid: u16, codec: Codec) -> VideoStream {
    VideoStream {
        pid,
        codec,
        resolution: Resolution::R1080p,
        frame_rate: FrameRate::F23_976,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    }
}

/// An English stereo stream at 48 kHz.
pub(crate) fn audio_stream(pid: u16, codec: Codec) -> AudioStream {
    AudioStream {
        pid,
        codec,
        channels: AudioChannels::Stereo,
        language: "eng".into(),
        sample_rate: SampleRate::S48,
        secondary: false,
        purpose: LabelPurpose::Normal,
        label: Default::default(),
    }
}

/// An English stream that is not forced.
pub(crate) fn subtitle_stream(pid: u16, codec: Codec) -> SubtitleStream {
    SubtitleStream {
        pid,
        codec,
        language: "eng".into(),
        forced: false,
        qualifier: LabelQualifier::None,
        codec_data: None,
    }
}

/// A clip from `in_time` to `out_time` (45 kHz), of the duration these give.
pub(crate) fn clip(id: &str, in_time: u32, out_time: u32) -> Clip {
    Clip {
        clip_id: id.into(),
        in_time,
        out_time,
        duration_secs: f64::from(out_time.saturating_sub(in_time)) / 45_000.0,
        source_packets: 0,
        feed_span: None,
        marks_on_pes_clock: true,
    }
}

pub(crate) fn extent(start_lba: u32, sector_count: u32) -> Extent {
    Extent {
        start_lba,
        sector_count,
    }
}

pub(crate) fn pes_frame(track: usize, pts: i64, keyframe: bool, data: Vec<u8>) -> PesFrame {
    PesFrame {
        track,
        pts,
        keyframe,
        data,
        source: None,
        duration_ns: None,
        discard_padding_ns: 0,
        coding: None,
    }
}

pub(crate) fn pes_packet(pid: u16, pts: Option<i64>, data: Vec<u8>) -> PesPacket {
    PesPacket {
        pid,
        pts,
        dts: None,
        data,
        source: None,
        discontinuity: false,
    }
}
