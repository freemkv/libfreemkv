//! Parts of the front of the file: EBML header, SeekHead, track details and Chapters.

use super::color::write_hdr10;
use super::fixups::{ChannelFixup, ChannelSource, ChannelTally, FlagInterlacedFixup};
use super::{MkvTrack, ebml};
use std::io::{self, Seek, Write};
use titles::Chapter;

// Bytes of a FieldOrder element with a 1-byte value (ID 0x9D, size, value).
const FIELD_ORDER_LEN: usize = 3;

// Bytes of one Seek entry: its ID and size (3), SeekID (3 + 4) and SeekPosition (3 + 8).
pub(super) const SEEK_ENTRY_LEN: usize = 21;

// Write an element with a 1-byte value that may be corrected later; the value's file offset.
pub(super) fn write_byte_at<W: Write + Seek>(w: &mut W, id: u32, value: u8) -> io::Result<u64> {
    ebml::write_uint(w, id, value.into())?;
    Ok(w.stream_position()? - 1)
}

pub(super) fn write_ebml_header<W: Write + Seek>(w: &mut W) -> io::Result<()> {
    let pos = ebml::start_master(w, ebml::EBML)?;
    ebml::write_uint(w, ebml::EBML_VERSION, 1)?;
    ebml::write_uint(w, ebml::EBML_READ_VERSION, 1)?;
    ebml::write_uint(w, ebml::EBML_MAX_ID_LENGTH, 4)?;
    ebml::write_uint(w, ebml::EBML_MAX_SIZE_LENGTH, 8)?;
    ebml::write_string(w, ebml::EBML_DOC_TYPE, "matroska")?;
    ebml::write_uint(w, ebml::EBML_DOC_TYPE_VERSION, 4)?;
    ebml::write_uint(w, ebml::EBML_DOC_TYPE_READ_VERSION, 2)?;
    ebml::end_master(w, pos)
}

// A SeekHead with an entry of `SEEK_ENTRY_LEN` bytes per target. Returns each target with the
// file offset of its 8-byte SeekPosition value, to fill in at the end.
pub(super) fn write_seekhead<W: Write + Seek>(
    w: &mut W,
    with_chapters: bool,
) -> io::Result<Vec<(u32, u64)>> {
    let pos = ebml::start_master(w, ebml::SEEK_HEAD)?;
    let chapters = with_chapters.then_some(ebml::CHAPTERS);
    let mut fixups = Vec::new();
    for target in [ebml::INFO, ebml::TRACKS]
        .into_iter()
        .chain(chapters)
        .chain([ebml::CUES, ebml::TAGS])
    {
        ebml::write_id(w, ebml::SEEK)?;
        ebml::write_size(w, SEEK_ENTRY_LEN as u64 - 3)?;
        ebml::write_binary(w, ebml::SEEK_ID, &target.to_be_bytes())?;
        ebml::write_binary(w, ebml::SEEK_POSITION, &[0; 8])?;
        fixups.push((target, w.stream_position()? - 8));
    }
    ebml::end_master(w, pos)?;
    Ok(fixups)
}

// A BlockAdditionMapping with the configuration record `record` of type `kind`. `value` is the
// BlockAddID its blocks use, where they do.
pub(super) fn write_mapping<W: Write + Seek>(
    w: &mut W,
    value: Option<u64>,
    kind: u64,
    record: &[u8],
) -> io::Result<()> {
    let pos = ebml::start_master(w, ebml::BLOCK_ADDITION_MAPPING)?;
    if let Some(value) = value {
        ebml::write_uint(w, ebml::BLOCK_ADD_ID_VALUE, value)?;
    }
    ebml::write_uint(w, ebml::BLOCK_ADD_ID_TYPE, kind)?;
    ebml::write_binary(w, ebml::BLOCK_ADD_ID_EXTRA_DATA, record)?;
    ebml::end_master(w, pos)
}

// The Video element of a track of known size. The scan type is corrected at the end.
pub(super) fn write_video<W: Write + Seek>(
    w: &mut W,
    track: &MkvTrack,
) -> io::Result<FlagInterlacedFixup> {
    let pos = ebml::start_master(w, ebml::VIDEO)?;
    ebml::write_uint(w, ebml::PIXEL_WIDTH, track.pixel_width.into())?;
    ebml::write_uint(w, ebml::PIXEL_HEIGHT, track.pixel_height.into())?;
    let flag = ebml::interlaced_flag(track.interlaced) as u8;
    let value_offset = write_byte_at(w, ebml::FLAG_INTERLACED, flag)?;
    let ordered = track.interlaced && track.field_order != ebml::FIELD_ORDER_UNDETERMINED;
    let start = w.stream_position()?;
    if ordered {
        ebml::write_uint(w, ebml::FIELD_ORDER, track.field_order.into())?;
    } else if track.codec_id == ebml::CODEC_MPEG2 {
        // Only MPEG-2 pictures measure a field order: reserve its size for finish().
        w.write_all(&ebml::void_element(FIELD_ORDER_LEN)?)?;
    }
    let end = w.stream_position()?;
    if track.display_width > 0 && track.display_height > 0 {
        ebml::write_uint(w, ebml::DISPLAY_WIDTH, track.display_width.into())?;
        ebml::write_uint(w, ebml::DISPLAY_HEIGHT, track.display_height.into())?;
    }
    if track.colour_matrix > 0 || track.colour_transfer > 0 || track.hdr10.is_some() {
        let colour = ebml::start_master(w, ebml::COLOUR)?;
        ebml::write_uint(w, ebml::MATRIX_COEFFICIENTS, track.colour_matrix.into())?;
        ebml::write_uint(
            w,
            ebml::TRANSFER_CHARACTERISTICS,
            track.colour_transfer.into(),
        )?;
        ebml::write_uint(w, ebml::PRIMARIES, track.colour_primaries.into())?;
        ebml::write_uint(w, ebml::RANGE, track.colour_range.into())?;
        if let Some(h) = &track.hdr10 {
            write_hdr10(w, h)?;
        }
        ebml::end_master(w, colour)?;
    }
    ebml::end_master(w, pos)?;
    Ok(FlagInterlacedFixup {
        value_offset,
        field_order_span: (end > start).then_some((start, end - start)),
        initial_field_order: ordered.then_some(track.field_order),
        initial_interlaced: track.interlaced,
        progressive_pics: 0,
        interlaced_pics: 0,
        tff_pics: 0,
        bff_pics: 0,
    })
}

// The Audio element, without what is unknown. `number` is the track's, for the log. The channel
// count is corrected later where the bitstream states it.
pub(super) fn write_audio<W: Write + Seek>(
    w: &mut W,
    number: usize,
    track: &MkvTrack,
    name_layout: Option<u64>,
) -> io::Result<Option<ChannelFixup>> {
    let source = match track.codec_id {
        ebml::CODEC_AC3 => Some(ChannelSource::Ac3),
        ebml::CODEC_MP2 => Some(ChannelSource::MpegLayerII(Default::default())),
        ebml::CODEC_DTS => Some(ChannelSource::Dts),
        ebml::CODEC_TRUEHD => Some(ChannelSource::TrueHd),
        ebml::CODEC_EAC3 => Some(ChannelSource::Eac3),
        _ => None,
    };
    // Matroska reads an absent count as 1; where the bitstream states the count, that 1 is
    // written as a placeholder to correct.
    let channels = track.channels.max(source.is_some().into());
    if channels == 0 {
        tracing::warn!(
            target: "mkv",
            track = number,
            "audio track's channel count is unknown; Channels is not written and players read it as 1"
        );
    }
    let known_rate = track.sample_rate > 0.0;
    if !known_rate && channels == 0 && track.bit_depth == 0 {
        return Ok(None);
    }
    let pos = ebml::start_master(w, ebml::AUDIO)?;
    if known_rate {
        ebml::write_float(w, ebml::SAMPLING_FREQUENCY, track.sample_rate)?;
    } else {
        tracing::warn!(
            target: "mkv",
            track = number,
            "audio track's sample rate is unknown; SamplingFrequency is not written"
        );
    }
    let mut fixup = None;
    if channels > 0 {
        let value_offset = write_byte_at(w, ebml::CHANNELS, channels)?;
        fixup = source.map(|source| ChannelFixup {
            value_offset,
            claimed: track.channels,
            written: channels,
            settled: false,
            tally: ChannelTally::default(),
            core_tally: ChannelTally::default(),
            source,
            name_layout,
        });
    }
    if track.bit_depth > 0 {
        ebml::write_uint(w, ebml::BIT_DEPTH, track.bit_depth.into())?;
    }
    ebml::end_master(w, pos)?;
    Ok(fixup)
}

pub(super) fn write_chapters<W: Write + Seek>(w: &mut W, chapters: &[Chapter]) -> io::Result<()> {
    let pos = ebml::start_master(w, ebml::CHAPTERS)?;
    let edition = ebml::start_master(w, ebml::EDITION_ENTRY)?;
    for (uid, chapter) in (1..).zip(chapters) {
        let atom = ebml::start_master(w, ebml::CHAPTER_ATOM)?;
        ebml::write_uint(w, ebml::CHAPTER_UID, uid)?;
        let start_ns = (chapter.time_secs * 1_000_000_000.0) as u64;
        ebml::write_uint(w, ebml::CHAPTER_TIME_START, start_ns)?;
        let display = ebml::start_master(w, ebml::CHAPTER_DISPLAY)?;
        ebml::write_string(w, ebml::CHAP_STRING, &chapter.name)?;
        ebml::write_string(w, ebml::CHAP_LANGUAGE, "und")?;
        ebml::end_master(w, display)?;
        ebml::end_master(w, atom)?;
    }
    ebml::end_master(w, edition)?;
    ebml::end_master(w, pos)
}
