//! Whole program streams for tests: a title with its frames as a DVD has them, and a clear
//! stream of 2048-byte packs.

use crate::MpgSink;
use crate::mpg::pack;
use packetizer::decode_ts::test_es;
use packetizer::test_util::pes_frame;
use packetizer::{Frame, FrameSink};
use std::collections::BTreeMap;
use titles::test_util::{audio_stream, video_stream};
use titles::{
    AudioStream, Codec, ColorSpace, DiscTitle, FrameRate, LabelQualifier, Resolution, Stream,
    SubtitleStream, VideoStream,
};

/// A millisecond in nanoseconds.
pub const MS: i64 = 1_000_000;

/// A 13818-2 sequence header (4:3, bit_rate 0x3FFFF) with its sequence_extension (MP@ML).
pub fn seq_header(w: u16, h: u16, frc: u8, vbv: u16, low_delay: bool) -> Vec<u8> {
    let bits: u64 = (u64::from(w) << 52)
        | (u64::from(h) << 40)
        | (2 << 36)
        | (u64::from(frc) << 32)
        | (0x3FFFF << 14)
        | (1 << 13)
        | (u64::from(vbv & 0x3FF) << 3);
    let mut v = vec![0, 0, 1, 0xB3];
    v.extend_from_slice(&bits.to_be_bytes());
    // extension id 1, profile_and_level 0x48, progressive 0, 4:2:0, no size/rate
    // extensions, marker, vbv extension 0, low_delay, frame rate extensions 0.
    v.extend_from_slice(&[
        0,
        0,
        1,
        0xB5,
        0x14,
        0x82,
        0x00,
        0x01,
        0x00,
        u8::from(low_delay) << 7,
    ]);
    v
}

/// group_of_pictures_header: time code 0 (marker set), closed_gop 1 (no leading B pictures).
pub fn gop_header() -> Vec<u8> {
    vec![0, 0, 1, 0xB8, 0x00, 0x08, 0x00, 0x40]
}

/// What [`fixture`] makes.
#[derive(Clone)]
pub struct Opts {
    pub secs: i64,
    pub audio_lead_ms: i64,
    /// Display milliseconds with no video (a damage gap), `(from, len)`.
    pub gap: Option<(i64, i64)>,
    pub i_size: usize,
    pub spu_tracks: usize,
    pub lpcm: bool,
}

impl Default for Opts {
    fn default() -> Self {
        Self {
            secs: 6,
            audio_lead_ms: 0,
            gap: None,
            i_size: 40_000,
            spu_tracks: 1,
            lpcm: true,
        }
    }
}

/// Access units per `(stream id, sub-stream id)`: length, and where the picture starts.
pub type Aus = BTreeMap<(u8, Option<u8>), Vec<(usize, usize)>>;

/// A title and its frames.
pub struct Fx {
    pub title: DiscTitle,
    pub frames: Vec<Frame>,
    /// Input ES per track, frame by frame.
    pub input: BTreeMap<usize, Vec<(i64, Vec<u8>)>>,
    pub aus: Aus,
}

/// The time of the first picture.
pub const VIDEO_START_NS: i64 = 500 * MS;

/// A title as a DVD has it: MPEG-2 video, MPEG audio with its extension, AC-3, DTS, and, as `o`
/// says, LPCM and subtitles.
pub fn fixture(o: &Opts) -> Fx {
    let mut streams = vec![Stream::Video(VideoStream {
        resolution: Resolution::R576i,
        frame_rate: FrameRate::F25,
        color_space: ColorSpace::Bt470bg,
        ..video_stream(0xE0, Codec::Mpeg2)
    })];
    let audio = |pid: u16, codec: Codec, lang: &str, label: &str| {
        Stream::Audio(AudioStream {
            language: lang.into(),
            label: label.to_string().into(),
            ..audio_stream(pid, codec)
        })
    };
    streams.push(audio(0x00C0, Codec::Mp2, "eng", ""));
    streams.push(audio(
        0x00D0,
        Codec::Mp2,
        "eng",
        titles::MP2_EXTENSION_LABEL,
    ));
    streams.push(audio(0xBD80, Codec::Ac3, "fra", ""));
    streams.push(audio(0xBD88, Codec::Dts, "deu", ""));
    if o.lpcm {
        streams.push(audio(0xBDA0, Codec::Lpcm, "spa", ""));
        streams.push(audio(0xBDA1, Codec::Lpcm, "ita", ""));
    }
    let palette = titles::dvd_streams::format_palette(&[[0, 0x80, 0x80, 0x80]; 16], 720, 576);
    for k in 0..o.spu_tracks {
        streams.push(Stream::Subtitle(SubtitleStream {
            pid: 0x20 + k as u16,
            codec: Codec::DvdSub,
            language: if k == 0 { "eng".into() } else { "nld".into() },
            forced: k == 0,
            qualifier: LabelQualifier::None,
            codec_data: Some(palette.clone().into()),
        }));
    }
    let title = DiscTitle {
        codec_privates: vec![None; streams.len()],
        streams,
        ..DiscTitle::empty()
    };
    let mut ev: Vec<(i64, usize, Frame)> = Vec::new();
    let mut input: BTreeMap<usize, Vec<(i64, Vec<u8>)>> = BTreeMap::new();
    let mut aus: Aus = BTreeMap::new();
    let mut add = |ev: &mut Vec<(i64, usize, Frame)>,
                   key_ns: i64,
                   track: usize,
                   pts: i64,
                   key: bool,
                   data: Vec<u8>,
                   k: Option<((u8, Option<u8>), usize)>| {
        input.entry(track).or_default().push((pts, data.clone()));
        if let Some((kk, mark)) = k {
            aus.entry(kk).or_default().push((data.len(), mark));
        }
        let seq = ev.len();
        let _ = seq;
        ev.push((key_ns, track, pes_frame(track, pts, key, data)));
    };
    // Video: closed GOPs of 10, decode I0 P3 B1 B2 P6 B4 B5 P9 B7 B8, 25 fps.
    let order: [(usize, u8); 10] = [
        (0, 1),
        (3, 2),
        (1, 3),
        (2, 3),
        (6, 2),
        (4, 3),
        (5, 3),
        (9, 2),
        (7, 3),
        (8, 3),
    ];
    let gops = o.secs * 25 / 10;
    for g in 0..gops {
        let display0 = g * 10;
        let t0 = display0 * 40;
        if o.gap
            .is_some_and(|(from, len)| t0 + 400 > from && t0 < from + len)
        {
            continue;
        }
        for (k, &(d, coding)) in order.iter().enumerate() {
            let mut data = Vec::new();
            if k == 0 {
                data.extend(seq_header(720, 576, 3, 112, false));
                data.extend(gop_header());
            }
            let mark = data.len();
            let mut pic = test_es::mpeg2_pic(coding, 3);
            // temporal_reference (10 bits): the picture's display index in its GOP (13818-2).
            pic[4] = (d >> 2) as u8;
            pic[5] = ((d as u8 & 3) << 6) | (coding << 3);
            data.extend(pic);
            let size = match coding {
                1 => o.i_size,
                2 => 15_000,
                _ => 6_000,
            };
            data.resize(size.max(data.len()), 0x55);
            let pts = VIDEO_START_NS + (display0 + d as i64) * 40 * MS;
            let arrive = VIDEO_START_NS + (display0 + k as i64 - 1) * 40 * MS;
            add(
                &mut ev,
                arrive,
                0,
                pts,
                coding == 1,
                data,
                Some(((0xE0, None), mark)),
            );
        }
    }
    let a0 = VIDEO_START_NS - o.audio_lead_ms * MS;
    let end = VIDEO_START_NS + o.secs * 1_000 * MS;
    // MPEG-1 Layer II, 24 ms, and its 13818-3 extension frame with the same PTS (MS-20).
    let mut t = a0;
    while t < end {
        // MPEG-1 Layer II, 256 kbit/s, 48 kHz, stereo, no CRC: 144·256000/48000 = 768 B.
        let mut f = vec![0xFF, 0xFD, 0xC4, 0x00];
        f.resize(768, 0x33);
        add(&mut ev, t, 1, t, true, f, Some(((0xC0, None), 0)));
        let mut x = vec![0x7F, 0xF0, 0x12, 0x34];
        x.resize(256, 0x44);
        add(&mut ev, t, 2, t, true, x, Some(((0xD0, None), 0)));
        t += 24 * MS;
    }
    // AC-3 32 ms / 1792 B; DTS 512 samples / 2012 B.
    let mut k = 0i64;
    while a0 + k * 32 * MS < end {
        // A decodable AC-3 syncframe: 48 kHz, frmsizecod 30 (448 kbit/s, 1792 B), bsid 8, CRC.
        let mut f = vec![0x0B, 0x77, 0, 0, 0x1E, 0x40];
        f.resize(1_792, 0x66);
        let c = packetizer::codec::crc::crc16_ansi(&f[2..1_790]);
        f[1_790..].copy_from_slice(&c.to_be_bytes());
        let t = a0 + k * 32 * MS;
        add(&mut ev, t, 3, t, true, f, Some(((0xBD, Some(0x80)), 0)));
        k += 1;
    }
    let mut k = 0i64;
    while a0 + k * 512 * 1_000_000_000 / 48_000 < end {
        // A DTS core frame: normal, 512 samples (NBLKS 15), 48 kHz, FSIZE 2011.
        let mut f = vec![0u8; 2_012];
        f[..4].copy_from_slice(&[0x7F, 0xFE, 0x80, 0x01]);
        let fsize = 2_011usize;
        f[4] = 0x80 | (31 << 2);
        f[5] = (15 << 2) | ((fsize >> 12) & 3) as u8;
        f[6] = (fsize >> 4) as u8;
        f[7] = ((fsize & 0x0F) << 4) as u8;
        f[8] = 13 << 2;
        let t = a0 + k * 512 * 1_000_000_000 / 48_000;
        add(&mut ev, t, 4, t, true, f, Some(((0xBD, Some(0x88)), 0)));
        k += 1;
    }
    let mut next = 5;
    if o.lpcm {
        // LPCM IR: 10 ms of 24-bit stereo; track 5 from a 16-bit source, 6 truly 24-bit.
        let mut k = 0i64;
        while a0 + k * 10 * MS < end {
            let t = a0 + k * 10 * MS;
            for (track, low) in [(5, 0u8), (6, 0x21u8)] {
                let mut f = Vec::with_capacity(480 * 6);
                for s in 0..960u32 {
                    f.extend_from_slice(&[(s >> 3) as u8, (s * 7) as u8, low]);
                }
                add(&mut ev, t, track, t, true, f, None);
            }
            k += 1;
        }
        next = 7;
    }
    for sp in 0..o.spu_tracks {
        let mut t = VIDEO_START_NS + 200 * MS + sp as i64 * 7 * MS;
        while t < end {
            let mut f = vec![0x0B, 0xB8];
            f.resize(3_000, 0x11);
            add(
                &mut ev,
                t,
                next + sp,
                t,
                true,
                f,
                Some(((0xBD, Some(0x20 + sp as u8)), 0)),
            );
            t += 2_000 * MS;
        }
    }
    ev.sort_by_key(|e| (e.0, e.1));
    Fx {
        title,
        frames: ev.into_iter().map(|e| e.2).collect(),
        input,
        aus,
    }
}

/// 24-bit IR of a 16-bit source reads back at its native 16-bit depth.
pub fn native_depth(ir: Vec<u8>) -> Vec<u8> {
    if packetizer::codec::lpcm::dvd_bits_needed(&ir) != 16 {
        return ir;
    }
    ir.as_chunks::<3>()
        .0
        .iter()
        .flat_map(|s| [s[0], s[1]])
        .collect()
}

/// A clear program stream of 2048-byte packs carrying `pics` as one video stream: 11172-1
/// packs whose packets carry the STD buffer field and a PTS, or
/// 13818-1 packs with `stuffing` pack-stuffing bytes. Returns the file and the video ES.
pub fn clear_ps(mpeg1: bool, stuffing: usize) -> (Vec<u8>, Vec<u8>) {
    clear_ps_with_lead(mpeg1, stuffing, 0)
}

/// `clear_ps` with `lead` bytes of user data ahead of the first sequence header.
pub fn clear_ps_with_lead(mpeg1: bool, stuffing: usize, lead: usize) -> (Vec<u8>, Vec<u8>) {
    let mut es = Vec::new();
    if lead > 0 {
        es.extend_from_slice(&[0, 0, 1, 0xB2]);
        es.resize(lead, 0x5A);
    }
    let mut starts = Vec::new();
    for k in 0..30u64 {
        starts.push((es.len(), 45_000 + k * 3_600));
        if k == 0 {
            es.extend(if mpeg1 {
                test_es::mpeg1_seq(3)
            } else {
                test_es::mpeg2_seq(3, false)
            });
        }
        es.extend(test_es::mpeg2_pic(if k == 0 { 1 } else { 2 }, 3));
        es.resize(es.len() + 5_000, 0x55);
    }
    let ts = |prefix: u8, t: u64| {
        [
            (prefix << 4) | (((t >> 29) & 0x0E) as u8) | 1,
            (t >> 22) as u8,
            1 | (((t >> 14) & 0xFE) as u8),
            (t >> 7) as u8,
            1 | (((t << 1) & 0xFE) as u8),
        ]
    };
    let mut out = Vec::new();
    let mut at = 0;
    let mut scr = 0u64;
    while at < es.len() {
        // The PTS of a picture whose first byte this packet will hold.
        let pts = |room: usize| {
            starts
                .iter()
                .find(|(o, _)| *o >= at && *o < at + room)
                .map(|&(_, t)| t)
        };
        let mut pk = Vec::new();
        if mpeg1 {
            pk.extend_from_slice(&[0, 0, 1, 0xBA, 0x21, 0, 1, 0, 1, 0x80, 0x1B, 0x83]);
            let head = 6 + 2 + 5;
            let t = pts(2048 - 12 - head);
            let room = 2048 - 12 - 6 - 2 - if t.is_some() { 5 } else { 1 };
            let n = room.min(es.len() - at);
            let mut body = vec![0x40 | 0x20, 46]; // STD buffer: scale 1, 46 KiB
            match t {
                Some(t) => body.extend_from_slice(&ts(0b0010, t)),
                None => body.push(0x0F),
            }
            body.extend_from_slice(&es[at..at + n]);
            pk.extend_from_slice(&[0, 0, 1, 0xE0]);
            pk.extend_from_slice(&(body.len() as u16).to_be_bytes());
            pk.extend(body);
            at += n;
        } else {
            pk.extend(pack::pack_header(scr, 25_200, stuffing));
            let t = pts(2048 - pk.len() - 14);
            let f = pack::PesFields {
                pts: t,
                ..Default::default()
            };
            let n = (2048 - pk.len() - pack::pes_header_len(&f)).min(es.len() - at);
            pk.extend(pack::pes_header(0xE0, &f, n));
            pk.extend_from_slice(&es[at..at + n]);
            at += n;
        }
        let pad = 2048 - pk.len();
        if pad >= pack::MIN_PADDING_PES {
            pk.extend(pack::padding_pes(pad));
        }
        // Too little for a padding packet: zeros, which readers skip.
        pk.resize(2048, 0);
        assert_eq!(pk.len(), 2048);
        out.extend(pk);
        scr += 27_000;
    }
    out.extend_from_slice(&[0, 0, 1, 0xB9]);
    (out, es)
}

/// The program stream [`MpgSink`] writes of `frames`.
pub fn write_mpg(title: &DiscTitle, frames: &[Frame]) -> Vec<u8> {
    let mut sink = MpgSink::create(Vec::new(), title).expect("create");
    for f in frames {
        sink.write(f).expect("write");
    }
    sink.finish().expect("finish");
    sink.into_writer()
}
