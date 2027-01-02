use super::*;
use crate::boxes::{bx, fullbox};
use crate::tests::nal;
use packetizer::FrameSink as _;
use packetizer::test_util::{dolby::ac3_frame_5_1, pes_frame};
use std::collections::HashSet;
use std::io::Cursor;
use titles::test_util::{audio_stream, video_stream};

type Reader = Mp4Reader<Cursor<Vec<u8>>>;

// An hvcC of no meaning to this crate.
const HVCC: [u8; 5] = [0xAA, 0xBB, 0xCC, 0xDD, 0xEE];
// The header of a 96-byte DTS core frame at 48 kHz.
const DTS_CORE: [u8; 12] = [
    0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, 0x02, 0x00,
];

// ── files ────────────────────────────────────────────────────────────────────

fn be(words: &[u32]) -> Vec<u8> {
    words.iter().flat_map(|w| w.to_be_bytes()).collect()
}

// A box whose size runs past everything around it.
fn damaged(kind: &[u8; 4]) -> Vec<u8> {
    [&be(&[0x7FFF_FFFF])[..], kind, &[0; 8]].concat()
}

fn stsd(fourcc: &[u8; 4], entry: &[u8]) -> Vec<u8> {
    [be(&[0, 1]), bx(fourcc, entry)].concat()
}

// The body of a VisualSampleEntry (ISO/IEC 14496-12 §12.1.3).
fn visual_entry(width: u16, height: u16, children: &[u8]) -> Vec<u8> {
    let size = [width.to_be_bytes(), height.to_be_bytes()].concat();
    [&[0u8; 24][..], &size, &[0; 50], children].concat()
}

// The body of an AudioSampleEntry (§12.2.3) of 16 bits at 48 kHz.
fn audio_entry(channels: u16, children: &[u8]) -> Vec<u8> {
    let rate = (48_000u32 << 16).to_be_bytes();
    let channels = channels.to_be_bytes();
    [
        &[0u8; 16][..],
        &channels,
        &[0, 16, 0, 0, 0, 0],
        &rate,
        children,
    ]
    .concat()
}

// An `esds` payload: the optional fields of its ES_Descriptor as `flags` and `extra` give them,
// then the object type, then `info` behind the DecoderConfigDescriptor.
fn esds_with(flags: u8, extra: &[u8], oti: u8, info: &[u8]) -> Vec<u8> {
    let es = [0, 0, 0, 0, 0x03, 25, 0, 1, flags];
    [&es[..], extra, &[0x04, 17, oti, 0x15], &[0; 11], info].concat()
}

fn esds(oti: u8, asc: &[u8]) -> Vec<u8> {
    esds_with(0, &[], oti, &[&[0x05, asc.len() as u8][..], asc].concat())
}

// An `stz2` box of `count` samples in fields of `bits`.
fn stz2(bits: u8, count: u32, sizes: &[u8]) -> Vec<u8> {
    fullbox(
        b"stz2",
        0,
        0,
        &[&[0, 0, 0, bits][..], &count.to_be_bytes(), sizes].concat(),
    )
}

// What a `trak` is built from. The tables are their words behind version and flags, and one
// without words is left out.
#[derive(Clone)]
struct Trak {
    // Boxes ahead of `mdia`.
    front: Vec<u8>,
    timescale: u32,
    handler: &'static [u8],
    stsd: Vec<u8>,
    stsz: Vec<u32>,
    stco: Vec<u32>,
    stsc: Vec<u32>,
    stts: Vec<u32>,
    // More boxes at the end of `stbl`.
    more: Vec<u8>,
}

// A track of one 10-byte sample at the start of the file.
fn trak(handler: &'static [u8; 4], fourcc: &[u8; 4], entry: &[u8]) -> Trak {
    let trak = Trak {
        front: vec![],
        timescale: 48_000,
        handler,
        stsd: stsd(fourcc, entry),
        stsz: vec![],
        stco: vec![],
        stsc: vec![],
        stts: vec![],
        more: vec![],
    };
    trak.even(1)
}

fn ac3() -> Trak {
    trak(b"soun", b"ac-3", &audio_entry(2, &[]))
}

fn avc(width: u16, height: u16, children: &[u8]) -> Trak {
    trak(b"vide", b"avc1", &visual_entry(width, height, children))
}

impl Trak {
    fn with(mut self, change: impl FnOnce(&mut Self)) -> Self {
        change(&mut self);
        self
    }

    // `n` samples of 10 bytes and 1000 ticks in one chunk at the start of the file.
    fn even(self, n: u32) -> Self {
        Self {
            stsz: vec![10, n],
            stco: vec![1, 0],
            stsc: vec![1, 1, n, 1],
            stts: vec![1, n, 1000],
            ..self
        }
    }

    // Samples of these sizes and 1000 ticks, in chunks at these offsets.
    fn samples(self, sizes: &[u32], chunks: &[u32], stsc: &[[u32; 3]]) -> Self {
        let n = sizes.len() as u32;
        Self {
            stsz: [&[0, n][..], sizes].concat(),
            stco: [&[chunks.len() as u32][..], chunks].concat(),
            stsc: [&[stsc.len() as u32][..], stsc.as_flattened()].concat(),
            stts: vec![1, n, 1000],
            ..self
        }
    }

    fn build(&self) -> Vec<u8> {
        let table = |kind: &[u8; 4], words: &[u32]| match words {
            [] => vec![],
            _ => fullbox(kind, 0, 0, &be(words)),
        };
        let stbl = [
            bx(b"stsd", &self.stsd),
            table(b"stsz", &self.stsz),
            table(b"stco", &self.stco),
            table(b"stsc", &self.stsc),
            table(b"stts", &self.stts),
            self.more.clone(),
        ];
        let mdia = [
            fullbox(b"mdhd", 0, 0, &be(&[0, 0, self.timescale, 0, 0])),
            fullbox(b"hdlr", 0, 0, &[&[0; 4][..], self.handler].concat()),
            bx(b"minf", &bx(b"stbl", &stbl.concat())),
        ];
        let mdia = bx(b"mdia", &mdia.concat());
        bx(b"trak", &[self.front.clone(), mdia].concat())
    }
}

fn open(file: Vec<u8>) -> io::Result<Reader> {
    Mp4Reader::from_reader(Cursor::new(file), "t".into())
}

fn open_moov(children: &[Vec<u8>]) -> io::Result<Reader> {
    open(bx(b"moov", &children.concat()))
}

// A file of `mdat`, whose body starts at offset 8, and `moov`.
fn open_with(mdat: &[u8], traks: &[Vec<u8>]) -> Reader {
    open([bx(b"mdat", mdat), bx(b"moov", &traks.concat())].concat()).unwrap()
}

fn is_invalid(e: &io::Error) -> bool {
    let inner = e.get_ref().and_then(|e| e.downcast_ref::<Error>());
    inner == Some(&Error::Invalid)
}

fn first_audio(rd: &Reader) -> AudioStream {
    match rd.info().streams.first() {
        Some(DiscStream::Audio(a)) => a.clone(),
        other => panic!("expected audio, got {other:?}"),
    }
}

fn read_audio(trak: Trak) -> AudioStream {
    first_audio(&open_moov(&[trak.build()]).unwrap())
}

fn read_video(trak: Trak) -> VideoStream {
    match open_moov(&[trak.build()]).unwrap().info().streams.first() {
        Some(DiscStream::Video(v)) => v.clone(),
        other => panic!("expected video, got {other:?}"),
    }
}

// The codec and PID of each stream.
fn listed(rd: &Reader) -> Vec<(Codec, u16)> {
    let codec = |s: &DiscStream| match s {
        DiscStream::Video(v) => v.codec,
        DiscStream::Audio(a) => a.codec,
        DiscStream::Subtitle(s) => s.codec,
    };
    (rd.info().streams.iter())
        .map(|s| (codec(s), s.pid()))
        .collect()
}

fn frames<R: Read + Seek + Send>(rd: &mut Mp4Reader<R>) -> Vec<Frame> {
    std::iter::from_fn(|| rd.read().unwrap()).collect()
}

impl<R: Read + Seek> Mp4Reader<R> {
    // Every sample, in the order `read` takes them.
    fn all_samples(&self) -> Vec<SampleRef> {
        let mut plan = Plan::new(&self.tracks);
        std::iter::from_fn(|| plan.pop(&self.tracks)).collect()
    }
}

// A file of `len` bytes, zeros behind `prefix`, that takes no memory.
struct BigFile {
    prefix: Vec<u8>,
    pos: u64,
    len: u64,
}

impl Read for BigFile {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = (out.len() as u64).min(self.len.saturating_sub(self.pos)) as usize;
        out[..n].fill(0);
        let held = self.prefix.get(self.pos as usize..).unwrap_or_default();
        let held = &held[..held.len().min(n)];
        out[..held.len()].copy_from_slice(held);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for BigFile {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        self.pos = match from {
            SeekFrom::Start(pos) => pos,
            SeekFrom::End(off) => self.len.wrapping_add_signed(off),
            SeekFrom::Current(off) => self.pos.wrapping_add_signed(off),
        };
        Ok(self.pos)
    }
}

// A file that counts the reads that reach it.
struct Counted {
    file: Cursor<Vec<u8>>,
    reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Read for Counted {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.file.read(out)
    }
}

impl Seek for Counted {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        self.file.seek(from)
    }
}

// A file whose reads at offset `bad` fail.
struct BadSpot {
    file: Cursor<Vec<u8>>,
    bad: u64,
}

impl Read for BadSpot {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.file.position() == self.bad {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.file.read(out)
    }
}

impl Seek for BadSpot {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        self.file.seek(from)
    }
}

// ── what the writer writes ───────────────────────────────────────────────────

fn ac3_frame(end: [u8; 2]) -> Vec<u8> {
    [&ac3_frame_5_1()[..], &end].concat()
}

// A file of 1080p HEVC and one audio track.
fn muxed(audio: AudioStream, frames: &[Frame]) -> Vec<u8> {
    let mut title = DiscTitle::empty();
    title.streams = vec![
        DiscStream::Video(video_stream(0x1011, Codec::Hevc)),
        DiscStream::Audio(audio),
    ];
    title.codec_privates = vec![Some(HVCC.to_vec()), None];
    let mut file = Cursor::new(Vec::new());
    let mut sink = crate::Mp4Sink::create(&mut file, &title).unwrap();
    for frame in frames {
        sink.write(frame).unwrap();
    }
    sink.finish().unwrap();
    drop(sink);
    file.into_inner()
}

// Pictures at 25 fps in the order I P B B, so a composition offset is negative; the audio
// frames differ in their bytes only, so a wrong sample offset shows.
#[test]
fn a_written_file_reads_back() {
    const PICTURE: i64 = 40_000_000;
    let written = [
        pes_frame(0, 0, true, nal(700, 0x10)),
        pes_frame(1, 0, true, ac3_frame([0xFF, 0xFF])),
        pes_frame(1, 32_000_000, true, ac3_frame([0x5A, 0xA5])),
        pes_frame(0, 3 * PICTURE, false, nal(350, 0x20)),
        pes_frame(0, PICTURE, false, nal(80, 0x30)),
        pes_frame(0, 2 * PICTURE, false, nal(88, 0x40)),
    ];
    let mut rd = open(muxed(audio_stream(0x1100, Codec::Ac3), &written)).unwrap();
    assert_eq!(listed(&rd), [(Codec::Hevc, 0x1011), (Codec::Ac3, 0x1101)]);
    assert_eq!(rd.codec_private(0), Some(HVCC.to_vec()));
    assert!(
        matches!(&rd.info().streams[0], DiscStream::Video(v) if v.frame_rate == FrameRate::F25)
    );
    let seen = |frames: &[Frame]| -> Vec<_> {
        (frames.iter())
            .map(|f| (f.track, f.pts, f.keyframe, f.data.clone()))
            .collect()
    };
    assert_eq!(seen(&frames(&mut rd)), seen(&written));
}

#[test]
fn a_written_language_reads_back() {
    let sound = AudioStream {
        language: "ger".into(),
        ..audio_stream(0x1100, Codec::Ac3)
    };
    let written = [
        pes_frame(0, 0, true, nal(700, 0x10)),
        pes_frame(1, 0, true, ac3_frame([0xFF, 0xFF])),
    ];
    let rd = open(muxed(sound, &written)).unwrap();
    let Some(DiscStream::Audio(a)) = rd.info().streams.get(1) else {
        panic!("expected audio")
    };
    assert_eq!(a.language, "deu");
}

// Samples that lie one behind the other come out of a buffered reader's buffer.
#[test]
fn a_buffered_reader_keeps_its_buffer_between_samples() {
    let track = ac3().samples(&[6; 1000], &[8], &[[1, 1000, 1]]).build();
    let file = Cursor::new([bx(b"mdat", &[7; 6000]), bx(b"moov", &track)].concat());
    let reads = std::sync::Arc::<std::sync::atomic::AtomicUsize>::default();
    let counted = Counted {
        file,
        reads: reads.clone(),
    };
    let mut rd = Mp4Reader::from_reader(io::BufReader::new(counted), "buffered".into()).unwrap();
    reads.store(0, std::sync::atomic::Ordering::Relaxed);
    let frames = frames(&mut rd);
    assert!(frames.iter().all(|f| f.data == [7; 6]));
    assert_eq!(frames.len(), 1000);
    let reads = reads.load(std::sync::atomic::Ordering::Relaxed);
    assert!(reads < 10, "{reads} reads of the file");
}

#[test]
fn a_sample_that_cannot_be_read_does_not_move_the_next() {
    let track = ac3().samples(&[6; 3], &[8, 20, 32], &[[1, 1, 1]]).build();
    let payload: Vec<u8> = (8..48).collect();
    let file = Cursor::new([bx(b"mdat", &payload), bx(b"moov", &track)].concat());
    let mut rd = Mp4Reader::from_reader(BadSpot { file, bad: 20 }, "bad".into()).unwrap();
    let read = [(); 3].map(|()| rd.read().map(|f| f.unwrap().data[0]).ok());
    assert_eq!(read, [Some(8), None, Some(32)]);
}

// The boxes ISO/IEC 14496-12 makes mandatory.
#[test]
fn a_written_moov_holds_the_mandatory_boxes() {
    fn dig<'a>(b: &'a [u8], path: &[&[u8; 4]]) -> &'a [u8] {
        (path.iter()).fold(b, |b, kind| {
            find_box(b, kind).unwrap_or_else(|| panic!("no {}", kind.escape_ascii()))
        })
    }
    let frames: Vec<Frame> = (0..5)
        .flat_map(|i| {
            [
                pes_frame(0, i * 40_000_000, i == 0, nal(128, 0x55)),
                pes_frame(1, i * 32_000_000, true, ac3_frame([0xFF; 2])),
            ]
        })
        .collect();
    let file = muxed(audio_stream(0x1100, Codec::Ac3), &frames);
    let moov = dig(&file, &[b"moov"]);
    let traks: Vec<&[u8]> = boxes(moov, b"trak").collect();
    let [video, audio] = traks[..] else {
        panic!("{} traks", traks.len())
    };

    // Version, timescale and duration: 5 pictures at 25 fps, in ticks of the movie and the track.
    let duration = |b: &[u8]| (b[0], be32(b, 20), be64(b, 24));
    assert_eq!(duration(dig(moov, &[b"mvhd"])), (1, 90_000, 18_000));
    assert_eq!(duration(dig(video, &[b"mdia", b"mdhd"])), (1, 25, 5));

    let tkhd = dig(video, &[b"tkhd"]);
    assert_eq!((tkhd[0], tkhd[3] & 1), (1, 1), "version, track_enabled");
    assert_eq!(be32(tkhd, 20), 1, "track_ID");
    assert_eq!((be32(tkhd, 88) >> 16, be32(tkhd, 92) >> 16), (1920, 1080));
    let tkhd = dig(audio, &[b"tkhd"]);
    assert_eq!(be32(tkhd, 20), 2, "track_ID");
    assert_eq!(be16(tkhd, 48), 0x0100, "volume 1.0");
    assert_eq!((be32(tkhd, 88), be32(tkhd, 92)), (0, 0));

    let video = dig(video, &[b"mdia", b"minf"]);
    let audio = dig(audio, &[b"mdia", b"minf"]);
    // Flags 1 (§12.1.2), then graphicsmode and opcolor 0.
    assert_eq!(
        dig(video, &[b"vmhd"]),
        [&[0, 0, 0, 1][..], &[0; 8]].concat()
    );
    assert!(find_box(video, b"smhd").is_none());
    assert_eq!(be16(dig(audio, &[b"smhd"]), 4), 0, "balance");
    assert!(find_box(audio, b"vmhd").is_none());
    for minf in [video, audio] {
        let dref = dig(minf, &[b"dinf", b"dref"]);
        assert_eq!(be32(dref, 4), 1, "entry_count");
        // Flags 1: the media is in this file (§8.7.2), so no location follows.
        assert_eq!(dig(&dref[8..], &[b"url "]), [0, 0, 0, 1]);
    }
}

// The disc track is 96 kHz over a 48 kHz core.
#[test]
fn a_96k_dts_hd_track_reads_back_with_its_rate() {
    let audio = AudioStream {
        sample_rate: SampleRate::S96,
        ..audio_stream(0x1100, Codec::DtsHdMa)
    };
    let frames = [
        pes_frame(0, 0, true, nal(64, 0x11)),
        pes_frame(1, 0, true, DTS_CORE.to_vec()),
        pes_frame(0, 41_708_333, false, nal(64, 0x11)),
        pes_frame(1, 5_333_333, true, DTS_CORE.to_vec()),
    ];
    let rd = open(muxed(audio, &frames)).unwrap();
    assert!(
        matches!(&rd.info().streams[1], DiscStream::Audio(a) if a.sample_rate == SampleRate::S96)
    );
}

// ── boxes ────────────────────────────────────────────────────────────────────

#[test]
fn find_box_walks_each_size_form_and_stops_at_an_impossible_one() {
    let moov = |size: u32, body: &[u8]| [&be(&[size])[..], b"moov", body].concat();
    let large = |kind: &[u8; 4], size: u64| [&be(&[1])[..], kind, &size.to_be_bytes()].concat();
    let free = bx(b"free", &[]);
    let big = vec![7; 0x1_0008];
    let body = b"abcd".to_vec();
    for (what, payload, want) in [
        ("empty", moov(8, &[]), Some(vec![])),
        ("to the end", moov(0, &body), Some(body.clone())),
        ("each byte of the size", bx(b"moov", &big), Some(big)),
        (
            "behind a 64-bit size",
            [large(b"free", 16), moov(12, &body)].concat(),
            Some(body),
        ),
        ("below its header", moov(4, &[]), None),
        ("64-bit, below its header", large(b"moov", 15), None),
        (
            "a position that wraps",
            [free, large(b"moov", u64::MAX - 3)].concat(),
            None,
        ),
    ] {
        let found = find_box(&payload, b"moov").map(<[u8]>::to_vec);
        assert!(found == want, "{what}");
    }
}

#[test]
fn read_moov_takes_each_size_form_and_refuses_an_impossible_one() {
    let moov = |size: u32, rest: &[u8]| [&be(&[size])[..], b"moov", rest].concat();
    let large = |size: u64| moov(1, &size.to_be_bytes());
    let ftyp = bx(b"ftyp", &[0; 8]);
    for (what, file, want) in [
        (
            "to the end of the file",
            moov(0, &[1, 2, 3]),
            Some(vec![1, 2, 3]),
        ),
        ("empty", moov(8, &[]), Some(vec![])),
        ("64-bit, empty", large(16), Some(vec![])),
        ("below its header", moov(7, &[]), None),
        ("64-bit, below its header", large(15), None),
        ("past the end", moov(1000, &[]), None),
        ("far past the end", moov(0xFFFF_FFF0, &[0; 16]), None),
        (
            "an end that wraps",
            [ftyp.clone(), large(u64::MAX - 7)].concat(),
            None,
        ),
        ("a cut 64-bit size", moov(1, &[0; 4]), None),
        ("no moov", ftyp, None),
    ] {
        let read = read_moov(&mut Cursor::new(file));
        match want {
            Some(want) => assert_eq!(read.unwrap(), want, "{what}"),
            None => assert!(is_invalid(&read.unwrap_err()), "{what}"),
        }
    }
}

// The cap holds however long the file says it is, as a sparse one may.
#[test]
fn read_moov_takes_a_payload_up_to_the_cap() {
    let read = |payload: u64| {
        let prefix = [&be(&[payload as u32 + 8])[..], b"moov"].concat();
        let (pos, len) = (0, 8 << 30);
        read_moov(&mut BigFile { prefix, pos, len })
    };
    assert_eq!(read(MAX_ALLOC_BYTES).unwrap().len() as u64, MAX_ALLOC_BYTES);
    assert!(is_invalid(&read(MAX_ALLOC_BYTES + 1).unwrap_err()));
}

#[test]
fn a_read_error_in_a_box_header_is_passed_on() {
    let file = Cursor::new(vec![0; 64]);
    let err = read_moov(&mut BadSpot { file, bad: 0 }).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
}

#[test]
fn a_file_of_only_tiny_boxes_is_given_up() {
    let open = |boxes: usize| {
        let free = bx(b"free", &[]).repeat(boxes);
        open([free, bx(b"moov", &ac3().build())].concat())
    };
    assert!(open(1000).is_ok());
    assert!(is_invalid(&open((1 << 16) + 1).err().unwrap()));
}

// ── sample tables ────────────────────────────────────────────────────────────

// Two whole entries each, whatever count the table declares.
#[test]
fn a_table_holds_no_more_than_its_box() {
    for count in [2, 3, u32::MAX] {
        let table = |rows: &[u32]| be(&[&[0, count][..], rows].concat());
        assert_eq!(
            parse_stss(&table(&[100, 200]), 999),
            HashSet::from([100, 200])
        );
        assert_eq!(parse_stco(&table(&[4096, 8192]), false), [4096, 8192]);
        let co64 = table(&[0x1122_3344, 0x5566_7788, 0, 9]);
        assert_eq!(parse_stco(&co64, true), [0x1122_3344_5566_7788, 9]);
        let stsc: Vec<_> = stsc_entries(&table(&[1, 7, 1, 5, 3, 2])).collect();
        assert_eq!(stsc, [(1, 7), (5, 3)]);
        assert_eq!(runs(&table(&[1, 33, 2, 44]), 999), [(1, 33), (2, 44)]);
        let stsz = [vec![0; 4], table(&[10, 20])].concat();
        assert_eq!(parse_stsz(&stsz, 999), [10, 20]);
    }
}

#[test]
fn a_table_cut_in_its_header_is_empty() {
    for len in 0..=8 {
        let b = vec![0xFF; len];
        assert!(parse_stss(&b, 16).is_empty(), "stss, {len} bytes");
        assert!(parse_stco(&b, false).is_empty(), "stco, {len} bytes");
        assert!(parse_stco(&b, true).is_empty(), "co64, {len} bytes");
        assert_eq!(stsc_entries(&b).count(), 0, "stsc, {len} bytes");
        assert!(runs(&b, 16).is_empty(), "stts, {len} bytes");
    }
    for len in 0..12 {
        let b = vec![0x08; len];
        assert!(parse_stsz(&b, 16).is_empty(), "stsz, {len} bytes");
        assert!(parse_stz2(&b, 16).is_empty(), "stz2, {len} bytes");
    }
}

// A track has no more sync samples than samples, and none past its last one.
#[test]
fn parse_stss_keeps_only_numbers_the_track_has() {
    assert_eq!(
        parse_stss(&be(&[0, 4, 1, 2, 9, 3]), 3),
        HashSet::from([1, 2])
    );
}

#[test]
fn timing_runs_stop_at_the_last_sample() {
    let stts = be(&[0, 4, 3, 1001, 1, 2002, 0, 7777, 2, 1002]);
    assert_eq!(runs(&stts, 999), [(3, 1001), (1, 2002), (2, 1002)]);
    let cut = &stts[..stts.len() - 6];
    assert_eq!(runs(cut, 999), [(3, 1001), (1, 2002)]);
    assert_eq!(runs(&be(&[0, 1, u32::MAX, 33]), 5), [(5, 33)]);
}

#[test]
fn a_written_ctts_reads_back_in_runs_of_signed_offsets() {
    let ctts = crate::build_ctts(&[0, 2, -1, -1, 0, 3003]);
    assert_eq!(be32(&ctts, 0), 56, "a header, version, count and five rows");
    let ctts = find_box(&ctts, b"ctts").unwrap();
    assert_eq!(ctts[0], 1, "version 1 is the signed one (§8.6.1.3)");
    let offsets = timing_runs(Some(ctts), 999, |offset| offset as i32);
    assert_eq!(offsets, [(1, 0), (1, 2), (2, -1), (1, 0), (1, 3003)]);
}

#[test]
fn parse_stz2_decodes_each_field_size() {
    let sizes = |bits, count, sizes: &[u8]| parse_stz2(&stz2(bits, count, sizes)[8..], 99);
    assert_eq!(sizes(4, 3, &[0x12, 0x30]), [1, 2, 3]);
    assert_eq!(sizes(8, 2, &[7, 9]), [7, 9]);
    assert_eq!(sizes(16, 1, &[1, 2]), [0x0102]);
    assert!(sizes(12, 1, &[1, 2]).is_empty());
    assert_eq!(sizes(8, 5, &[7, 9]), [7, 9], "a count past the box");
}

#[test]
fn samples_lie_one_behind_the_other_in_their_chunks() {
    assert_eq!(
        sample_offsets(&[100, 200, 300], &[1000, 1100, 1300], &[(1, 1)]),
        [1000, 1100, 1300]
    );
    assert_eq!(
        sample_offsets(&[10, 20, 30], &[500, 900], &[(1, 2), (2, 1)]),
        [500, 510, 900]
    );
    assert_eq!(
        sample_offsets(&[10, 20, 30], &[1000], &[(1, 3)]),
        [1000, 1010, 1030]
    );
    // An offset near the end of the number range saturates.
    assert_eq!(
        sample_offsets(&[10, 20], &[u64::MAX - 5], &[(1, 2)]),
        [u64::MAX - 5, u64::MAX]
    );
    // Runs past the last chunk, and one that steps back, place nothing.
    assert_eq!(
        sample_offsets(&[10, 20], &[1000, 2000], &[(1, 1), (4, 1), (9, 1)]),
        [1000, 2000]
    );
    assert_eq!(
        sample_offsets(&[10, 10], &[0, 100], &[(1, 1), (5, 1), (1, 2)]),
        [0, 100]
    );
}

fn runs(stts: &[u8], n: usize) -> Vec<(u32, u32)> {
    timing_runs(Some(stts), n, |delta| delta)
}

fn parse_stco(b: &[u8], is64: bool) -> Vec<u64> {
    let table = ChunkOffsets::new(b, is64);
    (0..table.len()).map(|i| table.at(i)).collect()
}

fn sample_offsets(sizes: &[u32], chunks: &[u64], stsc: &[(u32, u32)]) -> Vec<u64> {
    let runs = stsc_runs(stsc.iter().copied(), chunks.len(), sizes.len());
    let (runs, chunks) = used_chunks(&runs, sizes.len(), |i| chunks[i]);
    let track = TrackTables {
        track: 0,
        n: sizes.len(),
        sizes: Sizes::Each(sizes.to_vec()),
        runs,
        chunks,
        stts: Vec::new(),
        ctts: Vec::new(),
        sync: None,
        edit_ticks: 0,
        timescale: 1,
    };
    let mut at = At::default();
    std::iter::from_fn(|| track.next(&mut at))
        .map(|s| s.offset)
        .collect()
}

// ── sample entries ───────────────────────────────────────────────────────────

fn parse(fourcc: &[u8; 4], entry: &[u8]) -> StsdInfo {
    parse_stsd(&stsd(fourcc, entry))
        .unwrap_or_else(|| panic!("{} is not read", fourcc.escape_ascii()))
}

#[test]
fn an_stsd_without_a_whole_entry_is_refused() {
    for len in 0..16 {
        assert!(parse_stsd(&vec![0; len]).is_none(), "{len} bytes");
    }
    let size_0 = [&be(&[0, 1, 0])[..], b"avc1"].concat();
    assert!(parse_stsd(&size_0).is_none());
    assert!(parse_stsd(&stsd(b"avc1", &[0; 40])).is_none());
}

#[test]
fn each_fourcc_names_its_codec() {
    for (fourcc, codec) in [
        (b"ac-3", Codec::Ac3),
        (b"ec-3", Codec::Ac3Plus),
        (b"mp4a", Codec::Aac),
        (b"dtsc", Codec::Dts),
        (b"dtse", Codec::Dts),
        (b"dtsh", Codec::Dts),
        (b"dtsl", Codec::Dts),
    ] {
        assert_eq!(parse(fourcc, &audio_entry(2, &[])).codec, codec);
    }
    for (fourcc, codec) in [
        (b"hvc1", Codec::Hevc),
        (b"hev1", Codec::Hevc),
        (b"avc1", Codec::H264),
        (b"avc3", Codec::H264),
    ] {
        assert_eq!(parse(fourcc, &visual_entry(16, 16, &[])).codec, codec);
    }
}

#[test]
fn sizes_and_channels_come_from_their_own_fields() {
    let info = parse(b"avc1", &visual_entry(1920, 1080, &[]));
    assert_eq!((info.width, info.height, info.channels), (1920, 1080, 0));
    let mut entry = audio_entry(6, &[]);
    entry[14..16].fill(0xBE);
    let info = parse(b"ac-3", &entry);
    assert_eq!((info.width, info.height, info.channels), (0, 0, 6));
    for len in [0, 12] {
        let info = parse(b"ac-3", &vec![0; len]);
        assert_eq!(
            info.channels, 2,
            "an entry of {len} bytes is taken as stereo"
        );
    }
}

// The entry's rate stands, unless its 16 bits cannot hold the rate or it is the base of a
// DTS-HD one.
#[test]
fn an_audio_rate_comes_from_the_entry_where_it_can() {
    for (fourcc, entry_hz, timescale, want) in [
        (b"ac-3", 48_000u32, 48_000, SampleRate::S48),
        (b"ac-3", 48_000, 90_000, SampleRate::S48),
        (b"ac-3", 48_000, 96_000, SampleRate::S48),
        (b"ac-3", 44_100, 96_000, SampleRate::S44_1),
        (b"ac-3", 96_000 & 0xFFFF, 96_000, SampleRate::S96),
        (b"dtsc", 48_000, 96_000, SampleRate::S48),
        (b"dtsh", 0xFFFF, 96_000, SampleRate::S96),
        (b"dtsh", 48_000, 96_000, SampleRate::S96),
        (b"dtsh", 48_000, 192_000, SampleRate::S192),
        (b"dtsl", 44_100, 88_200, SampleRate::S88_2),
        (b"dtsh", 32_000, 96_000, SampleRate::Unknown),
    ] {
        let mut entry = audio_entry(6, &[]);
        entry[24..28].copy_from_slice(&be(&[entry_hz << 16]));
        let track = trak(b"soun", fourcc, &entry);
        let a = read_audio(track.with(|t| t.timescale = timescale));
        let fourcc = fourcc.escape_ascii();
        assert_eq!(a.sample_rate, want, "{fourcc} {entry_hz} {timescale}");
    }
}

// DTSSamplingFrequency is the stream's maximum rate (ETSI TS 102 114 E.2.2.3). One without a
// name is unknown, not the 48 kHz base its entry states.
#[test]
fn a_ddts_rate_beats_the_entry_rate() {
    for (fourcc, hz, timescale, want) in [
        (b"dtsh", 96_000, 90_000, SampleRate::S96),
        (b"dtsc", 12_000, 48_000, SampleRate::Unknown),
        (b"dtsc", 24_000, 48_000, SampleRate::Unknown),
        (b"dtsc", 32_000, 48_000, SampleRate::Unknown),
    ] {
        let ddts = bx(b"ddts", &be(&[hz, 0, 0, 0, 0]));
        let track = trak(b"soun", fourcc, &audio_entry(6, &ddts));
        let a = read_audio(track.with(|t| t.timescale = timescale));
        assert_eq!(a.sample_rate, want, "{hz}");
    }
}

// Version 2 fixes the 16.16 rate at 1.0: the rate is a float at 32, the channels are at 40.
#[test]
fn a_quicktime_v2_entry_states_a_float_rate_and_wide_channels() {
    let mut entry = [0; 64];
    entry[9] = 2;
    entry[17] = 3;
    entry[25] = 1;
    entry[32..40].copy_from_slice(&44_100f64.to_be_bytes());
    entry[43] = 6;
    let track = trak(b"soun", b"ac-3", &entry);
    let a = read_audio(track.with(|t| t.timescale = 1000));
    assert_eq!(a.sample_rate, SampleRate::S44_1);
    assert_eq!(a.channels, AudioChannels::from_count(6));
}

// The child boxes follow 28 bytes, or 44 in QuickTime's version 1, which may put the `esds`
// inside `wave`. In ISO's version 1 (the one of a version 1 `stsd`) they follow 28.
#[test]
fn an_mp4a_configuration_is_found_in_every_form_of_the_entry() {
    let asc = [0x12, 0x10];
    let esds = bx(b"esds", &esds(0x40, &asc));
    let end = bx(&[0; 4], &[]);
    let inner = [
        bx(b"frma", b"mp4a"),
        bx(b"mp4a", &[0; 4]),
        esds.clone(),
        end,
    ];
    let wave = bx(b"wave", &inner.concat());
    let entry = |version: u8, rest: &[&[u8]]| {
        let mut entry = audio_entry(2, &rest.concat());
        entry[9] = version;
        entry
    };
    for (what, entry) in [
        ("version 0", entry(0, &[&esds])),
        ("QuickTime version 1", entry(1, &[&[0; 16], &esds])),
        ("wave", entry(1, &[&[0; 16], &wave])),
    ] {
        assert_eq!(
            parse(b"mp4a", &entry).config.as_deref(),
            Some(&asc[..]),
            "{what}"
        );
    }

    // `srat` holds a rate the entry's 16 bits cannot.
    let srat = fullbox(b"srat", 0, 0, &be(&[96_000]));
    let mut iso = stsd(b"mp4a", &entry(1, &[&esds, &srat]));
    iso[0] = 1;
    let info = parse_stsd(&iso).unwrap();
    assert_eq!(info.config.as_deref(), Some(&asc[..]));
    assert_eq!(info.sample_rate, 96_000);

    assert!(
        parse(b"mp4a", &[0; 12]).config.is_none(),
        "no room for a child box"
    );
}

#[test]
fn an_mp4a_object_type_names_its_codec() {
    for (oti, codec) in [
        (0x40, Codec::Aac),
        (0x67, Codec::Aac),
        (0x6B, Codec::Mp3),
        (0xA5, Codec::Ac3),
        (0xA6, Codec::Ac3Plus),
        (0xA9, Codec::Dts),
        (0xAC, Codec::Dts),
        (0xDD, Codec::Unknown(0)),
    ] {
        let esds = bx(b"esds", &esds(oti, &[0x12, 0x10]));
        let info = parse(b"mp4a", &audio_entry(2, &esds));
        assert_eq!(info.codec, codec, "{oti:#04x}");
        // Only AAC has an AudioSpecificConfig.
        assert_eq!(info.config.is_some(), codec == Codec::Aac, "{oti:#04x}");
    }
}

// Not from the entry's channel count, 2 here.
#[test]
fn channels_come_from_the_configuration_box() {
    // acmod and lfeon say which channels there are, not only how many.
    for (acmod, lfe, layout, count) in [
        (3u8, 0u8, AudioChannels::Surround30, 3),
        (3, 1, AudioChannels::Surround31, 4),
        (2, 1, AudioChannels::Stereo21, 3),
        (7, 1, AudioChannels::Surround51, 6),
    ] {
        let dac3 = bx(b"dac3", &[0x10, (acmod << 3) | (lfe << 2), 0]);
        let entry = audio_entry(2, &dac3);
        assert_eq!(parse(b"ac-3", &entry).channels, count);
        let a = read_audio(trak(b"soun", b"ac-3", &entry));
        assert_eq!(a.channels, layout, "acmod {acmod} lfeon {lfe}");
    }
    let channels = |fourcc, config: &[u8]| parse(fourcc, &audio_entry(2, config)).channels;
    // 3/2 and LFE, and one dependent substream with Lrs/Rrs.
    let dec3 = [0, 0, 0, (7 << 1) | 1, 1 << 1, 0x02];
    assert_eq!(channels(b"ec-3", &bx(b"dec3", &dec3)), 8);
    assert_eq!(channels(b"ec-3", &[]), 2, "no dec3");
    let aac = |asc: &[u8]| channels(b"mp4a", &bx(b"esds", &esds(0x40, asc)));
    assert_eq!(aac(&[0x11, 0xB0]), 6);
    assert_eq!(aac(&[0x11, 0x88]), 2, "mono may be parametric stereo");
    let aac = audio_entry(2, &bx(b"esds", &esds(0x40, &[0x11, 0xB0])));
    let aac = read_audio(trak(b"soun", b"mp4a", &aac));
    assert_eq!(aac.channels, AudioChannels::Surround51);
    // 3/2 and LFE, and a second LFE in a dependent substream.
    let lfe2 = bx(b"dec3", &[0, 0, 0, (7 << 1) | 1, (1 << 1) | 1, 0]);
    let lfe2 = parse(b"ec-3", &audio_entry(2, &lfe2));
    assert_eq!((lfe2.channels, lfe2.layout), (7, Some((5, 2))));
}

// A rate and a count the stream's own fields have no name for go beside it, for a remux.
#[test]
fn an_unusual_rate_or_channel_count_is_declared() {
    let declared = |entry: Vec<u8>| {
        let rd = open_moov(&[trak(b"soun", b"ac-3", &entry).build()]).unwrap();
        let declared = &rd.info().selection_evidence.declared;
        let facts = |d: &DeclaredTrack| (d.pid, d.sample_rate_hz, d.channels);
        declared.iter().map(facts).collect::<Vec<_>>()
    };
    let mut slow = audio_entry(2, &[]);
    slow[24..28].copy_from_slice(&(32_000u32 << 16).to_be_bytes());
    assert_eq!(declared(slow), [(0x1100, Some(32_000), None)]);
    assert_eq!(declared(audio_entry(10, &[])), [(0x1100, None, Some(10))]);
    assert_eq!(declared(audio_entry(6, &[])), []);
    assert_eq!(declared(audio_entry(0, &[])), []);
    // No rate in the entry: the timescale need not be one.
    let silent = |hz: u32| {
        let mut entry = audio_entry(2, &[]);
        entry[24..28].copy_from_slice(&(hz << 16).to_be_bytes());
        let track = trak(b"soun", b"ac-3", &entry);
        track.with(|t| t.timescale = 600).build()
    };
    for hz in [0, 1, 0xFFFF] {
        let rd = open_moov(&[silent(hz)]).unwrap();
        assert_eq!(rd.info().selection_evidence.declared, [], "{hz}");
    }
}

#[test]
fn colour_comes_from_colr_and_dolby_vision_from_its_own_box() {
    let colour = |children: &[u8]| {
        let v = read_video(trak(b"vide", b"hvc1", &visual_entry(3840, 2160, children)));
        let codes = (v.measured_cicp).map(|c| (c.primaries, c.transfer, c.matrix, c.range));
        (codes, v.hdr, v.color_space)
    };
    let nclx = |primaries: u8, transfer: u8, range: u8| {
        let codes = [0, primaries, 0, transfer, 0, 9, range];
        bx(b"colr", &[&b"nclx"[..], &codes].concat())
    };
    let hdr10 = (Some((9, 16, 9, 1)), HdrFormat::Hdr10, ColorSpace::Bt2020);
    assert_eq!(colour(&nclx(9, 16, 0)), hdr10);
    assert_eq!(
        colour(&nclx(9, 16, 0x80)).0,
        Some((9, 16, 9, 2)),
        "full range"
    );
    let icc = bx(b"colr", b"prof\0\0\0\0");
    assert_eq!(
        colour(&[icc, nclx(9, 16, 0)].concat()),
        hdr10,
        "an ICC profile ahead"
    );
    // QuickTime's form has no range byte.
    let nclc = b"nclc\x00\x09\x00\x10\x00\x09";
    assert_eq!(colour(&bx(b"colr", nclc)), hdr10);
    assert_eq!(colour(&bx(b"colr", &nclc[..9])).0, None, "cut short");
    assert_eq!(colour(&[]), (None, HdrFormat::Sdr, ColorSpace::Unknown));

    assert_eq!(colour(&nclx(9, 18, 0)).1, HdrFormat::Hlg);
    assert_eq!(colour(&nclx(9, 1, 0)).1, HdrFormat::Sdr);
    for (primaries, space) in [
        (1, ColorSpace::Bt709),
        (5, ColorSpace::Bt470bg),
        (6, ColorSpace::Smpte170m),
        (2, ColorSpace::Unknown),
    ] {
        assert_eq!(colour(&nclx(primaries, 1, 0)).2, space, "{primaries}");
    }
    for kind in [b"dvcC", b"dvvC"] {
        let children = [nclx(9, 18, 0), bx(kind, &[0; 24])].concat();
        assert_eq!(colour(&children).1, HdrFormat::DolbyVision);
    }
}

fn pasp(h: u32, v: u32) -> Vec<u8> {
    bx(b"pasp", &be(&[h, v]))
}

#[test]
fn a_picture_shape_comes_from_pasp_then_tkhd_then_the_coded_size() {
    let shape = |width, height, children: &[u8], front: Vec<u8>| {
        read_video(avc(width, height, children).with(|t| t.front = front)).display_aspect
    };
    // 853x480, behind the times of each version.
    let tkhd = |version: u8, times: usize| {
        let size = be(&[853 << 16, 480 << 16]);
        fullbox(b"tkhd", version, 0, &[vec![0; times], size].concat())
    };
    assert_eq!(shape(1920, 800, &[], vec![]), Some((12, 5)));
    assert_eq!(shape(720, 480, &pasp(32, 27), vec![]), Some((16, 9)));
    assert_eq!(shape(720, 480, &pasp(32, 27), tkhd(0, 72)), Some((16, 9)));
    assert_eq!(shape(720, 480, &[], tkhd(0, 72)), Some((853, 480)));
    assert_eq!(shape(720, 480, &[], tkhd(1, 84)), Some((853, 480)));
    assert_eq!(shape(1920, 1080, &[], vec![]), None);
}

#[test]
fn a_size_off_its_bucket_is_declared() {
    for (width, height, (h, v), want) in [
        (1280, 704, (44, 45), Some((1280, 704))),
        (1920, 1080, (44, 45), None),
        (2560, 1088, (44, 45), Some((2560, 1088))),
        (3840, 2176, (44, 45), None),
        (1920, 1088, (44, 45), None),
        // Square pixels over all coded lines: none of them is padding.
        (1440, 1088, (1, 1), Some((1440, 1088))),
        (1440, 1088, (4, 3), Some((1440, 1080))),
    ] {
        let rd = open_moov(&[avc(width, height, &pasp(h, v)).build()]).unwrap();
        let declared = rd.info().selection_evidence.declared.first();
        let pixels = declared.and_then(|d| d.pixels);
        assert_eq!(pixels, want, "{width}x{height} at {h}:{v}");
    }
}

// Base-128, seven bits a byte, four bytes at most (ISO/IEC 14496-1 §8.3.3).
#[test]
fn a_descriptor_length_takes_up_to_four_bytes() {
    for (bytes, want) in [
        (vec![0x02], (2, 1)),
        (vec![0x7F], (127, 1)),
        (vec![0x81, 0x00], (128, 2)),
        (vec![0x81, 0x80, 0x80, 0x01], ((1 << 21) | 1, 4)),
        (vec![0x80, 0x80, 0x80, 0x80, 0x7F], (0, 4)),
        (vec![0x81], (1, 1)),
    ] {
        let mut pos = 0;
        let len = read_descriptor_len(&bytes, &mut pos);
        assert_eq!((len, pos), want, "{bytes:02X?}");
    }
}

// The optional fields: a stream it depends on, a URL, a clock stream (§7.2.6.5).
#[test]
fn an_asc_is_found_behind_the_optional_es_fields() {
    let config = |esds: &[u8]| parse_esds(esds).and_then(|(_, asc)| asc);
    let asc = |flags, extra: &[u8], info: &[u8]| config(&esds_with(flags, extra, 0x40, info));
    let info = [0x05, 2, 0x12, 0x10];
    let found = Some(vec![0x12, 0x10]);
    assert_eq!(asc(0, &[], &info), found);
    assert_eq!(asc(0x80, &[0xAA, 0xBB], &info), found);
    assert_eq!(asc(0x40, b"\x05hello", &info), found);
    assert_eq!(asc(0x20, &[0xCC, 0xDD], &info), found);
    assert_eq!(asc(0xE0, b"\xAA\xBB\x03abc\xCC\xDD", &info), found);
    let trailing = [&info[..], &[0xAA, 0xBB, 0xCC]].concat();
    assert_eq!(asc(0, &[], &trailing), found);
    assert_eq!(asc(0, &[], &[0x05, 0]), None, "an empty one is none");

    let whole = esds_with(0xE0, b"\xAA\xBB\x03abc\xCC\xDD", 0x40, &info);
    for len in 0..whole.len() {
        assert_eq!(config(&whole[..len]), None, "cut to {len} bytes");
    }
}

// The caps of the MKV reader's CodecPrivate: 16 MiB a track, 32 MiB in all.
#[test]
fn a_codec_configuration_over_its_cap_is_left_out() {
    let video = |len: usize| avc(1920, 1080, &bx(b"avcC", &vec![0; len])).build();
    let audio = |len: usize| {
        let size = [
            (len >> 21) | 0x80,
            (len >> 14) | 0x80,
            (len >> 7) | 0x80,
            len & 0x7F,
        ];
        let mut info = vec![0x05];
        info.extend(size.map(|b| b as u8));
        info.extend([0x11, 0x90]);
        info.resize(5 + len, 0);
        let esds = bx(b"esds", &esds_with(0, &[], 0x40, &info));
        trak(b"soun", b"mp4a", &audio_entry(2, &esds)).build()
    };
    let kept = |traks: &[Vec<u8>]| {
        let rd = open_moov(traks).unwrap();
        let config = |i| rd.codec_private(i).is_some();
        let kept: Vec<bool> = (0..rd.info().streams.len()).map(config).collect();
        (kept, rd.errors())
    };
    let (most, over) = (MAX_CONFIG, MAX_CONFIG + 1);
    assert_eq!(kept(&[video(most), audio(most)]), (vec![true, true], 0));
    assert_eq!(kept(&[video(over), audio(over)]), (vec![false, false], 2));
    let part = video(12 << 20);
    assert_eq!(
        kept(&[part.clone(), part.clone(), part]),
        (vec![true, true, false], 1)
    );
}

#[test]
fn a_video_track_without_its_configuration_is_counted() {
    for (children, errors) in [(vec![], 1), (bx(b"avcC", &[0; 7]), 0)] {
        let rd = open_moov(&[avc(1920, 1080, &children).build()]).unwrap();
        assert_eq!((rd.errors(), rd.info().streams.len()), (errors, 1));
    }
}

#[test]
fn a_damaged_box_ahead_of_colr_is_counted() {
    let colr = bx(b"colr", b"nclx\x00\x09\x00\x10\x00\x09\x00");
    for (between, errors) in [(damaged(b"btrt"), 1), (vec![], 0)] {
        let children = [bx(b"hvcC", &[1; 23]), between, colr.clone()].concat();
        let track = trak(b"vide", b"hvc1", &visual_entry(3840, 2160, &children));
        assert_eq!(open_moov(&[track.build()]).unwrap().errors(), errors);
    }
}

// ── times ────────────────────────────────────────────────────────────────────

#[test]
fn a_timescale_is_read_behind_the_times_of_each_version() {
    for (version, at) in [(0, 12), (1, 20)] {
        let mut b = vec![0xEE; at];
        b[0] = version;
        b.extend(be(&[600]));
        assert_eq!(header_timescale(&b), Some(600), "version {version}");
        assert_eq!(header_timescale(&b[..at + 3]), None, "version {version}");
    }
}

#[test]
fn a_language_is_read_behind_the_times_of_each_version() {
    for (version, at) in [(0, 20), (1, 32)] {
        let mut b = vec![0; at];
        b[0] = version;
        assert_eq!(mdhd_language(&b), None, "version {version}, cut");
        b.extend([0x15, 0xC7]);
        assert_eq!(
            mdhd_language(&b).as_deref(),
            Some("eng"),
            "version {version}"
        );
        b.push(0);
        assert_eq!(
            mdhd_language(&b).as_deref(),
            Some("eng"),
            "version {version}"
        );
    }
}

#[test]
fn a_frame_rate_is_the_standard_one_near_the_mean_step() {
    for (timescale, runs, want) in [
        (24_000, vec![(7, 1001)], FrameRate::F23_976),
        (24, vec![(7, 1)], FrameRate::F24),
        (25, vec![(7, 1)], FrameRate::F25),
        (30_000, vec![(7, 1001)], FrameRate::F29_97),
        (30, vec![(7, 1)], FrameRate::F30),
        (50, vec![(7, 1)], FrameRate::F50),
        (60_000, vec![(7, 1001)], FrameRate::F59_94),
        (60, vec![(7, 1)], FrameRate::F60),
        (90_000, vec![(5, 1234)], FrameRate::Unknown),
        // In milliseconds: 24 frames span 1001 ms, and so do 30.
        (1000, vec![(7, 41), (17, 42)], FrameRate::F23_976),
        (1000, vec![(19, 33), (11, 34)], FrameRate::F29_97),
        (1000, vec![(9, 40)], FrameRate::F25),
        (1000, vec![(9, 41)], FrameRate::Unknown),
        // A long last sample does not pull 24 to 23.976.
        (24_000, vec![(14_400, 1000), (1, 13_000)], FrameRate::F24),
        // A run counts once for each of its samples.
        (
            24_000,
            vec![(1000, 1001), (1, 2002), (1, 3003)],
            FrameRate::F23_976,
        ),
        // Steps of nothing do not count.
        (30, vec![(1, 0), (1, 1), (1, 0), (2, 1)], FrameRate::F30),
        (30, vec![(2, 0)], FrameRate::Unknown),
        (30, vec![], FrameRate::Unknown),
    ] {
        assert_eq!(
            frame_rate_from_stts(timescale, &runs),
            want,
            "{timescale} {runs:?}"
        );
    }
}

// ── edit lists (§8.6.5, §8.6.6) ──────────────────────────────────────────────

// A version 0 `elst` payload of (segment_duration, media_time) at rate 1.
fn elst(edits: &[(u32, i32)]) -> Vec<u8> {
    let rows = (edits.iter()).flat_map(|&(duration, time)| be(&[duration, time as u32, 1 << 16]));
    let mut b = be(&[0, edits.len() as u32]);
    b.extend(rows);
    b
}

// A duration is in ticks of the movie, a media time in those of the track (48 kHz).
#[test]
fn an_edit_list_shifts_its_track() {
    const TRIM: i64 = -21_333_333; // 1024 ticks
    for (what, elst, movie_timescale, errors, start) in [
        ("a trim", elst(&[(0, 1024)]), 1000, 0, TRIM),
        ("a trim, no movie timescale", elst(&[(0, 1024)]), 0, 0, TRIM),
        ("a delay", elst(&[(40, -1), (0, 0)]), 1000, 0, 40_000_000),
        (
            "a delay, no movie timescale",
            elst(&[(40, -1), (0, 0)]),
            0,
            1,
            0,
        ),
        ("no edits", elst(&[]), 1000, 0, 0),
        ("a lost edit", be(&[0, 2, 0, 1024, 1 << 16]), 1000, 1, TRIM),
        ("a cut header", vec![0; 4], 1000, 1, 0),
    ] {
        let front = bx(b"edts", &bx(b"elst", &elst));
        let mvhd = fullbox(b"mvhd", 0, 0, &be(&[0, 0, movie_timescale, 0]));
        let rd = open_moov(&[mvhd, ac3().with(|t| t.front = front).build()]).unwrap();
        let samples = rd.all_samples();
        let times: Vec<_> = samples.iter().map(|s| (s.pts_ns, s.dts_ns)).collect();
        assert_eq!(
            (rd.errors(), times),
            (errors, vec![(start, start)]),
            "{what}"
        );
    }
}

#[test]
fn parse_elst_reads_both_versions() {
    assert_eq!(
        parse_elst(&elst(&[(40, -1), (0, 1024)])),
        [(40, -1, 1), (0, 1024, 1)]
    );
    let v1 = [
        &[1, 0, 0, 0, 0, 0, 0, 2][..],
        &5_000u64.to_be_bytes(),
        &(-1i64).to_be_bytes(),
        &[0, 1, 0, 0],
        &0x1122_3344_5566_7788u64.to_be_bytes(),
        &0x0102_0304_0506_0708u64.to_be_bytes(),
        &[0x2A, 0x3B, 0x5C, 0x6D],
    ];
    assert_eq!(
        parse_elst(&v1.concat()),
        [
            (5_000, -1, 1),
            (0x1122_3344_5566_7788, 0x0102_0304_0506_0708, 0x2A3B)
        ]
    );
    assert_eq!(parse_elst(&be(&[0, 9_999, 0, 0, 1 << 16])), [(0, 0, 1)]);
    assert!(parse_elst(&[0; 4]).is_empty());
    let many: Vec<_> = (0..MAX_ELST_ENTRIES as u32 + 500).map(|i| (i, 0)).collect();
    let kept = parse_elst(&elst(&many));
    assert!((kept.iter().map(|e| e.0)).eq(0..MAX_ELST_ENTRIES as u64));
}

#[test]
fn an_edit_offset_is_the_leading_delay_less_the_first_trim() {
    for (edits, movie_timescale, want) in [
        (vec![(40, -1, 1), (0, 1024, 1)], Some(1000), 1920 - 1024),
        (vec![(40, -1, 1), (0, 1024, 1)], None, -1024),
        (vec![(1000, 0, 1)], Some(1000), 0),
        (vec![], Some(1000), 0),
        // Not divided by where there is nothing to convert.
        (vec![], Some(0), 0),
        // Neither a later media edit nor a later empty one counts.
        (vec![(1000, 500, 1), (1000, 9000, 1)], Some(1000), -500),
        (vec![(0, 512, 1), (40, -1, 1)], Some(1000), -512),
        (
            vec![(100, -1, 1), (1000, 200, 1), (5000, -1, 1)],
            Some(1000),
            4800 - 200,
        ),
        (vec![(u64::MAX, -1, 1)], Some(1), i64::MAX),
    ] {
        let ticks = elst_offset_ticks(&edits, movie_timescale, 48_000, 0);
        assert_eq!(ticks, want, "{edits:?} {movie_timescale:?}");
    }
}

// ── tracks ───────────────────────────────────────────────────────────────────

#[test]
fn pids_follow_the_track_index() {
    let (v, a) = (avc(0, 0, &[]).build(), ac3().build());
    let rd = open_moov(&[v.clone(), v, a.clone(), a]).unwrap();
    assert_eq!(
        listed(&rd),
        [
            (Codec::H264, 0x1011),
            (Codec::H264, 0x1012),
            (Codec::Ac3, 0x1102),
            (Codec::Ac3, 0x1103)
        ]
    );
}

#[test]
fn a_track_without_a_size_table_is_listed_and_counted() {
    let sizeless = ac3().with(|t| t.stsz.clear());
    let rd = open_moov(&[sizeless.build(), ac3().build()]).unwrap();
    assert_eq!(listed(&rd), [(Codec::Ac3, 0x1100), (Codec::Ac3, 0x1101)]);
    assert_eq!((rd.errors(), rd.all_samples().len()), (1, 1));
}

#[test]
fn a_size_table_without_the_samples_that_have_times_is_counted() {
    let rd = open_moov(&[ac3().with(|t| t.stsz = vec![0, 0]).build()]).unwrap();
    assert_eq!((rd.errors(), rd.all_samples().len()), (1, 0));
    let empty = ac3().with(|t| (t.stsz, t.stts) = (vec![0, 0], vec![0]));
    assert_eq!(open_moov(&[empty.build()]).unwrap().errors(), 0);
}

// No decoder can be set up without it.
#[test]
fn an_aac_track_without_its_configuration_is_counted() {
    let aac = |children: &[u8]| trak(b"soun", b"mp4a", &audio_entry(2, children)).build();
    let errors = |children: &[u8]| open_moov(&[aac(children)]).unwrap().errors();
    assert_eq!(errors(&bx(b"esds", &esds(0x40, &[0x11, 0x90]))), 0);
    assert_eq!(errors(&bx(b"esds", &[0; 4])), 1);
    // MP3 needs none.
    assert_eq!(errors(&bx(b"esds", &esds(0x6B, &[]))), 0);
}

// The tracks that can be used are the ones kept, and the cut is counted.
#[test]
fn no_more_than_max_tracks_are_read() {
    let alac = trak(b"soun", b"alac", &audio_entry(2, &[])).build();
    let rd = open_moov(&[alac.repeat(MAX_TRACKS + 50), ac3().build()]).unwrap();
    assert_eq!(rd.info().streams.len(), MAX_TRACKS);
    assert_eq!(listed(&rd)[0].0, Codec::Ac3);
    assert_eq!(rd.errors(), 1);
}

// One size for every sample is uncompressed audio: listed, not read one PCM frame at a time.
#[test]
fn an_unmapped_track_is_listed_behind_the_mapped_ones() {
    let entry = audio_entry(2, &[]);
    let alac = trak(b"soun", b"alac", &entry).samples(&[10; 3], &[0], &[[1, 3, 1]]);
    let pcm = trak(b"soun", b"sowt", &entry).even(3);
    for (unmapped, samples) in [(alac, 4), (pcm, 1)] {
        let rd = open_moov(&[unmapped.build(), ac3().build()]).unwrap();
        let want = [(Codec::Ac3, 0x1100), (Codec::Unknown(0), 0x1101)];
        assert_eq!(listed(&rd), want);
        assert_eq!((rd.all_samples().len(), rd.errors()), (samples, 0));
    }
}

#[test]
fn a_file_without_a_known_track_is_invalid() {
    let alac = trak(b"soun", b"alac", &audio_entry(2, &[]));
    let hint = ac3().with(|t| t.handler = b"hint");
    for track in [alac, hint] {
        assert!(is_invalid(&open_moov(&[track.build()]).err().unwrap()));
    }
}

#[test]
fn a_video_track_of_unknown_codec_claims_no_resolution() {
    let video = trak(b"vide", b"s263", &[]);
    let rd = open_moov(&[ac3().build(), video.build()]).unwrap();
    let Some(DiscStream::Video(v)) = rd.info().streams.last() else {
        panic!("expected video")
    };
    assert_eq!(v.resolution, Resolution::Unknown);
}

#[test]
fn a_subpicture_track_is_reported() {
    let subp = ac3().with(|t| t.handler = b"subp");
    let traks = [ac3().build(), subp.build()];
    let (rd, events) = crate::testlog::capture(|| open_moov(&traks).unwrap());
    assert_eq!((rd.info().streams.len(), rd.errors()), (1, 0));
    let said = (events.iter())
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("is not read"));
    assert_eq!(said.count(), 1);
}

#[test]
fn the_title_lasts_as_long_as_its_longest_track() {
    let second = ac3().with(|t| t.timescale = 1000);
    let rd = open_moov(&[second.build(), ac3().build()]).unwrap();
    assert_eq!(rd.info().duration_secs, 1.0);
}

// The one of `stz2` is read like the one of `stsz`.
#[test]
fn two_tracks_interleave_by_decode_time() {
    let compact = ac3().even(3).with(|t| {
        t.stsz.clear();
        t.more = stz2(8, 3, &[10; 3]);
    });
    let rd = open_moov(&[ac3().even(3).build(), compact.build()]).unwrap();
    let samples: Vec<_> = (rd.all_samples().iter())
        .map(|s| (s.track, s.size))
        .collect();
    assert_eq!(
        samples,
        [(0, 10), (1, 10), (0, 10), (1, 10), (0, 10), (1, 10)]
    );
}

// Its samples are in `moof` boxes, which are not read.
#[test]
fn a_fragmented_file_opens_but_does_not_read_as_empty() {
    let sizeless = ac3().with(|t| t.stsz.clear());
    let mut rd = open_moov(&[sizeless.build(), bx(b"mvex", &[])]).unwrap();
    assert_eq!(rd.info().streams.len(), 1);
    assert!(is_invalid(&rd.read().unwrap_err()));
}

#[test]
fn fragments_behind_samples_are_counted_as_unread() {
    let mut rd = open_moov(&[ac3().build(), bx(b"mvex", &[])]).unwrap();
    assert_eq!((rd.errors(), frames(&mut rd).len()), (1, 1));
}

// The codec and the errors of an audio track whose one sample is `au`.
fn sampled(fourcc: &[u8; 4], entry: &[u8], au: &[u8]) -> (Codec, u64) {
    let track = trak(b"soun", fourcc, entry).samples(&[au.len() as u32], &[8], &[[1, 1, 1]]);
    let rd = open_with(au, &[track.build()]);
    (first_audio(&rd).codec, rd.errors())
}

#[test]
fn a_dts_hd_track_is_told_apart_by_its_first_sample() {
    const EXSS: [u8; 4] = [0x64, 0x58, 0x20, 0x25];
    const XLL: [u8; 4] = [0x41, 0xA2, 0x95, 0x47];
    let core = [&DTS_CORE[..], &[0; 84]].concat();
    let ma = [&core[..], &EXSS, &[0; 8], &XLL].concat();
    let hr = [&core[..], &EXSS, &[0; 16]].concat();
    let bare = [EXSS, XLL].concat();
    // The headers of a real 5.1 MA access unit.
    let mut real = 0x7FFE_8001_FC3C_3FF2_75E2_053B_8009_8C63u128
        .to_be_bytes()
        .to_vec();
    real.resize(1024, 0);
    real.extend_from_slice(
        b"\x64\x58\x20\x25\x00\x03\xe0\x0a\xf8\x00\x80\x80\x0d\xc1\xa0\x5f\x01\x69\xe0\x08\
          \x04\x00\xde\x00\x00\x00\x00\x20\x00\x00\x51\x9f\x41\xa2\x95\x47\x00\xc2\xee\x03",
    );
    let plain = audio_entry(6, &[]);
    for (fourcc, au, codec) in [
        (b"dtsh", &ma, Codec::DtsHdMa),
        (b"dtsh", &real, Codec::DtsHdMa),
        (b"dtsh", &hr, Codec::DtsHdHr),
        (b"dtsl", &bare, Codec::DtsHdMa),
        (b"dtsh", &core, Codec::Dts),
        (b"dtsc", &ma, Codec::Dts),
    ] {
        assert_eq!(sampled(fourcc, &plain, au), (codec, 0));
    }
    let mp4a = audio_entry(6, &bx(b"esds", &esds(0xA9, &[])));
    assert_eq!(sampled(b"mp4a", &mp4a, &bare), (Codec::DtsHdMa, 0));
    assert_eq!(sampled(b"mp4a", &mp4a, &[0; 16]), (Codec::Dts, 0));
}

#[test]
fn the_layer_bits_tell_mp2_from_mp3() {
    let layer = |bytes: &[u8], offset: u64| {
        let mut file = Cursor::new(bytes.to_vec());
        mpeg_audio_layer(&mut file, bytes.len() as u64, offset).unwrap()
    };
    assert_eq!(layer(&[0xFF, 0xFD], 0), Some(Codec::Mp2));
    assert_eq!(layer(&[0xFF, 0xFB], 0), Some(Codec::Mp3));
    assert_eq!(layer(&[0xFF, 0xFF], 0), None, "Layer I");
    assert_eq!(layer(&[0xFF, 0xF9], 0), None, "reserved layer");
    assert_eq!(layer(&[0xFE, 0xFB], 0), None, "first sync byte");
    assert_eq!(layer(&[0xFF, 0x1B], 0), None, "second sync byte");
    assert_eq!(layer(&[0, 0xFF, 0xFB], 1), Some(Codec::Mp3));
    assert_eq!(layer(&[0xFF, 0xFB], 1), None, "past the file");

    let entry = audio_entry(2, &bx(b"esds", &esds(0x6B, &[])));
    let codec = |second: u8| sampled(b"mp4a", &entry, &[0xFF, second]).0;
    assert_eq!(codec(0xFD), Codec::Mp2);
    assert_eq!(codec(0xFB), Codec::Mp3);
    assert_eq!(codec(0x00), Codec::Mp3, "no header: as the entry says");
}

#[test]
fn an_unreadable_first_sample_is_reported() {
    let track = trak(b"soun", b"dtsh", &audio_entry(6, &[]));
    let track = track.samples(&[96], &[8], &[[1, 1, 1]]).build();
    let file = Cursor::new([bx(b"mdat", &[0; 96]), bx(b"moov", &track)].concat());
    let rd = Mp4Reader::from_reader(BadSpot { file, bad: 8 }, "bad".into()).unwrap();
    assert!(matches!(&rd.info().streams[0], DiscStream::Audio(a) if a.codec == Codec::Dts));
    assert_eq!(rd.errors(), 1);
}

// ── damage ───────────────────────────────────────────────────────────────────

// Three samples of 10 bytes without a place, a time or a media type.
#[test]
fn a_track_its_tables_do_not_cover_is_dropped_and_counted() {
    let three = ac3().even(3);
    let compact = three.clone().with(|t| {
        t.stsz.clear();
        t.stco.clear();
        t.more = stz2(8, 3, &[10; 3]);
    });
    for (what, bad) in [
        ("no stco", three.clone().with(|t| t.stco.clear())),
        ("no stco, stz2", compact),
        ("no stsc", three.clone().with(|t| t.stsc.clear())),
        (
            "stsc places one",
            three.clone().with(|t| t.stsc = vec![1, 1, 1, 1]),
        ),
        ("no stts", three.clone().with(|t| t.stts.clear())),
        (
            "stts times one",
            three.clone().with(|t| t.stts = vec![1, 1, 1000]),
        ),
        ("a cut hdlr", three.with(|t| t.handler = &[])),
    ] {
        let bad = bad.build();
        let rd = open_moov(&[ac3().build(), bad.clone()]).unwrap();
        let got = (rd.info().streams.len(), rd.errors(), rd.lost_bytes());
        assert_eq!(got, (1, 1, 30), "{what}");
        assert!(
            is_invalid(&open_moov(&[bad]).err().unwrap()),
            "{what}, alone"
        );
    }
}

// Odd but legal files lose nothing, so they are not counted as damaged.
#[test]
fn unusual_boxes_are_not_damage() {
    let hint = ac3().with(|t| t.handler = b"hint");
    let empty = ac3().samples(&[], &[], &[]);
    let empty_stss = ac3().with(|t| t.more = bx(b"stss", &[0; 8]));
    for (what, more) in [
        ("cut udta", damaged(b"udta")),
        ("padding", vec![0; 4]),
        ("hint track", hint.build()),
        ("empty track", empty.build()),
        ("empty stss", empty_stss.build()),
    ] {
        let rd = open_moov(&[ac3().build(), more]).unwrap();
        assert_eq!(rd.errors(), 0, "{what}");
    }
}

#[test]
fn a_trak_of_a_wrong_size_is_counted() {
    let good = ac3().build();
    let both = 2 * good.len() as u32;
    let sized = |size: u32| [&be(&[size])[..], &good[4..]].concat();
    for (what, traks) in [
        ("past moov", [good.clone(), sized(0x7FFF_FFFF)]),
        ("over the next one", [sized(both), good.clone()]),
        ("into the next one", [sized(both - 20), good.clone()]),
    ] {
        let rd = open_moov(&traks).unwrap();
        assert_eq!((rd.info().streams.len(), rd.errors()), (1, 1), "{what}");
    }
}

#[test]
fn times_that_had_to_be_guessed_are_counted() {
    let short = bx(b"ctts", &be(&[0, 1, 1, 0]));
    for (what, track) in [
        ("a timescale of 0", ac3().with(|t| t.timescale = 0)),
        ("a short ctts", ac3().even(3).with(|t| t.more = short)),
        (
            "a damaged ctts",
            ac3().even(3).with(|t| t.more = damaged(b"ctts")),
        ),
    ] {
        let rd = open_moov(&[track.build()]).unwrap();
        assert_eq!((rd.info().streams.len(), rd.errors()), (1, 1), "{what}");
    }
}

// Without one a sink that waits for a keyframe stores nothing.
#[test]
fn a_damaged_stss_is_counted_and_keeps_a_sync_sample() {
    for (stss, errors, want) in [
        (vec![0; 4], 1, [true, false, false]),
        (be(&[0, 2, 3]), 1, [true, false, true]),
        (be(&[0, 1, 9]), 1, [true, false, false]),
        (be(&[0, 1, 0]), 1, [true, false, false]),
        // An empty one is legal.
        (be(&[0, 0]), 0, [true, false, false]),
    ] {
        let more = bx(b"stss", &stss);
        let rd = open_moov(&[ac3().even(3).with(|t| t.more = more).build()]).unwrap();
        let keys: Vec<bool> = rd.all_samples().iter().map(|s| s.keyframe).collect();
        assert_eq!((rd.errors(), &keys[..]), (errors, &want[..]), "{stss:?}");
    }
}

// An `stsc` of two samples a chunk that may have lost rows. The samples of a last, shorter
// chunk keep their place without them; where more chunks follow only the first is certain.
#[test]
fn a_cut_stsc_leaves_out_samples_of_unknown_place() {
    for (sizes, chunks, rows, want) in [
        (vec![10; 3], vec![0, 20], 1, (0, 3, 0)),
        (vec![10; 3], vec![0, 20], 2, (1, 3, 0)),
        (vec![10; 7], vec![0, 20, 40, 50, 60], 2, (1, 2, 50)),
    ] {
        let track = ac3().samples(&sizes, &chunks, &[]);
        let track = track.with(|t| t.stsc = vec![rows, 1, 2, 1]);
        let rd = open_moov(&[track.build()]).unwrap();
        let got = (rd.errors(), rd.all_samples().len(), rd.lost_bytes());
        assert_eq!(got, want, "{} samples, {rows} rows", sizes.len());
    }
}

#[test]
fn samples_under_a_second_description_are_counted() {
    for (channels, index, errors) in [(6, 2, 1), (2, 2, 0), (6, 0, 0), (2, 3, 1)] {
        let entry = |channels| bx(b"ac-3", &audio_entry(channels, &[]));
        let stsd = [be(&[0, 2]), entry(2), entry(channels)].concat();
        let track = ac3().samples(&[10, 10], &[0, 0], &[[1, 1, 1], [2, 1, index]]);
        let rd = open_moov(&[track.with(|t| t.stsd = stsd).build()]).unwrap();
        let got = (rd.all_samples().len(), rd.errors());
        assert_eq!(got, (2, errors), "{channels} channels, description {index}");
    }
}

// ── bounds ───────────────────────────────────────────────────────────────────

// One size for 2^32 - 1 samples, with chunks and times for 65535.
fn hostile() -> Trak {
    ac3().even(0xFFFF).with(|t| t.stsz[1] = u32::MAX)
}

// The file pays for its index, and its tracks share the budget.
#[test]
fn a_sample_count_is_bounded_by_the_file() {
    for (tracks, padding) in [(1, 0), (1, 64 << 10), (2, 0)] {
        let moov = bx(b"moov", &hostile().build().repeat(tracks));
        let file = [moov, bx(b"free", &vec![0; padding])].concat();
        let most = file.len() / MIN_FILE_BYTES_PER_SAMPLE as usize;
        let rd = open(file).unwrap();
        let samples = rd.all_samples();
        assert_eq!(samples.len(), most);
        assert!(samples.iter().all(|s| s.track == 0));
        assert_eq!(rd.errors(), tracks as u64);
    }
}

#[test]
fn a_compact_size_table_is_bounded_by_the_file() {
    const N: u32 = 4000;
    let track = ac3().even(N).with(|t| {
        t.stsz.clear();
        t.more = stz2(4, N, &[0; N as usize / 2]);
    });
    let file = bx(b"moov", &track.build());
    let most = file.len() / MIN_FILE_BYTES_PER_COMPACT_SAMPLE as usize;
    let rd = open(file).unwrap();
    assert_eq!((rd.all_samples().len(), rd.errors()), (most, 1));
}

#[test]
fn a_table_of_small_samples_is_not_cut() {
    let track = ac3().samples(&[6; 1000], &[8], &[[1, 1000, 1]]);
    let rd = open_with(&[0; 6000], &[track.build()]);
    assert_eq!((rd.all_samples().len(), rd.errors()), (1000, 0));
}

#[test]
fn only_a_track_that_was_walked_uses_up_the_sample_budget() {
    let unplaced = hostile().with(|t| t.stco.clear());
    let rd = open_moov(&[unplaced.build(), ac3().build()]).unwrap();
    assert_eq!((rd.info().streams.len(), rd.all_samples().len()), (1, 1));

    // 600 samples in the same 512 KiB: walked, then dropped for their bytes.
    let size = 512 << 10;
    let aliased = ac3().samples(&[0; 600], &[8; 600], &[[1, 1, 1]]);
    let aliased = aliased.with(|t| t.stsz = vec![size, 600]);
    let moov = bx(b"moov", &[aliased.build(), hostile().build()].concat());
    let file = [bx(b"mdat", &vec![0; size as usize]), moov].concat();
    let most = file.len() / MIN_FILE_BYTES_PER_SAMPLE as usize;
    let rd = open(file).unwrap();
    assert_eq!(
        (rd.info().streams.len(), rd.all_samples().len()),
        (1, most - 600)
    );
}

// A small file may use its samples again, but not without limit.
#[test]
fn samples_that_share_their_bytes_are_bounded() {
    for (size, n, want) in [(4096, 64, (2, 65, 0)), (1 << 20, 300, (1, 1, 1))] {
        let track = ac3().samples(&vec![size; n], &vec![8; n], &[[1, 1, 1]]);
        let rd = open_with(&vec![0; size as usize], &[ac3().build(), track.build()]);
        let got = (rd.info().streams.len(), rd.all_samples().len(), rd.errors());
        assert_eq!(got, want, "{n} samples of {size} bytes");
    }
}

// Each track alone is under the limit.
#[test]
fn tracks_that_share_their_bytes_are_bounded_together() {
    let size = 1 << 20;
    let track = ac3().samples(&[size; 150], &[8; 150], &[[1, 1, 1]]);
    let rd = open_with(&vec![0; size as usize], &[track.build(), track.build()]);
    let got = (rd.info().streams.len(), rd.all_samples().len(), rd.errors());
    assert_eq!(got, (1, 150, 1));
}

// What follows such a sample in its chunk has no known place; the next chunk has.
#[test]
fn a_sample_over_the_buffer_cap_costs_the_rest_of_its_chunk() {
    const CAP: u32 = MAX_ALLOC_BYTES as u32;
    let read = |sizes: &[u32], chunks: &[u32], stsc: &[[u32; 3]]| {
        let mut prefix = bx(b"moov", &ac3().samples(sizes, chunks, stsc).build());
        prefix.resize(3000, 0);
        prefix.extend([7; 10]);
        let (pos, len) = (0, MAX_ALLOC_BYTES + 16_384);
        let file = BigFile { prefix, pos, len };
        let mut rd = Mp4Reader::from_reader(file, "big".into()).unwrap();
        let data: Vec<_> = frames(&mut rd).into_iter().map(|f| f.data).collect();
        (rd.errors(), rd.lost_bytes(), data)
    };
    let (errors, lost, data) = read(&[CAP], &[4096], &[[1, 1, 1]]);
    assert_eq!((errors, lost, data.len()), (0, 0, 1));
    assert_eq!(data[0].len() as u64, MAX_ALLOC_BYTES);
    let over = read(&[CAP + 1], &[4096], &[[1, 1, 1]]);
    assert_eq!(over, (1, MAX_ALLOC_BYTES + 1, vec![]));
    let over = read(&[CAP + 1, 10, 10], &[4096, 3000], &[[1, 2, 1], [2, 1, 1]]);
    assert_eq!(over, (1, MAX_ALLOC_BYTES + 11, vec![vec![7; 10]]));
}

// Two tracks, each of two samples of 10 bytes in a row.
#[test]
fn a_file_cut_in_its_samples_reads_up_to_the_cut() {
    let moov = |at: u32| {
        let pair = |at| ac3().samples(&[10, 10], &[at], &[[1, 2, 1]]).build();
        bx(b"moov", &[pair(at), pair(at + 20)].concat())
    };
    let at = moov(0).len() + 8;
    let file = [moov(at as u32), bx(b"mdat", &[7; 40])].concat();
    for (held, damage, whole) in [(35, (1, 10), 3), (15, (2, 30), 1)] {
        let mut rd = open(file[..at + held].to_vec()).unwrap();
        assert_eq!((rd.errors(), rd.lost_bytes()), damage);
        let frames = frames(&mut rd);
        assert_eq!(frames.len(), whole);
        assert!(frames.iter().all(|f| f.data == [7; 10]));
    }
}
