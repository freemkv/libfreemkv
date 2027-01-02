//! A whole rip of a synthetic title, image to MKV or M2TS, no drive: read, CSS, demux, parse,
//! queue, mux and write. `bluray` is clear BD-TS with H.264 and two AC-3 tracks, `aacs` the same
//! encrypted; `dvd` is a CSS program stream with MPEG-2 and one AC-3 track, its key cracked as
//! on a disc, and `mpg` the same read as a loose file.
//!
//! `cargo bench --bench rip` (`FREEMKV_BENCH_MIB`, `FREEMKV_BENCH_DIR` as in `iso_read_path`).
//! `-- --exact 'bluray to mkv'` runs one of them.
//! Each line reports MiB/s, CPU seconds per GiB, the most heap held, and allocations per GiB.

use libfreemkv::css::lfsr::descramble_sector;
use libfreemkv::disc::{
    AudioChannels, AudioStream, Codec, ColorSpace, ContentFormat, DiscTitle, Extent, FrameRate,
    HdrFormat, Resolution, SampleRate, Stream, VideoStream,
};
use libfreemkv::keys::{AcquireOptions, KeyRing, KeyScope};
use libfreemkv::mux::__bench::ac3_frame;
use libfreemkv::{Ctx, MuxOptions, ScannedTitle, Source, mux_with_keys};
use std::io::{Read, Seek, Write};
use std::path::Path;

#[path = "common/alloc.rs"]
mod alloc;
mod common;

#[global_allocator]
static GLOBAL: alloc::Counting = alloc::Counting;

const SECTOR: usize = 2048;
const GOP: u64 = 24;
// 90 kHz ticks: one picture at 23.976, one AC-3 frame.
const PICTURE: u64 = 3754;
const AC3: u64 = 2880;
const KEY: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
const UNIT_KEY: [u8; 16] = [0x5A; 16];

fn main() {
    let mib = common::bench_mib(512) as u64;
    let dir = match std::env::var_os("FREEMKV_BENCH_DIR") {
        Some(d) => tempfile::tempdir_in(d),
        None => tempfile::tempdir(),
    }
    .expect("bench dir");
    let image = dir.path().join("bench.iso");
    let out = std::env::var_os("FREEMKV_BENCH_OUT").map(|d| tempfile::tempdir_in(d).expect("out"));
    let out = out.as_ref().unwrap_or(&dir);
    let to = |ext| {
        format!(
            "{ext}://{}",
            out.path().join(format!("bench.{ext}")).display()
        )
    };
    let (mkv, m2ts) = (to("mkv"), to("m2ts"));
    let (mp4, demux) = (to("mp4"), to("demux"));
    std::fs::create_dir_all(out.path().join("bench.demux")).expect("dir");
    type Build = fn(&Path, u64) -> DiscTitle;
    for (name, build) in [
        ("bluray", bluray as Build),
        ("aacs", aacs),
        ("dvd", dvd),
        ("mpg", dvd),
    ] {
        let mut cases = vec![("mkv", mkv.as_str()), ("null", "null://")];
        if matches!(name, "bluray" | "aacs") {
            cases.push(("m2ts", &m2ts));
            cases.push(("mp4", &mp4));
            cases.push(("demux", &demux));
        }
        let cases = (cases.into_iter()).map(|(to, dest)| (format!("{name} to {to}"), dest));
        let cases: Vec<_> = cases.filter(|c| common::wanted(&c.0)).collect();
        if cases.is_empty() {
            continue;
        }
        let title = common::setup(|| {
 let title = build(&image, mib << 20);
 let drop = ["sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"];
 let done = std::process::Command::new("sudo").args(drop).status();
 assert!(done.expect("sudo").success());
 title
 });
        let keys = (name == "aacs").then(|| ring(&image, &title));
        let source = || match name {
            "mpg" => {
                let url = format!("mpg://{}", image.display());
                libfreemkv::open_source(&url, Default::default(), &Ctx::default()).expect("open")
            }
            _ => Source::from_image(
                &image,
                ScannedTitle::new(title.clone(), title.content_format),
            ),
        };
        for (name, dest) in &cases {
            for _ in 0..common::repeat() {
                rip(name, source(), &title, keys.as_ref(), dest);
            }
            if std::env::var_os("SUM").is_some() && !dest.starts_with("null") {
                let path = dest.split_once("://").expect("url").1;
                let all = format!("cd $(dirname {path}) && find . -type f ! -name bench.iso -newer bench.iso | sort | while read f; do echo $f; sha256sum < $f; done; find . -type f ! -name bench.iso -delete");
                let sum = std::process::Command::new("sh").args(["-c", &all]).output().expect("sum");
                println!("SUM {name} {}", String::from_utf8_lossy(&sum.stdout));
            }
        }
    }
}

fn rip(name: &str, source: Source, title: &DiscTitle, keys: Option<&KeyRing>, dest: &str) {
    std::fs::write("/proc/self/clear_refs", "5").expect("clear_refs");
    let mut done = None;
    let (mut wall, mut cpu) = Default::default();
    let (peak, (allocs, bytes, ())) = alloc::peak(|| {
        alloc::measure(|| {
            (wall, cpu) = common::measure(|| {
                // Each version reads as it does in the app.
                let opts = MuxOptions {
                    batch_sectors: libfreemkv::mux::resolve::ISO_MUX_BATCH_SECTORS,
                    ..MuxOptions::default()
                };
                done = Some(mux_with_keys(source, keys, dest, &opts, &Ctx::default()));
            });
        })
    });
    let done = done.expect("ran").expect("muxed");
    assert!(done.completed && done.errors == 0, "{name}: {done:?}");
    assert!(
        done.bytes_written > title.size_bytes / 10 * 8,
        "{name}: {done:?}"
    );
    common::report(name, title.size_bytes, wall, cpu);
    let status = std::fs::read_to_string("/proc/self/status").expect("status");
    let hwm = status.lines().find(|l| l.starts_with("VmHWM")).expect("VmHWM");
    println!("{}", hwm.replace(char::is_whitespace, " "));
    let gib = title.size_bytes as f64 / (1u64 << 30) as f64;
    println!(
        "    {:.1} MiB held at most; per GiB: {:.0} allocations of {:.0} MiB",
        peak as f64 / (1u64 << 20) as f64,
        allocs as f64 / gib,
        bytes as f64 / (1u64 << 20) as f64 / gib
    );
}

fn title(format: ContentFormat, sectors: u64, video: (u16, Codec), audio: &[u16]) -> DiscTitle {
    let dvd = format == ContentFormat::DvdPs;
    let mut streams = vec![Stream::Video(VideoStream {
        pid: video.0,
        codec: video.1,
        resolution: if dvd {
            Resolution::R480i
        } else {
            Resolution::R1080p
        },
        frame_rate: FrameRate::F23_976,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: dvd.then_some((16, 9)),
        secondary: false,
        label: "".into(),
        measured_cicp: None,
    })];
    streams.extend(audio.iter().map(|&pid| {
        Stream::Audio(AudioStream {
            pid,
            codec: Codec::Ac3,
            channels: AudioChannels::Stereo,
            language: "eng".into(),
            sample_rate: SampleRate::S48,
            secondary: false,
            purpose: libfreemkv::LabelPurpose::Normal,
            label: "".into(),
        })
    }));
    DiscTitle {
        size_bytes: sectors * SECTOR as u64,
        duration_secs: 600.0,
        codec_privates: vec![None; streams.len()],
        streams,
        extents: vec![Extent {
            start_lba: 0,
            sector_count: sectors as u32,
        }],
        content_format: format,
        ..DiscTitle::empty()
    }
}

// Noise as coded video is: no zero byte, so no start code.
struct Noise(u32);

impl Noise {
    fn fill(&mut self, out: &mut Vec<u8>, to: usize) {
        while out.len() < to {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 17;
            self.0 ^= self.0 << 5;
            let word = (self.0 | 0x0101_0101).to_le_bytes();
            out.extend_from_slice(&word[..(to - out.len()).min(4)]);
        }
    }
}

// A PES header's `PTS` field.
fn pts_field(pts: u64) -> [u8; 5] {
    [
        0x21 | (((pts >> 30) as u8 & 0x07) << 1),
        (pts >> 22) as u8,
        (((pts >> 15) as u8) << 1) | 1,
        (pts >> 7) as u8,
        ((pts as u8) << 1) | 1,
    ]
}

fn bluray(path: &Path, len: u64) -> DiscTitle {
    let audio = [0x1100u16, 0x1101];
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).expect("image"));
    let (mut noise, mut cc, mut packets) = (Noise(0x2545_F491), [0u8; 3], 0u64);
    let frame = ac3_frame(30);
    let (mut picture, mut sound) = (0u64, 0u64);
    while packets * 192 < len {
        // 4 slices, 40 to 240 KB: about 27 Mbit/s.
        let key = picture.is_multiple_of(GOP);
        let size = if key {
            240_000
        } else {
            100_000 + (picture as usize * 7919) % 60_000
        };
        let mut es = vec![0, 0, 0, 1, 0x09, 0xF0];
        if key {
            es.extend_from_slice(&[0, 0, 1, 0x67, 0x64, 0x00, 0x29, 0xAC, 0x80]);
            es.extend_from_slice(&[0, 0, 1, 0x68, 0xEE, 0x3C, 0x80]);
        }
        for s in 1..=4 {
            let first = match (s, key) {
                (1, true) => 0x88,
                (1, false) => 0x9A,
                _ => 0x42,
            };
            es.extend_from_slice(&[0, 0, 1, if key { 0x65 } else { 0x41 }, first]);
            noise.fill(&mut es, size / 4 * s);
        }
        let pts = 90_000 + picture * PICTURE;
        packets += ts_pes(&mut out, 0x1011, 0xE0, pts, &es, &mut cc[0]);
        picture += 1;
        while sound * AC3 < picture * PICTURE {
            for (i, &pid) in audio.iter().enumerate() {
                let pts = 90_000 + sound * AC3;
                packets += ts_pes(&mut out, pid, 0xBD, pts, &frame, &mut cc[1 + i]);
            }
            sound += 1;
        }
    }
    // Whole aligned units: null packets fill the last one.
    while !packets.is_multiple_of(32) {
        let mut pkt = [0xFFu8; 192];
        pkt[..8].copy_from_slice(&[0, 0, 0, 0, 0x47, 0x1F, 0xFF, 0x10]);
        out.write_all(&pkt).expect("write");
        packets += 1;
    }
    common::on_disk(out);
    title(
        ContentFormat::BdTs,
        packets * 192 / SECTOR as u64,
        (0x1011, Codec::H264),
        &audio,
    )
}

// The Blu-ray with every aligned unit encrypted.
fn aacs(path: &Path, len: u64) -> DiscTitle {
    let title = bluray(path, len);
    let open = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path);
    let mut file = open.expect("image");
    let mut units = vec![0u8; 170 * 6144];
    for at in (0..title.size_bytes).step_by(units.len()) {
        let n = units.len().min((title.size_bytes - at) as usize);
        file.seek(std::io::SeekFrom::Start(at)).expect("seek");
        file.read_exact(&mut units[..n]).expect("read");
        for unit in units[..n].chunks_mut(6144) {
            unit.iter_mut().step_by(192).for_each(|b| *b |= 0xC0);
            assert!(libfreemkv::test_util::encrypt_unit(unit, &UNIT_KEY));
        }
        file.seek(std::io::SeekFrom::Start(at)).expect("seek");
        file.write_all(&units[..n]).expect("write");
    }
    file.sync_all().expect("sync image");
    title
}

// The key source of `aacs`, and its keys as a rip gets them: proven on units of the title.
struct Held;

impl libfreemkv::KeySource for Held {
    fn get_unit_keys(
        &self,
        _: &dyn libfreemkv::keysource::ResolveCtx,
    ) -> Result<Vec<libfreemkv::aacs::UnitKey>, libfreemkv::Error> {
        Ok(vec![libfreemkv::aacs::UnitKey {
            idx: 0,
            key: UNIT_KEY,
            index_number: 0,
        }])
    }
}

fn ring(image: &Path, title: &DiscTitle) -> KeyRing {
    use libfreemkv::aacs::mkb::AacsVersion;
    use libfreemkv::test_util::{aacs_state, unit_key_ro};
    let sectors = (title.size_bytes / SECTOR as u64) as u32;
    let disc = libfreemkv::Disc {
        volume_id: "BENCH".into(),
        meta_title: None,
        format: libfreemkv::DiscFormat::BluRay,
        capacity_sectors: sectors,
        capacity_bytes: title.size_bytes,
        layers: 1,
        layer_map: None,
        titles: vec![title.clone()],
        region: libfreemkv::disc::DiscRegion::Free,
        aacs: Some(
            aacs_state()
                .uk_ro(unit_key_ro(AacsVersion::V10, &[UNIT_KEY], &[1]))
                .build(),
        ),
        css: None,
        encrypted: true,
        aacs_error: None,
        css_error: None,
        content_format: title.content_format,
    };
    let sources: libfreemkv::KeySourceFactory =
        std::sync::Arc::new(|| vec![Box::new(Held) as Box<dyn libfreemkv::KeySource>]);
    let mut reader = libfreemkv::FileSectorSource::open(image).expect("image");
    let keys = KeyRing::acquire_for_disc(
        &disc,
        &mut reader,
        KeyScope::Titles(vec![0]),
        &sources,
        AcquireOptions::default(),
        &Ctx::default(),
    );
    keys.expect("keys").keys
}

// One PES cut into 192-byte source packets; returns how many.
fn ts_pes(out: &mut impl Write, pid: u16, id: u8, pts: u64, es: &[u8], cc: &mut u8) -> u64 {
    let mut pes = vec![0, 0, 1, id, 0, 0, 0x84, 0x80, 5];
    if id != 0xE0 {
        pes[4..6].copy_from_slice(&(es.len() as u16 + 8).to_be_bytes());
    }
    pes.extend_from_slice(&pts_field(pts));
    pes.extend_from_slice(es);
    for (i, chunk) in pes.chunks(184).enumerate() {
        let mut pkt = [0xFFu8; 192];
        pkt[..4].fill(0);
        pkt[4] = 0x47;
        pkt[5] = (pid >> 8) as u8 | if i == 0 { 0x40 } else { 0 };
        pkt[6] = pid as u8;
        let stuff = 184 - chunk.len();
        pkt[7] = if stuff == 0 { 0x10 } else { 0x30 } | *cc;
        if stuff > 0 {
            pkt[8] = (stuff - 1) as u8;
        }
        if stuff > 1 {
            pkt[9] = 0;
        }
        pkt[192 - chunk.len()..].copy_from_slice(chunk);
        *cc = (*cc + 1) & 0x0F;
        out.write_all(&pkt).expect("write");
    }
    pes.len().div_ceil(184) as u64
}

fn dvd(path: &Path, len: u64) -> DiscTitle {
    let scrambler = Scrambler::new();
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).expect("image"));
    let (mut noise, mut packs) = (Noise(0x1234_5678), 0u64);
    let frame = ac3_frame(28);
    let (mut picture, mut sound) = (0u64, 0u64);
    while packs * (SECTOR as u64) < len {
        // About 7 Mbit/s: a picture fills its packs, the first with a PTS.
        let key = picture.is_multiple_of(GOP);
        let n = if key { 40 } else { 10 + picture as usize % 12 };
        let size = 2020 + (n - 1) * 2025;
        let mut es = Vec::with_capacity(size);
        let mut unit = |head: &[u8]| {
            es.extend_from_slice(&[0, 0, 1]);
            es.extend_from_slice(head);
        };
        if key {
            unit(&[0xB3, 0x2D, 0x01, 0xE0, 0x31, 0xFF, 0xFF, 0xE0, 0x18]);
            unit(&[0xB5, 0x14, 0x8A, 0x00, 0x01, 0x00, 0x00]);
        }
        let temporal = (picture % GOP) as u8;
        let low = temporal << 6;
        if key {
            unit(&[0x00, temporal >> 2, low | 0x0F, 0xFF, 0xF8]);
        } else {
            unit(&[0x00, temporal >> 2, low | 0x17, 0xFF, 0xF8, 0x80]);
        }
        unit(&[0xB5, 0x8F, 0xFF, 0xF3, 0x80, 0x80]);
        for s in 1..=30 {
            es.extend_from_slice(&[0, 0, 1, s as u8, 0x2A]);
            noise.fill(&mut es, size * s / 30);
        }
        if key {
            // Stuffing across the edge of the scrambled part: what cracks the key on a disc.
            es[2020..2220].fill(0xFF);
        }
        let pts = 90_000 + picture * PICTURE;
        let mut rest = &es[..];
        while !rest.is_empty() {
            let first = rest.len() == size;
            let mut head = vec![0, 0, 1, 0xE0, 0x07, 0xEC, 0x90];
            head.extend_from_slice(if first { &[0x80, 5] } else { &[0, 0] });
            if first {
                head.extend_from_slice(&pts_field(pts));
            }
            let (body, tail) = rest.split_at(SECTOR - 14 - head.len());
            rest = tail;
            head.extend_from_slice(body);
            out.write_all(&scrambler.scramble(pack(pts, &head)))
                .expect("write");
            packs += 1;
        }
        picture += 1;
        while sound * AC3 < picture * PICTURE {
            let pts = 90_000 + sound * AC3;
            let fill = SECTOR - 14 - 9 - 4 - frame.len();
            let mut pes = vec![0, 0, 1, 0xBD, 0x07, 0xEC, 0x80, 0x80, fill as u8];
            pes.extend_from_slice(&pts_field(pts));
            pes.resize(9 + fill, 0xFF);
            pes.extend_from_slice(&[0x80, 1, 0, 1]);
            pes.extend_from_slice(&frame);
            out.write_all(&pack(pts, &pes)).expect("write");
            packs += 1;
            sound += 1;
        }
    }
    common::on_disk(out);
    title(ContentFormat::DvdPs, packs, (0xE0, Codec::Mpeg2), &[0x80])
}

// A 2048-byte MPEG-2 pack: its header with an SCR a little before `pts`, then `pes`.
fn pack(pts: u64, pes: &[u8]) -> [u8; SECTOR] {
    let scr = pts - 45_000;
    let mut p = [0xFFu8; SECTOR];
    p[..4].copy_from_slice(&[0, 0, 1, 0xBA]);
    p[4] = 0x44 | ((scr >> 27) as u8 & 0x38) | ((scr >> 28) as u8 & 0x03);
    p[5] = (scr >> 20) as u8;
    p[6] = 0x04 | ((scr >> 12) as u8 & 0xF8) | ((scr >> 13) as u8 & 0x03);
    p[7] = (scr >> 5) as u8;
    p[8] = 0x04 | ((scr << 3) as u8);
    p[9..14].copy_from_slice(&[0x01, 0x01, 0x89, 0xC3, 0xF8]);
    p[14..14 + pes.len()].copy_from_slice(pes);
    p
}

// The inverse of the CSS descramble, built from it: the cipher byte each plain byte comes from.
struct Scrambler([u8; 256]);

impl Scrambler {
    fn new() -> Self {
        let mut inverse = [0u8; 256];
        for b in 0..=255u8 {
            inverse[usize::from(Self::descrambled(b, [0; 5]) ^ Self::descrambled(0, [0; 5]))] = b;
        }
        Scrambler(inverse)
    }

    // Byte 0x80 of a pack of `b`s descrambled: the substituted `b` under the key stream.
    fn descrambled(b: u8, seed: [u8; 5]) -> u8 {
        Self::body(b, seed)[0x80]
    }

    fn body(b: u8, seed: [u8; 5]) -> [u8; SECTOR] {
        let mut s = [b; SECTOR];
        s[0x14] = 0x10;
        s[0x54..0x59].copy_from_slice(&seed);
        descramble_sector(&KEY, &mut s);
        s
    }

    fn scramble(&self, mut s: [u8; SECTOR]) -> [u8; SECTOR] {
        let seed = s[0x54..0x59].try_into().expect("seed");
        // `inverse` maps `T[b] ^ T[0]` to `b`, and a pack of zeros gives `T[0] ^ stream`.
        let stream = Self::body(0, seed);
        for (b, k) in s.iter_mut().zip(stream).skip(0x80) {
            *b = self.0[usize::from(*b ^ k)];
        }
        s
    }
}
