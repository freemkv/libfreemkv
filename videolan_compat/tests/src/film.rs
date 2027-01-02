//! The discs with a film that a player can play: from the clean files of a DVD and a clean Blu-ray
//! stream, which `run.sh` makes, the same encrypted.

use crate::{CSS_KEYS, Out, UNITS, aacs_files, image};
use aacs::content::{ALIGNED_UNIT_LEN, encrypt_unit};
use css::lfsr::scramble_sector;
use std::path::Path;
use std::{fs, io};
use titles::test_util::bluray::{MarkSpec, PiSpec, build_mpls};

const PACKET: usize = 192;
// A packet that says nothing, to fill the last unit.
const NULL_PACKET: [u8; 8] = [0, 0, 0, 0, 0x47, 0x1F, 0xFF, 0x10];
// The title has room on both sides of the film, which ffmpeg starts at 1.4 seconds: a player leaves
// out what is outside of it.
const START: u32 = 45_000;
const SECONDS: u32 = 64;

/// `clean` has `dvd/VIDEO_TS` and `film.m2ts`.
pub fn discs(out: &Out, clean: &Path) -> io::Result<()> {
    for file in fs::read_dir(clean.join("dvd/VIDEO_TS"))? {
        let file = file?;
        let name = file.file_name().into_string();
        let name = name.map_err(|_| io::ErrorKind::InvalidData)?;
        let mut data = fs::read(file.path())?;
        if name.ends_with(".VOB") {
            scramble(&mut data);
        }
        out.put(&format!("film-dvd/VIDEO_TS/{name}"), &data)?;
    }

    let mut stream = fs::read(clean.join("film.m2ts"))?;
    while !stream.len().is_multiple_of(ALIGNED_UNIT_LEN) {
        stream.extend(NULL_PACKET);
        stream.resize(stream.len().next_multiple_of(PACKET), 0xFF);
    }
    let starts = starts(&stream);
    assert!(!starts.is_empty());
    blu_ray(out, "clean-bd", &stream, &starts)?;
    out.put("plain/film.m2ts", &stream)?;
    for unit in stream.as_chunks_mut::<ALIGNED_UNIT_LEN>().0 {
        let packets = unit.as_chunks_mut::<PACKET>().0;
        packets.iter_mut().for_each(|p| p[0] |= 0xC0);
        assert!(encrypt_unit(unit, &UNITS[0]));
    }
    aacs_files(out, "film-bd")?;
    blu_ray(out, "film-bd", &stream, &starts)
}

// Where a player can start: the number of each packet that opens a picture with a sequence header,
// and the time of that picture in 45 kHz.
fn starts(stream: &[u8]) -> Vec<(u32, u32)> {
    let start = |packet: &[u8]| {
        let (head, body) = packet[4..].split_first_chunk::<4>()?;
        let body = match head[3] & 0x30 {
            0x10 => body,
            0x30 => body.get(1 + usize::from(body[0])..)?,
            _ => return None,
        };
        // The first packet of a PES packet of the picture, with its time.
        let picture = head[1] & 0x5F == 0x50 && head[2] == 0x11;
        if !picture || body.get(7)? & 0x80 == 0 || !body.windows(4).any(|w| w == [0, 0, 1, 0xB3]) {
            return None;
        }
        let [a, b, c, d, e] = *body.get(9..)?.first_chunk::<5>()?;
        let [a, b, c, d, e] = [a >> 1 & 7, b, c >> 1, d, e >> 1].map(u64::from);
        Some(((a << 30 | b << 22 | c << 15 | d << 7 | e) / 2) as u32)
    };
    let packets = (0..).zip(stream.as_chunks::<PACKET>().0);
    packets
        .filter_map(|(at, packet)| Some((at, start(packet)?)))
        .collect()
}

// Every pack that opens with picture or sound, as on a disc that is sold.
fn scramble(vob: &mut [u8]) {
    for pack in vob.as_chunks_mut::<{ css::SECTOR_LEN }>().0 {
        let opens = pack[0x0D] & 7 == 0 && pack[0x0E..0x11] == [0, 0, 1];
        if opens && matches!(pack[0x11], 0xBD | 0xC0 | 0xE0) {
            pack[0x14] |= 0x10;
            scramble_sector(&CSS_KEYS[0], pack);
        }
    }
}

// A Blu-ray whose one title is `stream`, and its image.
fn blu_ray(out: &Out, disc: &str, stream: &[u8], starts: &[(u32, u32)]) -> io::Result<()> {
    let item = PiSpec {
        clip_id: *b"00001",
        in_time: START,
        out_time: START + SECONDS * 45_000,
    };
    let chapter = MarkSpec {
        mark_type: 1,
        play_item_ref: 0,
        timestamp: START,
    };
    let streams = [
        vec![9, 1, 0x10, 0x11, 0, 0, 0, 0, 0, 0, 5, 0x02, 0x14, 0, 0, 0],
        [
            &[9, 1, 0x11, 0, 0, 0, 0, 0, 0, 0, 5, 0x81, 0x31][..],
            b"eng",
        ]
        .concat(),
    ];
    let playlist = build_mpls(&[item], (1, 1, 0, 0, 0, 0, 0, 0), &streams, &[chapter]);
    let packets = (stream.len() / PACKET) as u32;
    for (name, data) in [
        ("index.bdmv", &index()[..]),
        ("MovieObject.bdmv", &movie_object()[..]),
        ("PLAYLIST/00001.mpls", &playlist[..]),
        ("CLIPINF/00001.clpi", &clip_info(packets, starts)[..]),
        ("STREAM/00001.m2ts", stream),
    ] {
        out.put(&format!("{disc}/BDMV/{name}"), data)?;
    }
    image(out, disc, &format!("{disc}.iso"))
}

// `kind`, then `words`, and zeros up to byte 40, where the first section is.
fn header(kind: &[u8; 8], words: &[u32]) -> Vec<u8> {
    let mut file = kind.to_vec();
    file.extend(words.iter().flat_map(|w| w.to_be_bytes()));
    file.resize(40, 0);
    file
}

// Adds a section behind its length.
fn section(file: &mut Vec<u8>, data: &[u8]) {
    file.extend((data.len() as u32).to_be_bytes());
    file.extend(data);
}

// One title, which plays the movie object 0. No first play and no menu.
fn index() -> Vec<u8> {
    const NONE: [u8; 12] = [0x40, 0, 0, 0, 0, 0, 0xFF, 0xFF, 0, 0, 0, 0];
    const TITLE: [u8; 12] = [0x40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let mut file = header(b"INDX0200", &[78, 0]);
    let mut app_info = [0; 34];
    app_info[1] = 0x14;
    section(&mut file, &app_info);
    section(&mut file, &[&NONE[..], &NONE, &[0, 1], &TITLE].concat());
    file
}

// One object with one command: play playlist 1.
fn movie_object() -> Vec<u8> {
    let command = [0x22, 0x80, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0];
    let mut file = header(b"MOBJ0200", &[0]);
    section(
        &mut file,
        &[&[0, 0, 0, 0, 0, 1, 0, 0, 0, 1][..], &command].concat(),
    );
    file
}

// The table of `starts`. Times and places are in two parts, a coarse one for many fine ones.
fn entry_points(starts: &[(u32, u32)]) -> Vec<u8> {
    let (mut coarse, mut fine) = (Vec::new(), Vec::new());
    let mut last = None;
    for (n, &(packet, time)) in (0u32..).zip(starts) {
        let group = Some((packet >> 17, time >> 19));
        if group != last {
            coarse.extend((n << 14 | time >> 18).to_be_bytes());
            coarse.extend(packet.to_be_bytes());
            last = group;
        }
        fine.extend((1 << 28 | (time >> 8 & 0x7FF) << 17 | packet & 0x1_FFFF).to_be_bytes());
    }
    // A map for one stream, the picture. Its counts have 16 and 18 bits, behind 10 that are not used
    // and the kind of the stream in 4.
    let mut map = vec![0, 1, 0, 1, 0x10, 0x11];
    let counts = (1 << 34) | ((coarse.len() as u64 / 8) << 18) | (fine.len() as u64 / 4);
    map.extend(&counts.to_be_bytes()[2..]);
    map.extend(14u32.to_be_bytes());
    map.extend((4 + coarse.len() as u32).to_be_bytes());
    [map, coarse, fine].concat()
}

// A clip of `packets` packets with one picture and one sound.
fn clip_info(packets: u32, starts: &[(u32, u32)]) -> Vec<u8> {
    let mut clip = vec![0, 0, 1, 1, 0, 0, 0, 0];
    clip.extend(6_000_000u32.to_be_bytes());
    clip.extend(packets.to_be_bytes());
    clip.resize(clip.len() + 128, 0);
    clip.extend([0, 30, 0x80]);
    clip.extend(b"HDMV");
    clip.resize(clip.len() + 25, 0);

    let mut sequence = vec![0, 1, 0, 0, 0, 0, 1, 0, 0x10, 0x01, 0, 0, 0, 0];
    sequence.extend(START.to_be_bytes());
    sequence.extend((START + SECONDS * 45_000).to_be_bytes());

    let mut program = vec![0, 1, 0, 0, 0, 0, 0x01, 0x00, 2, 0];
    for stream in [
        &[0x10, 0x11, 21, 0x02, 0x14, 0x20][..],
        &[&[0x11, 0x00, 21, 0x81, 0x31][..], b"eng"].concat()[..],
    ] {
        let end = program.len() + 3 + 21;
        program.extend(stream);
        program.resize(end, 0);
    }

    let mut file = header(b"HDMV0200", &[]);
    section(&mut file, &clip);
    for (at, data) in [
        (8, &sequence[..]),
        (12, &program[..]),
        (16, &entry_points(starts)[..]),
        (20, &[][..]),
    ] {
        let start = file.len() as u32;
        file[at..at + 4].copy_from_slice(&start.to_be_bytes());
        section(&mut file, data);
    }
    file
}
