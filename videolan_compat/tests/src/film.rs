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
// The title has room on both sides of the film, which ffmpeg starts at 1.4 seconds: a player takes out
// what lies outside of it.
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
    blu_ray(out, "clean-bd", &stream)?;
    out.put("plain/film.m2ts", &stream)?;
    for unit in stream.chunks_exact_mut(ALIGNED_UNIT_LEN) {
        unit.chunks_exact_mut(PACKET).for_each(|p| p[0] |= 0xC0);
        assert!(encrypt_unit(unit, &UNITS[0]));
    }
    aacs_files(out, "film-bd")?;
    blu_ray(out, "film-bd", &stream)
}

// Every pack that opens with picture or sound, as on a disc that is sold.
fn scramble(vob: &mut [u8]) {
    for pack in vob.chunks_exact_mut(css::SECTOR_LEN) {
        let opens = pack[0x0D] & 7 == 0 && pack[0x0E..0x11] == [0, 0, 1];
        if opens && matches!(pack[0x11], 0xBD | 0xC0 | 0xE0) {
            pack[0x14] |= 0x10;
            scramble_sector(&CSS_KEYS[0], pack);
        }
    }
}

// A Blu-ray whose one title is `stream`, and its image.
fn blu_ray(out: &Out, disc: &str, stream: &[u8]) -> io::Result<()> {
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
        ("CLIPINF/00001.clpi", &clip_info(packets)[..]),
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

// A clip of `packets` packets with one picture and one sound, without entry points.
fn clip_info(packets: u32) -> Vec<u8> {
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
        (16, &[][..]),
        (20, &[][..]),
    ] {
        let start = file.len() as u32;
        file[at..at + 4].copy_from_slice(&start.to_be_bytes());
        section(&mut file, data);
    }
    file
}
