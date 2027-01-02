//! Writes the files of test discs to the folder it is given, each encrypted file with the same
//! file decrypted beside it: what a library must read. `run.sh` makes images of them. A second
//! folder has a clean film to make two more of.

mod film;

use aacs::content::{ALIGNED_UNIT_LEN, cpi_cleared, encrypt_unit};
use aacs::hddvd::{encrypt_file, encrypt_pack};
use aacs::mkb::AacsVersion;
use aacs::{derive::derive_vuk, inf::disc_hash, test_util as made};
use css::test_util::{checkable_sectors, title_vob};
use std::path::{Path, PathBuf};
use std::{env, fs, io};
use udf::fixture::blu_ray_image;
use udf::{SECTOR_BYTES, SectorRead};

const CSS_KEYS: [[u8; 5]; 2] = [
    [0x42, 0x13, 0x37, 0xBE, 0xEF],
    [0x07, 0x5A, 0xC3, 0x10, 0x88],
];
const PROCESSING: [u8; 16] = [0x31; 16];
const MEDIA: [u8; 16] = [0x4D; 16];
const VOLUME_ID: [u8; 16] = [0x56; 16];
const UNITS: [[u8; 16]; 2] = [[0xA1; 16], [0xB2; 16]];
const TITLES: [(u32, [u8; 16]); 2] = [(1, [0xD1; 16]), (5, [0xD5; 16])];
const PLAYLIST: &str = "VPLST000.XPL";

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let out = Out(args.next().ok_or(io::ErrorKind::InvalidInput)?.into());
    if let Some(clean) = args.next() {
        film::discs(&out, Path::new(&clean))?;
    }
    dvd(&out)?;
    let blu_ray = blu_ray(&out)?;
    image(&out, "bd", "bd250.iso")?;
    let hd_dvd = hd_dvd(&out)?;
    let keys = format!(
        "{blu_ray} = A Blu-ray | I | {id}\n{hd_dvd} = An HD DVD | I | {id}\n| PK | {pk}\n",
        id = hex(&VOLUME_ID),
        pk = hex(&PROCESSING),
    );
    out.put("KEYDB.cfg", keys.as_bytes())
}

struct Out(PathBuf);

impl Out {
    fn put(&self, name: &str, data: &[u8]) -> io::Result<()> {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap_or(Path::new("")))?;
        fs::write(path, data)
    }
}

fn hex(bytes: &[u8]) -> String {
    let digits = bytes.iter().map(|b| format!("{b:02X}"));
    format!("0x{}", digits.collect::<String>())
}

// Two scrambled titles and a clear one. Also as `css.img`, where title `n` starts at block
// 1000 * n and zeros are between them.
fn dvd(out: &Out) -> io::Result<()> {
    let mut titles = Vec::new();
    for (key, seed) in CSS_KEYS.iter().zip(1..) {
        let (start, rest) = (title_vob(key, seed), checkable_sectors(key, 300, seed + 10));
        titles.push(([start.0, rest.0].concat(), [start.1, rest.1].concat()));
    }
    let clear = titles[0].1.clone();
    titles.push((clear.clone(), clear));
    let (mut image, mut plain) = (Vec::new(), Vec::new());
    for (n, title) in (1..).zip(&titles) {
        out.put(&format!("dvd/VIDEO_TS/VTS_0{n}_1.VOB"), &title.0)?;
        out.put(&format!("plain/VTS_0{n}_1.VOB"), &title.1)?;
        for (all, title) in [(&mut image, &title.0), (&mut plain, &title.1)] {
            all.resize(n * 1000 * 2048, 0);
            all.extend(title);
        }
    }
    extras(out, "dvd")?;
    out.put("css.img", &image)?;
    out.put("plain/css.img", &plain)
}

// Names and sizes for a file system to get wrong.
fn extras(out: &Out, disc: &str) -> io::Result<()> {
    let put = |name: &str, data: &[u8]| out.put(&format!("{disc}/EXTRAS/{name}"), data);
    put("Größe.txt", b"not a whole block")?;
    put("one/two/three.bin", &[3; 2048])?;
    put("empty.txt", b"")
}

// A unit of a stream, encrypted and not.
fn unit(key: &[u8; 16], seed: u8) -> (Vec<u8>, Vec<u8>) {
    let byte = |i: usize| match i % 192 {
        0 => 0xC0 | (seed & 0x3F),
        4 => 0x47,
        at => (at as u8).wrapping_mul(seed | 1),
    };
    let mut sealed: Vec<u8> = (0..ALIGNED_UNIT_LEN).map(byte).collect();
    let plain = cpi_cleared(sealed.clone());
    assert!(encrypt_unit(&mut sealed, key));
    (sealed, plain)
}

// A disc whose two streams have a key each. Returns the hash that names it in a key file.
fn blu_ray(out: &Out) -> io::Result<String> {
    extras(out, "bd")?;
    let hash = aacs_files(out, "bd")?;
    for (key, n) in UNITS.iter().zip(1..) {
        let (mut stream, mut plain) = (Vec::new(), Vec::new());
        for seed in 0..100 {
            let (sealed, clear) = unit(key, seed);
            stream.extend(if seed % 10 == 3 { &clear } else { &sealed });
            plain.extend(clear);
        }
        out.put(&format!("bd/BDMV/STREAM/0000{n}.m2ts"), &stream)?;
        out.put(&format!("plain/0000{n}.m2ts"), &plain)?;
    }
    Ok(hash)
}

// The folder `AACS` of a Blu-ray with a key for each of two titles. Returns its hash.
fn aacs_files(out: &Out, disc: &str) -> io::Result<String> {
    let vuk = derive_vuk(&MEDIA, &VOLUME_ID);
    let sealed = UNITS.map(|key| made::sealed_key(&vuk, &key));
    let mut units = made::unit_key_ro(AacsVersion::V10, &sealed, &[1, 2]);
    // libaacs takes a file of 2048 bytes or fewer for a damaged one.
    units.resize(4096, 0);
    out.put(&format!("{disc}/AACS/Unit_Key_RO.inf"), &units)?;
    let mut mkb = made::mkb(68, &PROCESSING, &MEDIA);
    mkb.resize(1 << 20, 0);
    out.put(&format!("{disc}/AACS/MKB_RO.inf"), &mkb)?;
    for n in 1..=2 {
        let usage = made::cps_unit_usage([0x03, 0x10], 1, 0);
        out.put(&format!("{disc}/AACS/CPSUnit0000{n}.cci"), &usage)?;
    }
    // It asks for an encrypted bus, but nobody signed it: no library may believe it.
    let mut cert = vec![0; 26 + 62 + 40];
    (cert[1], cert[25], cert[67]) = (0x80, 62, 1);
    cert[14..20].copy_from_slice(b"CERTID");
    out.put(&format!("{disc}/AACS/Content000.cer"), &cert)?;
    Ok(hex(&disc_hash(&units)))
}

// The folder `disc` as an image of UDF 2.50. No free program at hand writes that with the Metadata
// Partition of a Blu-ray.
fn image(out: &Out, disc: &str, name: &str) -> io::Result<()> {
    let mut image = blu_ray_image(&out.0.join(disc))?;
    let mut bytes = vec![0; image.capacity_sectors() as usize * SECTOR_BYTES];
    image.read_sectors(0, &mut bytes, true)?;
    out.put(name, &bytes)
}

// The stream and a menu file of an HD DVD. Returns its hash, as above.
fn hd_dvd(out: &Out) -> io::Result<String> {
    let titles = made::vtkf(PLAYLIST, &derive_vuk(&MEDIA, &VOLUME_ID), &TITLES);
    out.put("hd/AACS/VTKF000.AACS", &titles)?;
    let mut mkb = made::mkb(9, &PROCESSING, &MEDIA);
    // libaacs reads on after the last record, where a disc has zeros.
    mkb.resize(1 << 16, 0);
    out.put("hd/AACS/MKBROM.AACS", &mkb)?;
    let (mut stream, mut plain) = (Vec::new(), Vec::new());
    for (number, key) in [(1, TITLES[0].1), (5, TITLES[1].1)] {
        let cpi = made::cpi(number, 1);
        let nav = made::nav_pack(&cpi);
        stream.extend(&nav);
        plain.extend(&nav);
        for seed in 0..20 {
            let clear = made::audio_pack(seed);
            let mut sealed = clear.clone();
            encrypt_pack(&mut sealed, &key, &cpi);
            let video = made::video_pack(seed);
            stream.extend([sealed, video.clone()].concat());
            plain.extend([clear, video].concat());
        }
    }
    out.put("hd/stream.evo", &stream)?;
    out.put("plain/stream.evo", &plain)?;
    let mut menu = made::container(0x01, 5, &b"<root>a menu of an HD DVD</root>".repeat(40));
    out.put("plain/menu.aca", &menu)?;
    encrypt_file(&mut menu, &TITLES[1].1);
    out.put("hd/menu.aca", &menu)?;
    Ok(hex(&disc_hash(&titles)))
}
