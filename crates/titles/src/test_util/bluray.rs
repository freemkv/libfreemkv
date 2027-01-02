//! Blu-ray playlists, clip information and small discs made of them.

use std::ops::Range;
use udf::fixture::*;

/// A PlayItem that plays `ticks` (45 kHz) of `clip`. `counts` are those of its STN table (video,
/// audio, PG, IG, secondary audio, secondary video, PiP PG, Dolby Vision) and `entries` the
/// entries.
pub fn play_item(
    clip: &[u8; 5],
    ticks: Range<u32>,
    counts: [u8; 8],
    entries: &[Vec<u8>],
) -> Vec<u8> {
    let mut item = clip.to_vec();
    item.extend_from_slice(b"M2TS");
    item.extend_from_slice(&[0, 1, 0]); // reserved, angle flag and connection (1: a cut), STC id
    item.extend_from_slice(&ticks.start.to_be_bytes());
    item.extend_from_slice(&ticks.end.to_be_bytes());
    item.resize(36, 0); // UO mask, still mode, then the table's length and a reserved word
    item.extend_from_slice(&counts);
    item.extend_from_slice(&[0; 4]);
    item.extend(entries.concat());
    let stn_len = (item.len() - 34) as u16;
    item[32..34].copy_from_slice(&stn_len.to_be_bytes());
    item
}

/// An STN entry for the stream `pid` of the play item's own clip, with its attributes: the coding
/// type, and what follows for its kind.
pub fn stn_entry(pid: u16, attributes: &[u8]) -> Vec<u8> {
    let [hi, lo] = pid.to_be_bytes();
    let mut entry = vec![3, 1, hi, lo, attributes.len() as u8];
    entry.extend_from_slice(attributes);
    entry
}

/// A sequential playlist of `items`, with `marks` of (type, play item, 45 kHz time).
pub fn mpls(items: &[Vec<u8>], marks: &[(u8, u16, u32)]) -> Vec<u8> {
    let mut list = vec![0; 2];
    list.extend_from_slice(&(items.len() as u16).to_be_bytes());
    list.extend_from_slice(&[0; 2]);
    for item in items {
        list.extend_from_slice(&(item.len() as u16).to_be_bytes());
        list.extend_from_slice(item);
    }
    let mut table = (marks.len() as u16).to_be_bytes().to_vec();
    for (kind, item, time) in marks {
        table.extend_from_slice(&[0, *kind]);
        table.extend_from_slice(&item.to_be_bytes());
        table.extend_from_slice(&time.to_be_bytes());
        table.extend_from_slice(&[0; 6]); // PID, duration
    }

    let mut data = b"MPLS0200".to_vec();
    data.extend_from_slice(&58u32.to_be_bytes());
    data.extend_from_slice(&(62 + list.len() as u32).to_be_bytes());
    data.resize(40, 0);
    // AppInfoPlayList, its playback type at 45.
    data.extend_from_slice(&[0, 0, 0, 14, 0, 1]);
    data.resize(58, 0);
    for section in [list, table] {
        data.extend_from_slice(&(section.len() as u32).to_be_bytes());
        data.extend(section);
    }
    data
}

/// The head of a clip information file that states `source_packet_count`.
pub fn build_clpi(source_packet_count: u32) -> Vec<u8> {
    let mut d = b"HDMV0200".to_vec();
    d.resize(56, 0);
    d.extend_from_slice(&source_packet_count.to_be_bytes());
    d
}

/// Lays a BDMV with the files of its STREAM, STREAM/SSIF, CLIPINF and PLAYLIST folders; the last
/// two of the folders are there only when they hold something.
pub fn lay_bdmv(
    disc: &mut MemDisc,
    stream: Vec<FileSpec>,
    ssif: Vec<FileSpec>,
    clipinf: Vec<FileSpec>,
    playlist: Vec<FileSpec>,
) -> udf::UdfFs {
    let mut stream = dir("STREAM", 22, stream, vec![]);
    if !ssif.is_empty() {
        stream.subdirs.push(dir("SSIF", 28, ssif, vec![]));
    }
    let mut folders = vec![stream, dir("CLIPINF", 24, clipinf, vec![])];
    if !playlist.is_empty() {
        folders.push(dir("PLAYLIST", 26, playlist, vec![]));
    }
    build_udf_skeleton(disc, 10);
    lay_dir(
        disc,
        &dir("", 10, vec![], vec![dir("BDMV", 20, vec![], folders)]),
    );
    udf::read_filesystem(disc).expect("fs")
}

/// Two playlists of two hours (00800.mpls at data LBA 30000, 00801.mpls at 40000) over one clip:
/// its stream file has its File Entry at 100, its `.clpi` its data at 8000.
pub fn two_playlist_bd_fs(disc: &mut MemDisc) -> udf::UdfFs {
    two_playlist_bd_fs_with_clpi(disc, build_clpi(4000))
}

/// A Blu-ray with two playlists whose clip information files are all `clpi`.
pub fn two_playlist_bd_fs_with_clpi(disc: &mut MemDisc, clpi: Vec<u8>) -> udf::UdfFs {
    let list = mpls(&[play_item(b"00001", 0..7200 * 45000, [0; 8], &[])], &[]);
    lay_bdmv(
        disc,
        vec![file("00001.m2ts", 100, 5000, 1000 * 2048, true)],
        vec![],
        vec![file_with("00001.clpi", 102, 8000, clpi, false)],
        vec![
            file_with("00800.mpls", 104, 30000, list.clone(), false),
            file_with("00801.mpls", 110, 40000, list, false),
        ],
    )
}

/// One PlayItem: its clip, its length in seconds, and the primary audio streams
/// `(pid, coding_type, language)` its own STN table lists.
pub type StnItem<'a> = (&'a [u8; 5], u32, &'a [(u16, u8, &'a str)]);

/// A playlist whose PlayItems each carry their own STN table. It does not say that it plays them
/// in order.
pub fn build_mpls_items(items: &[StnItem<'_>]) -> Vec<u8> {
    let items: Vec<Vec<u8>> = items
        .iter()
        .map(|(clip, secs, audio)| {
            let entries: Vec<Vec<u8>> = audio
                .iter()
                .map(|(pid, coding, lang)| {
                    stn_entry(*pid, &[&[*coding, 0x61][..], lang.as_bytes()].concat())
                })
                .collect();
            let counts = [0, audio.len() as u8, 0, 0, 0, 0, 0, 0];
            play_item(clip, 0..secs * 45_000, counts, &entries)
        })
        .collect();
    let mut data = mpls(&items, &[]);
    data[45] = 0;
    data
}

/// A disc with `jar` as `/BDMV/JAR/00000.jar`, its data at `PART_START + 4000`.
pub fn disc_with_jar(jar: Vec<u8>) -> (MemDisc, udf::UdfFs) {
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, jar, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    mount(&root)
}

/// A stored zip of `entries`.
pub fn stored_zip_of<N: AsRef<str>>(entries: &[(N, Vec<u8>)]) -> Vec<u8> {
    use std::io::Write as _;
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let opts =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for (name, body) in entries {
        w.start_file(name.as_ref(), opts).expect("start_file");
        w.write_all(body).expect("write");
    }
    w.finish().expect("finish").into_inner()
}
