//! Blu-ray playlists, clip information and small discs made of them.

use udf::fixture::*;

pub struct PiSpec {
    pub clip_id: [u8; 5],
    pub in_time: u32,
    pub out_time: u32,
}

pub struct MarkSpec {
    pub mark_type: u8,
    pub play_item_ref: u16,
    pub timestamp: u32,
}

/// Build an MPLS playlist. `stn_counts` = (video, audio, pg, ig,
/// sec_audio, sec_video, pip_pg, dv); `stream_entries` are appended on
/// the FIRST play item in that order.
pub fn build_mpls(
    items: &[PiSpec],
    stn_counts: (u8, u8, u8, u8, u8, u8, u8, u8),
    stream_entries: &[Vec<u8>],
    marks: &[MarkSpec],
) -> Vec<u8> {
    let playlist_start: u32 = 58;
    let mut buf = Vec::new();
    buf.extend_from_slice(b"MPLS0200"); // type+version
    buf.extend_from_slice(&playlist_start.to_be_bytes()); // [8..12]
    buf.extend_from_slice(&[0u8; 28]); // mark_start placeholder + pad to 40
    // AppInfoPlayList: length(4) = 14, reserved(1), PlayList_playback_type(1) = 1
    // (sequential), playback_count(2), UO_mask(8), flags(2).
    buf.extend_from_slice(&14u32.to_be_bytes());
    buf.extend_from_slice(&[0, 1]);
    buf.extend_from_slice(&[0u8; 12]);

    // PlayList section: length(4) + reserved(2) + num_play_items(2)
    // + num_sub_paths(2) header.
    let pl_start = buf.len();
    buf.extend_from_slice(&[0u8; 4]); // length placeholder
    buf.extend_from_slice(&[0u8; 2]); // reserved
    buf.extend_from_slice(&(items.len() as u16).to_be_bytes());
    buf.extend_from_slice(&[0u8; 2]); // num_sub_paths

    for (idx, pi) in items.iter().enumerate() {
        let mut item = Vec::new();
        item.extend_from_slice(&pi.clip_id); // [0..5]
        item.extend_from_slice(b"M2TS"); // [5..9] codec_id
        item.push(0); // [9] reserved
        item.push(0); // [10] is_multi_angle (bit 4) + connection_condition (low nibble)
        item.push(0); // [11] stc_id / reserved
        item.extend_from_slice(&pi.in_time.to_be_bytes()); // [12..16]
        item.extend_from_slice(&pi.out_time.to_be_bytes()); // [16..20]
        item.extend_from_slice(&[0u8; 8]); // [20..28] UO_mask
        item.push(0); // [28] misc
        item.push(0); // [29] still_mode
        item.extend_from_slice(&[0u8; 2]); // [30..32] still_time
        if idx == 0 {
            // STN table: length(2)+reserved(2)+counts(8)+reserved(4).
            let stn_start = item.len();
            item.extend_from_slice(&[0u8; 2]); // length placeholder
            item.extend_from_slice(&[0u8; 2]); // reserved
            item.push(stn_counts.0);
            item.push(stn_counts.1);
            item.push(stn_counts.2);
            item.push(stn_counts.3);
            item.push(stn_counts.4);
            item.push(stn_counts.5);
            item.push(stn_counts.6);
            item.push(stn_counts.7);
            item.extend_from_slice(&[0u8; 4]); // reserved
            for se in stream_entries {
                item.extend_from_slice(se);
            }
            let stn_len = (item.len() - stn_start - 2) as u16;
            item[stn_start..stn_start + 2].copy_from_slice(&stn_len.to_be_bytes());
        }
        buf.extend_from_slice(&(item.len() as u16).to_be_bytes());
        buf.extend_from_slice(&item);
    }

    let pl_len = (buf.len() - pl_start - 4) as u32;
    buf[pl_start..pl_start + 4].copy_from_slice(&pl_len.to_be_bytes());

    // PlayListMark section.
    let mark_start = buf.len() as u32;
    buf[12..16].copy_from_slice(&mark_start.to_be_bytes());
    let mark_section_len = 2 + marks.len() * 14;
    buf.extend_from_slice(&(mark_section_len as u32).to_be_bytes());
    buf.extend_from_slice(&(marks.len() as u16).to_be_bytes());
    for m in marks {
        buf.push(0); // [0] reserved
        buf.push(m.mark_type); // [1] mark_type
        buf.extend_from_slice(&m.play_item_ref.to_be_bytes()); // [2..4]
        buf.extend_from_slice(&m.timestamp.to_be_bytes()); // [4..8]
        buf.extend_from_slice(&[0u8; 6]); // [8..14] PID + duration
    }
    buf
}

pub fn build_clpi(source_packet_count: u32) -> Vec<u8> {
    let mut d = vec![0u8; 60];
    d[0..4].copy_from_slice(b"HDMV");
    d[4..8].copy_from_slice(b"0200");
    // seq_info_start/prog_info_start/cpi_start all 0 → skipped.
    d[56..60].copy_from_slice(&source_packet_count.to_be_bytes());
    d
}

/// Lay a BDMV holding TWO 2-hour playlists (00800.mpls at data LBA 30000,
/// 00801.mpls at 40000) over one fully wired clip. Both playlists are
/// keepable, so a scan that returns fewer than two titles has LOST one.
pub fn two_playlist_bd_fs(disc: &mut MemDisc) -> udf::UdfFs {
    two_playlist_bd_fs_with_clpi(disc, build_clpi(4000))
}

pub fn two_playlist_bd_fs_with_clpi(disc: &mut MemDisc, clpi: Vec<u8>) -> udf::UdfFs {
    let long_mpls = || {
        build_mpls(
            &[PiSpec {
                clip_id: *b"00001",
                in_time: 0,
                out_time: 7200 * 45000, // 2 h
            }],
            (0, 0, 0, 0, 0, 0, 0, 0),
            &[],
            &[],
        )
    };
    let stream = dir(
        "STREAM",
        22,
        vec![file("00001.m2ts", 100, 5000, 1000 * 2048, true)],
        vec![],
    );
    let clipinf = dir(
        "CLIPINF",
        24,
        vec![file_with("00001.clpi", 102, 8000, clpi, false)],
        vec![],
    );
    let playlist = dir(
        "PLAYLIST",
        26,
        vec![
            file_with("00800.mpls", 104, 30000, long_mpls(), false),
            file_with("00801.mpls", 110, 40000, long_mpls(), false),
        ],
        vec![],
    );
    let bdmv = dir("BDMV", 20, vec![], vec![stream, clipinf, playlist]);
    let root = dir("", 10, vec![], vec![bdmv]);
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &root);
    udf::read_filesystem(disc).expect("fs")
}
