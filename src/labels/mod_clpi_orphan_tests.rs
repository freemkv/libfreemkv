// Build a CLPI ProgramInfo section for one program from (pid, stream_coding_info) pairs,
// per crate::clpi::parse_program_info.
fn build_program_info(streams: &[(u16, Vec<u8>)]) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(0); // reserved
    body.push(1); // num_programs = 1
    body.extend_from_slice(&0u32.to_be_bytes()); // spn_program_sequence_start
    body.extend_from_slice(&0u16.to_be_bytes()); // program_map_pid
    body.push(streams.len() as u8); // num_streams
    body.push(0); // num_groups
    for (pid, sci) in streams {
        body.extend_from_slice(&pid.to_be_bytes());
        body.push(sci.len() as u8);
        body.extend_from_slice(sci);
    }
    let mut out = Vec::new();
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

// Build a full CLPI buffer (HDMV header + ProgramInfo) for (pid, coding_type, lang)
// streams.
pub(super) fn build_clpi(streams: &[(u16, u8, &str)]) -> Vec<u8> {
    use crate::consts::coding_type as c;
    let sci_streams: Vec<(u16, Vec<u8>)> = streams
        .iter()
        .map(|(pid, coding, lang)| {
            let lang_bytes = lang.as_bytes();
            let sci = match *coding {
                c::PG | c::IG => {
                    let mut v = vec![*coding];
                    v.extend_from_slice(lang_bytes);
                    v
                }
                _ => {
                    let mut v = vec![*coding, 0x61];
                    v.extend_from_slice(lang_bytes);
                    v
                }
            };
            (*pid, sci)
        })
        .collect();
    let pi = build_program_info(&sci_streams);
    let mut buf = vec![0u8; 60];
    buf[0..4].copy_from_slice(b"HDMV");
    buf[4..8].copy_from_slice(b"0200");
    let prog_info_start: u32 = 60;
    buf[12..16].copy_from_slice(&prog_info_start.to_be_bytes());
    buf[56..60].copy_from_slice(&1000u32.to_be_bytes()); // source_packet_count
    buf.extend_from_slice(&pi);
    buf
}

// One PlayItem: its clip, its length in seconds, and the primary audio streams
// `(pid, coding_type, language)` its own STN table lists.
pub(crate) type StnItem<'a> = (&'a [u8; 5], u32, &'a [(u16, u8, &'a str)]);

// Build an MPLS whose PlayItems each carry their own STN table.
pub(crate) fn build_mpls_items(items: &[StnItem<'_>]) -> Vec<u8> {
    let mut pl = vec![0u8; 6];
    pl.extend_from_slice(&(items.len() as u16).to_be_bytes());
    pl.extend_from_slice(&[0u8; 2]);
    for (clip, secs, audio) in items {
        let mut item = clip.to_vec();
        item.extend_from_slice(b"M2TS");
        item.extend_from_slice(&[0u8; 3]);
        item.extend_from_slice(&0u32.to_be_bytes());
        item.extend_from_slice(&(secs * 45_000).to_be_bytes());
        item.extend_from_slice(&[0u8; 12]); // UO mask, misc, still
        let mut stn = [0u8; 16];
        stn[5] = audio.len() as u8;
        item.extend_from_slice(&stn);
        for (pid, coding, lang) in *audio {
            item.extend_from_slice(&[3, 0x01]);
            item.extend_from_slice(&pid.to_be_bytes());
            item.extend_from_slice(&[5, *coding, 0x61]);
            item.extend_from_slice(lang.as_bytes());
        }
        pl.extend_from_slice(&(item.len() as u16).to_be_bytes());
        pl.extend_from_slice(&item);
    }
    let pl_len = (pl.len() - 4) as u32;
    pl[0..4].copy_from_slice(&pl_len.to_be_bytes());
    let mut buf = b"MPLS0200".to_vec();
    buf.extend_from_slice(&40u32.to_be_bytes());
    buf.extend_from_slice(&[0u8; 28]);
    buf.extend_from_slice(&pl);
    buf
}
