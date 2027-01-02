//! Small HD DVDs.

use udf::fixture::*;

/// Build a UDF with an `HVDVD_TS/` tree holding the listed `.evo` clips
/// (name, sector count, data LBA).
pub fn make_hddvd_fs(disc: &mut MemDisc, evos: &[(&str, u32, u32)]) -> udf::UdfFs {
    // ICBs are handed out from 100 upward, one per EVO, so the index IS
    // the offset from that base.
    let files: Vec<_> = evos
        .iter()
        .enumerate()
        .map(|(i, (name, sectors, data_lba))| {
            file(
                name,
                100 + i as u32,
                *data_lba,
                u64::from(*sectors) * 2048,
                true,
            )
        })
        .collect();
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &root);
    udf::read_filesystem(disc).expect("fs")
}

// Advanced-Content playlist (XPL): a minimal but faithful VPLST000.XPL —
// default namespace, a MainMovie title whose feature is a two-clip
// layer-break split with two chapters, plus a deleted-scene title.
pub const SYNTH_XPL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Playlist majorVersion="1" minorVersion="0" xmlns="http://www.dvdforum.org/2005/HDDVDVideo/Playlist">
  <!-- Authored with TOSHIBA AdvMain -->
  <TitleSet timeBase="60fps" tickBase="60fps" defaultLanguage="en">
    <Title titleNumber="2" titleDuration="01:37:20:00" id="MainMovie" displayName="Main Movie">
      <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:48:29:50" src="file:///dvddisc/HVDVD_TS/FEATURE_1.MAP" dataSource="Disc">
        <Video track="1" mediaAttr="2"/>
        <Audio track="1" streamNumber="1" description="English DD+"/>
      </PrimaryAudioVideoClip>
      <PrimaryAudioVideoClip titleTimeBegin="00:48:29:50" clipTimeBegin="00:00:00:00" titleTimeEnd="01:37:20:00" src="file:///dvddisc/HVDVD_TS/FEATURE_2.MAP" seamless="true">
        <Video track="1" mediaAttr="2"/>
      </PrimaryAudioVideoClip>
      <ChapterList>
        <Chapter displayName="Chapter  1" titleTimeBegin="00:00:00:00" />
        <Chapter displayName="Chapter  2" titleTimeBegin="00:03:40:30" />
      </ChapterList>
    </Title>
    <Title titleNumber="7" titleDuration="00:00:44:29" id="Deleted5" displayName="Deleted Scenes - Veronica Past">
      <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:44:29" src="file:///dvddisc/HVDVD_TS/DEL5_VERONICAPAST.MAP" />
    </Title>
  </TitleSet>
</Playlist>"#;

// Builds a UDF with HVDVD_TS/ .evo clips plus an ADV_OBJ/VPLST000.XPL
// carrying `xpl`, so scan_hddvd_titles takes the playlist path.
pub fn make_hddvd_fs_xpl(disc: &mut MemDisc, evos: &[(&str, u32, u32)], xpl: &[u8]) -> udf::UdfFs {
    // ICBs are handed out from 100 upward, one per EVO, so the index IS
    // the offset from that base.
    let hv_files: Vec<_> = evos
        .iter()
        .enumerate()
        .map(|(i, (name, sectors, data_lba))| {
            file(
                name,
                100 + i as u32,
                *data_lba,
                u64::from(*sectors) * 2048,
                true,
            )
        })
        .collect();
    let root = dir(
        "",
        10,
        vec![],
        vec![
            dir("HVDVD_TS", 20, hv_files, vec![]),
            dir(
                "ADV_OBJ",
                30,
                vec![file_with("VPLST000.XPL", 40, 4000, xpl.to_vec(), true)],
                vec![],
            ),
        ],
    );
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &root);
    udf::read_filesystem(disc).expect("fs")
}

/// Lay an `HVDVD_TS/` holding exactly the given `(name, icb_lba, data_lba,
/// size)` clips — unlike `make_hddvd_fs`, the caller chooses each entry's
/// ICB, so many names can be pointed at ONE File Entry.
pub fn lay_hddvd_clips(disc: &mut MemDisc, specs: Vec<udf::fixture::FileSpec>) {
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, specs, vec![])]);
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &root);
}
