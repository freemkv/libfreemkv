//! Small HD DVDs.

use udf::fixture::*;

/// Lays an `HVDVD_TS/` of `clips`.
pub fn lay_hddvd_clips(disc: &mut MemDisc, clips: Vec<FileSpec>) {
    lay(disc, clips, None);
}

/// An `HVDVD_TS/` of `.evo` clips: name, sectors, data LBA.
pub fn make_hddvd_fs(disc: &mut MemDisc, evos: &[(&str, u32, u32)]) -> udf::UdfFs {
    lay(disc, evo_files(evos), None);
    udf::read_filesystem(disc).expect("fs")
}

/// [`make_hddvd_fs`] with the playlist `xpl` as `ADV_OBJ/VPLST000.XPL`.
pub fn make_hddvd_fs_xpl(disc: &mut MemDisc, evos: &[(&str, u32, u32)], xpl: &[u8]) -> udf::UdfFs {
    lay(disc, evo_files(evos), Some(xpl));
    udf::read_filesystem(disc).expect("fs")
}

/// Clips as [`make_hddvd_fs`] takes them, their File Entries from 100 upward.
pub fn evo_files(evos: &[(&str, u32, u32)]) -> Vec<FileSpec> {
    (100..)
        .zip(evos)
        .map(|(icb, &(name, sectors, at))| file(name, icb, at, u64::from(sectors) * 2048, true))
        .collect()
}

fn lay(disc: &mut MemDisc, clips: Vec<FileSpec>, xpl: Option<&[u8]>) {
    let mut folders = vec![dir("HVDVD_TS", 20, clips, vec![])];
    if let Some(xpl) = xpl {
        let file = file_with("VPLST000.XPL", 40, 4000, xpl.to_vec(), true);
        folders.push(dir("ADV_OBJ", 30, vec![file], vec![]));
    }
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &dir("", 10, vec![], folders));
}

/// A playlist of two titles: a feature split over two clips, with two chapters, and a deleted
/// scene.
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
