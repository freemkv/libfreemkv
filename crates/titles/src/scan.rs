//! The scan of a whole disc.

use crate::error::Result;
use crate::mpls::Playlists;
use crate::{ContentFormat, DiscRegion, DiscTitle, bluray, dvd, hddvd};
use udf::{SectorRead, UdfFs};

/// What [`scan`] finds on a disc.
#[derive(Debug)]
#[non_exhaustive]
pub struct Scan {
    /// In no particular order. HD DVD titles have no `streams`: the disc does not list them.
    pub titles: Vec<DiscTitle>,
    /// Whether its files are transport or program streams.
    pub content_format: ContentFormat,
    /// The region, where the disc is a DVD.
    pub dvd_region: Option<DiscRegion>,
    /// The [`playlist_id`](DiscTitle::playlist_id) of the title a DVD's own navigation starts.
    pub first_play: Option<u16>,
    /// The Blu-ray playlists that were read.
    pub playlists: Playlists,
}

/// Finds the titles of a DVD, HD DVD or Blu-ray, in no particular order. A damaged file costs the
/// titles it describes. `Err` only when reading is over ([`udf::Fault::Ended`]), so a list is
/// never silently short for that.
pub fn scan<R: SectorRead + ?Sized>(mut reader: &mut R, fs: &UdfFs) -> Result<Scan> {
    let mut scan = Scan {
        titles: Vec::new(),
        content_format: ContentFormat::BdTs,
        dvd_region: None,
        first_play: None,
        playlists: Playlists::default(),
    };
    if fs.find_dir("/BDMV").is_some() {
        (scan.titles, scan.playlists) = bluray::scan_bluray_titles(&mut reader, fs)?;
    } else if fs.find_dir("/HVDVD_TS").is_some() {
        scan.content_format = ContentFormat::MpegPs;
        scan.titles = hddvd::scan_hddvd_titles(&mut reader, fs)?;
    } else if fs.find_dir("/VIDEO_TS").is_some() {
        scan.content_format = ContentFormat::DvdPs;
        let (titles, first_play, region) = dvd::scan_dvd_titles(&mut reader, fs)?;
        // A navigation that ends at a title without cells names no film.
        scan.first_play = first_play.filter(|id| {
            titles
                .iter()
                .any(|t| t.playlist_id == *id && t.size_bytes > 0)
        });
        scan.dvd_region = Some(region);
        scan.titles = titles;
    }
    Ok(scan)
}
