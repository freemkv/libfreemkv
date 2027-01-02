#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

// Items hidden from the documentation are for the engine and the other crates.

mod bluray;
mod bytes;
#[doc(hidden)]
pub mod cicp;
#[doc(hidden)]
pub mod clpi;
pub mod coding_type;
#[doc(hidden)]
pub mod diag;
mod disc_name;
mod dvd;
#[doc(hidden)]
pub mod dvd_streams;
mod error;
#[cfg(test)]
mod harness;
mod hddvd;
#[doc(hidden)]
pub mod ifo;
pub mod labels;
#[doc(hidden)]
pub mod language;
mod mpls;
#[doc(hidden)]
pub mod names;
mod ranking;
mod region;
mod scan;
mod selection;
mod selection_partition;
mod streams;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
#[doc(hidden)]
pub mod text;
mod text_ids;
mod title;
mod xml;

pub(crate) use bluray::{stream_kind, title_clips};
pub use disc_name::disc_name;
pub use error::{Error, Result};
pub use hddvd::playlist_name as hddvd_playlist_name;
#[doc(hidden)]
pub use hddvd::{HDDVD_CLIP_EXT, MAX_HDDVD_CLIPS, MAX_HDDVD_EXTENTS, MAX_XPL_TITLES};
pub use menus::bluray::bdjo;
pub use names::{audio_codec_label, fill_defaults};
pub use ranking::{
    CANONICAL_TITLE_ORDER_KEYS, FeaturePlaylistHint, MAIN_FEATURE_ORDER_KEYS, TitleRank,
    canonical_title_order, first_play_bluray, main_feature_order, rank_titles, sort_canonical,
    sort_main_feature,
};
pub use region::{BdRegion, DiscRegion};
pub use scan::{Scan, scan};
#[doc(hidden)]
pub use selection::DeclaredTrack;
pub use selection::{ContentSegment, EpisodeEvidence, TitleSelectionEvidence};
pub use streams::{
    AudioChannels, AudioStream, Codec, CodecKind, ColorSpace, FrameRate, HdrFormat, LabelPurpose,
    LabelQualifier, MP2_EXTENSION_LABEL, MVC_DEPENDENT_LABEL, MeasuredCicp, Resolution, SampleRate,
    Stream, SubtitleStream, VideoStream,
};
pub(crate) use text_ids::xml_text;
pub use text_ids::{ClipId, Lang};
pub(crate) use title::numbered_chapters;
pub use title::{Chapter, Clip, ContentFormat, DiscTitle, Extent};

#[cfg(test)]
#[path = "../../../tests/sweep.rs"]
mod sweep;
#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
