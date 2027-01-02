#![doc = include_str!("../README.md")]

// Items hidden from the documentation are for libfreemkv, whose scan still uses them.

#[doc(hidden)]
pub mod bdnav;
mod bytes;
pub mod clpi;
pub mod coding_type;
#[doc(hidden)]
pub mod dvd_streams;
#[doc(hidden)]
pub mod dvdnav;
mod error;
#[cfg(test)]
mod harness;
pub mod ifo;
pub mod mpls;
mod region;
mod selection;
#[doc(hidden)]
pub mod selection_partition;
mod streams;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
#[doc(hidden)]
pub mod text;
mod text_ids;
mod title;

pub use bdnav::bdjo;
pub use error::{Error, Result};
pub use region::{BdRegion, DiscRegion};
#[doc(hidden)]
pub use selection::DeclaredTrack;
pub use selection::{ContentSegment, EpisodeEvidence, TitleSelectionEvidence};
pub use streams::{
    AudioChannels, AudioStream, Codec, CodecKind, ColorSpace, FrameRate, HdrFormat, LabelPurpose,
    LabelQualifier, MP2_EXTENSION_LABEL, MVC_DEPENDENT_LABEL, MeasuredCicp, Resolution, SampleRate,
    Stream, SubtitleStream, VideoStream,
};
#[doc(hidden)]
pub use text_ids::xml_text;
pub use text_ids::{ClipId, Lang};
pub use title::{Chapter, Clip, ContentFormat, DiscTitle, Extent};
#[doc(hidden)]
pub use title::{chapter_name, numbered_chapters};

#[cfg(test)]
#[path = "../../../src/sweep.rs"]
mod sweep;
#[cfg(test)]
#[path = "../../../src/testlog.rs"]
mod testlog;
