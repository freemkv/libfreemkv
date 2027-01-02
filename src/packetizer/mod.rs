//! What the parsers and the container formats share: the packet a parser takes, the frame it
//! gives, and what an output reports as left out.

mod fit;
mod frame;
mod lost;

pub use fit::{FitReport, SkipReason};
pub(crate) use fit::{UnstoredExtensions, mp2_base_pid};
pub(crate) use frame::finish_once;
pub use frame::{Frame, FrameSink, FrameSource, Packet, SourcePos, TrackTiming};
pub(crate) use lost::LostUnits;
