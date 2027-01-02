//! Values the header states provisionally: what is tallied for them and how they are patched.

use super::{MkvMuxer, ebml};
use std::io::{self, Seek, Write};
use titles::Codec;

// Deferred DefaultDuration correction for an MPEG-2 video track: the header holds the
// sequence rate (29.97 for NTSC), but soft-telecined film is 23.976 coded frames a second.
// `finish()` rewrites it when the kept frames show another standard rate.
pub(super) struct FrameRateFixup {
    /// Absolute file offset of the DefaultDuration value, and its byte length.
    pub(super) value_offset: u64,
    pub(super) value_len: usize,
    /// The value written up-front, in ns.
    pub(super) initial_ns: u64,
    pub(super) frames: u64,
    pub(super) min_pts_ns: i64,
    pub(super) max_pts_ns: i64,
    /// Frames that carried a duration, and the sum of those durations.
    pub(super) timed: u64,
    pub(super) shown_ns: u64,
    /// Half frames kept: 1 for a field picture on its own, else 2.
    pub(super) halves: u64,
}

impl FrameRateFixup {
    pub(super) fn new(value_offset: u64, value_len: usize, initial_ns: u64) -> Self {
        Self {
            value_offset,
            value_len,
            initial_ns,
            frames: 0,
            min_pts_ns: i64::MAX,
            max_pts_ns: i64::MIN,
            timed: 0,
            shown_ns: 0,
            halves: 0,
        }
    }

    // The frame period to declare instead of the one written, if the kept frames show one.
    // Their own durations are not stretched by lost pictures; the PTS span is, and serves
    // only when some frame had none.
    pub(super) fn correction(&self) -> Option<u64> {
        if self.frames < FRAME_RATE_MIN_FRAMES {
            return None;
        }
        let measured = if self.timed == self.frames {
            2.0 * self.shown_ns as f64 / self.halves as f64
        } else {
            self.max_pts_ns.saturating_sub(self.min_pts_ns) as f64 / (self.frames - 1) as f64
        };
        let ns = standard_frame_period_ns(measured, self.initial_ns)?;
        // Only pulldown makes frames longer than declared: 30 to 24, 60 to 30 and 60 to 24.
        let ratio = ns as f64 / self.initial_ns as f64;
        let possible = ratio < 1.005
            || [1.25_f64, 2.0, 2.5]
                .iter()
                .any(|r| (ratio / r - 1.0).abs() <= 0.005);
        (possible && ns != self.initial_ns && uint_len(ns) <= self.value_len).then_some(ns)
    }
}

// Fewest kept frames from which a frame period is measured, by durations or by PTS span.
const FRAME_RATE_MIN_FRAMES: u64 = 120;

// The standard frame period (ns) within 0.5% of `measured`, if any. A rate and its 1000/1001
// partner are both that near: the NTSC one is taken unless 24, 30 or 60 is declared, as
// pulldown turns 30 into 24 and 29.97 into 23.976.
fn standard_frame_period_ns(measured: f64, declared_ns: u64) -> Option<u64> {
    use titles::FrameRate::*;
    let periods = [F23_976, F24, F25, F29_97, F30, F50, F59_94, F60].map(|r| {
        let (num, den) = r.as_fraction();
        (den == 1001, (1_000_000_000u64 * den as u64) / num as u64)
    });
    let whole = [F24, F30, F60]
        .iter()
        .any(|r| 1_000_000_000 / u64::from(r.as_fraction().0) == declared_ns);
    periods
        .into_iter()
        .filter(|&(_, ns)| (measured - ns as f64).abs() <= ns as f64 * 0.005)
        .min_by_key(|&(n, _)| n == whole)
        .map(|(_, ns)| ns)
}

// Bytes `v` needs in big-endian, at least 1. (`ebml::write_uint` uses 8 for any value over
// 32 bits.)
pub(super) fn uint_len(v: u64) -> usize {
    (8 - (v.leading_zeros() / 8) as usize).max(1)
}

/// Deferred Channels correction: the track header's `Channels` byte is written up-front from
/// the (unreliable) declared count and rewritten from what the stored stream carries. MP2
/// settles by its own tracker. AC-3, E-AC-3, DTS and TrueHD take the first count read, so a file
/// cut short has one, and settle in `finish()` on the count of the main content
/// ([`ChannelTally`]).
pub(super) struct ChannelFixup {
    /// Absolute file offset of the 1-byte Channels value in the Tracks element.
    pub(super) value_offset: u64,
    /// Channel count the IFO or playlist declared; 0 when unknown and the Matroska default
    /// of 1 was written as a placeholder (AC-3, E-AC-3, MP2, DTS and TrueHD).
    pub(super) claimed: u8,
    /// Channel count currently written at `value_offset`.
    pub(super) written: u8,
    /// An MP2 track's tracker has settled: no more frames to look at.
    pub(super) settled: bool,
    /// The counts an AC-3, E-AC-3, DTS or TrueHD track's frames stated.
    pub(super) tally: ChannelTally,
    /// The core counts of DTS frames whose extension states no total.
    pub(super) core_tally: ChannelTally,
    /// Which bitstream describes the count.
    pub(super) source: ChannelSource,
    /// File offset of the 3-byte layout ("5.1") that ends a generated TrueHD track name.
    pub(super) name_layout: Option<u64>,
}

/// A channel count and how many of its channels are LFE (0 where the source does not say;
/// only TrueHD names need it).
pub(super) type Layout = (u8, u8);

// The layout text of a generated label for `channels`; always 3 bytes ("7.1"). A layout without
// a name of its own goes by its count.
fn layout_text((channels, lfe): Layout) -> Option<String> {
    use titles::AudioChannels;
    let layout = match AudioChannels::from_layout(channels.saturating_sub(lfe), lfe) {
        AudioChannels::Unknown => AudioChannels::from_count(channels),
        named => named,
    };
    let label = titles::names::generate_audio_label(&Codec::TrueHd, &layout, false);
    let (_, text) = label.rsplit_once(' ')?;
    is_layout_text(text).then(|| text.to_string())
}

// The layout of the first TrueHD major sync in `data`.
pub(super) fn truehd_layout(data: &[u8]) -> Option<Layout> {
    use packetizer::codec::truehd::{truehd_channels, truehd_lfe, truehd_sync_info_from_stream};
    let info = truehd_sync_info_from_stream(data)?.format_info;
    Some((truehd_channels(info)?, truehd_lfe(info)))
}

fn is_layout_text(text: &str) -> bool {
    matches!(text.as_bytes(), [n, b'.', lfe] if n.is_ascii_digit() && lfe.is_ascii_digit())
}

// Whether `name` is the label this crate generates for a TrueHD track of a known layout, so
// its last 3 bytes may be rewritten. Any other name is the disc's or the user's.
pub(super) fn is_generated_truehd_name(name: &str) -> bool {
    use titles::names::{generate_audio_label, generate_audio_label_atmos};
    let unknown = titles::AudioChannels::Unknown;
    name.rsplit_once(' ').is_some_and(|(brand, layout)| {
        is_layout_text(layout)
            && (brand == generate_audio_label(&Codec::TrueHd, &unknown, false)
                || brand == generate_audio_label_atmos(&Codec::TrueHd, &unknown, false))
    })
}

// Frames in a row that must state one channel count before it is taken as content: about
// half a second of AC-3. Fewer are damage or a stray sync word.
const CHANNEL_STRETCH: u32 = 16;

/// Which channel count a track's main content has. A playlist can join clips of different
/// layouts on one track (a stereo bumper, then a 5.1 feature), so the opening clip must not
/// decide. The rule: the count that most frames state, counting only stretches of at least
/// [`CHANNEL_STRETCH`] frames, the larger count on a tie. A track with no such stretch keeps
/// the first count read. Frames that state only a DTS core's count are tallied apart, see
/// [`ChannelTally::main_content`].
#[derive(Default)]
pub(super) struct ChannelTally {
    pub(super) first: Option<Layout>,
    /// The largest count two successive frames that state a total stated.
    largest: u8,
    /// The stretch under way: its count and length in frames.
    run: Option<(u8, u32)>,
    /// Frames in long enough stretches, per layout.
    frames: Vec<(Layout, u64)>,
}

impl ChannelTally {
    /// Counts one frame stating `layout`.
    pub(super) fn add(&mut self, layout: Layout) {
        let channels = layout.0;
        self.first.get_or_insert(layout);
        let len = match self.run {
            Some((c, len)) if c == channels => len.saturating_add(1),
            _ => 1,
        };
        self.run = Some((channels, len));
        // One frame alone may be damage: a count is believed once two successive
        // frames that state a total do.
        if len >= 2 {
            self.largest = self.largest.max(channels);
        }
        if len >= CHANNEL_STRETCH {
            // The frames that opened the stretch count once it proves long enough.
            let n = if len == CHANNEL_STRETCH {
                u64::from(len)
            } else {
                1
            };
            Self::credit(&mut self.frames, layout, n);
        }
    }

    fn credit(frames: &mut Vec<(Layout, u64)>, layout: Layout, n: u64) {
        match frames.iter_mut().find(|(known, _)| *known == layout) {
            Some((_, total)) => *total += n,
            None => frames.push((layout, n)),
        }
    }

    /// The main content's layout: its count, then the layout most frames of that count have.
    /// `core` holds the frames whose extension states no total, so only their core's count is
    /// known: it counts like any other, unless two successive frames that state a total read a
    /// larger count on the track, which shows it to be a part. Known limit: a plain 5.1 DTS
    /// bumper is such a larger count, so a stereo DTS-HD feature that states no total is
    /// declared as 5.1.
    pub(super) fn main_content(&self, core: &ChannelTally) -> Option<Layout> {
        let mut frames = self.frames.clone();
        for &(layout, n) in core.frames.iter().filter(|f| f.0.0 >= self.largest) {
            Self::credit(&mut frames, layout, n);
        }
        let of_count = |channels: u8| -> u64 {
            let same = frames.iter().filter(|((c, _), _)| *c == channels);
            same.map(|(_, n)| n).sum()
        };
        frames
            .iter()
            .max_by_key(|&&((channels, _), n)| (of_count(channels), channels, n))
            .map(|&(layout, _)| layout)
            .or(self.first)
            .or(core.first)
    }
}

pub(super) enum ChannelSource {
    /// AC-3 BSI `acmod` + `lfeon`.
    Ac3,
    /// MPEG audio header `mode`, plus a CRC-verified 13818-3 `mc_header` (§2.5.3.1).
    // Not gated on IFO coding mode 3: mode 2 is "MPEG-1 or MPEG-2 without extension bit stream"
    // (EP0867877A2), i.e. ext '0' multichannel; §2.5.3.1's mandatory CRC-check is the gate.
    MpegLayerII(packetizer::codec::mp2_channels::ChannelTracker),
    /// DTS-HD extension substream total, else core `AMODE` + `LFF` + XCh.
    Dts,
    /// TrueHD major sync channel count.
    TrueHd,
    /// E-AC-3 header channels, with its dependent substreams.
    Eac3,
}

/// Deferred PGS forced-subtitle detection state for one PGS subtitle track.
pub(super) struct PgsForcedFixup {
    /// Absolute file offset of the 1-byte `FlagForced` value in the Tracks element.
    pub(super) value_offset: u64,
    /// The value written up-front — the scan/vendor-label flag. Kept so
    /// `finish()` can tell a promotion from a demotion and rewrite only the byte
    /// that actually changes.
    pub(super) initial_forced: bool,
    /// Shared forced-narrative classifier fed the track's display sets. The same
    /// type drives the `info`-time forced probe, so both classify identically.
    pub(super) tracker: packetizer::codec::pgs::ForcedTracker,
}

// Deferred FlagInterlaced correction state for one video track: every
// picture's `field_order()` verdict is tallied and the header byte is
// corrected to the majority at `finish()`.
pub(super) struct FlagInterlacedFixup {
    /// Absolute file offset of the 1-byte `FlagInterlaced` value in the Tracks element.
    pub(super) value_offset: u64,
    /// `(offset, len)` of the `FieldOrder` element, or of a same-size Void reserved for it
    /// when no order was known up-front. Void'd on a demotion; filled on a promotion.
    pub(super) field_order_span: Option<(u64, u64)>,
    /// The FieldOrder written up-front, if any (else the span is the reserve).
    pub(super) initial_field_order: Option<u8>,
    /// The value written up-front (`true` = interlaced), so `finish()` rewrites
    /// only when the majority actually disagrees.
    pub(super) initial_interlaced: bool,
    /// Pictures measured progressive / interlaced across the whole track. Pictures
    /// with no scan signal (e.g. H.264/HEVC `CodingTypeOnly`) count toward neither.
    pub(super) progressive_pics: u64,
    pub(super) interlaced_pics: u64,
    /// Interlaced pictures by measured field order.
    pub(super) tff_pics: u64,
    pub(super) bff_pics: u64,
}

/// Write each `(offset, bytes)` over a fixed-size region reserved up-front, so nothing
/// shifts, then seek back to `end`. No patches, no seek.
pub(super) fn patch<W: Write + Seek, B: AsRef<[u8]>>(
    w: &mut W,
    end: u64,
    patches: impl IntoIterator<Item = (u64, B)>,
) -> io::Result<()> {
    let mut patched = false;
    for (at, bytes) in patches {
        w.seek(std::io::SeekFrom::Start(at))?;
        w.write_all(bytes.as_ref())?;
        patched = true;
    }
    if patched {
        w.seek(std::io::SeekFrom::Start(end))?;
    }
    Ok(())
}

impl<W: Write + Seek> MkvMuxer<W> {
    // Write each closed Cluster's size over its unknown-size placeholder, in file order:
    // the fixed 8-byte VINT a per-cluster `ebml::end_master` back-patch would have written.
    pub(super) fn patch_cluster_sizes(&mut self) -> io::Result<()> {
        let sizes = self.cluster_sizes.iter();
        let sizes = sizes.map(|&(at, size)| (at, ebml::fixed_width_vint8(size)));
        patch(&mut self.writer, self.pos, sizes)?;
        self.cluster_sizes.clear();
        Ok(())
    }

    // Write the end of each subtitle block another one ended over the cap it carries, in file
    // order: the 3-byte BlockDuration value.
    pub(super) fn patch_subtitle_ends(&mut self) -> io::Result<()> {
        self.subtitle_ends.sort_unstable();
        let ends = self.subtitle_ends.iter().map(|&(at, ticks)| {
            let [.., a, b, c] = ticks.to_be_bytes();
            (at, [a, b, c])
        });
        patch(&mut self.writer, self.pos, ends)?;
        self.subtitle_ends.clear();
        Ok(())
    }

    // The track's channel count is decided: say so when the declared one was wrong (and, for
    // MP2, what decided it, right or wrong), and make the header state it, as does a TrueHD
    // track name generated from the declared one.
    pub(super) fn settle_channels(&mut self, track: usize, layout: Layout) -> io::Result<()> {
        let actual = layout.0;
        let Some(fixup) = self.channel_fixups.get(track) else {
            return Ok(());
        };
        let (claimed, name_layout) = (fixup.claimed, fixup.name_layout);
        if let ChannelSource::MpegLayerII(t) = &fixup.source {
            let (frames, last) = t.evidence();
            let ext = t.extension_signalled();
            tracing::debug!(
                target: "freemkv::diag",
                "tag=mp2.channels track={track} declared={claimed} stored={actual} frames={frames} extension_signalled={ext} last_fallback={last:?}",
            );
        }
        if claimed > 0 && actual != claimed {
            tracing::warn!(
                target: "mkv",
                "audio track {track}: declared with {claimed} channels but the stored bitstream carries {actual}; trusting the bitstream",
            );
        }
        if let Some(at) = name_layout
            && let Some(text) = layout_text(layout)
        {
            patch(&mut self.writer, self.pos, [(at, text)])?;
        }
        self.write_channels(track, actual)
    }

    // Read the channel count this frame states (see `ChannelFixup` for the rule).
    pub(super) fn observe_channels(&mut self, track: usize, data: &[u8]) -> io::Result<()> {
        use packetizer::codec::{ac3, dolby, dts, truehd};
        let Some(fixup) = self.channel_fixups.get_mut(track).filter(|f| !f.settled) else {
            return Ok(());
        };
        let plain = |channels: Option<u8>| channels.map(|c| (c, 0));
        let actual = match &mut fixup.source {
            ChannelSource::Ac3 => plain(ac3::acmod_channels(data)),
            ChannelSource::MpegLayerII(t) => plain(t.observe(data)),
            ChannelSource::Dts => plain(dts::au_channels(data)),
            ChannelSource::Eac3 => plain(dolby::dolby_channels(data)),
            // Every access unit is looked at but few hold a major sync: find it with the
            // vectorised search, then parse from there.
            ChannelSource::TrueHd => memchr::memmem::find(data, &truehd::MAJOR_SYNC)
                .and_then(|at| truehd_layout(&data[at..])),
        };
        let Some(actual) = actual.filter(|&(channels, _)| channels > 0) else {
            return Ok(());
        };
        if matches!(fixup.source, ChannelSource::MpegLayerII(_)) {
            fixup.settled = true;
            return self.settle_channels(track, actual);
        }
        let core_only =
            matches!(fixup.source, ChannelSource::Dts) && dts::lacks_channel_total(data);
        // A core's count is written only while nothing else was read.
        let is_first =
            fixup.tally.first.is_none() && !(core_only && fixup.core_tally.first.is_some());
        if core_only {
            fixup.core_tally.add(actual);
        } else {
            fixup.tally.add(actual);
        }
        if is_first {
            self.write_channels(track, actual.0)?;
        }
        Ok(())
    }

    // Rewrites a track's 1-byte Channels value in place unless it already holds `actual`.
    pub(super) fn write_channels(&mut self, track: usize, actual: u8) -> io::Result<()> {
        let Some(fixup) = self
            .channel_fixups
            .get_mut(track)
            .filter(|f| f.written != actual)
        else {
            return Ok(());
        };
        fixup.written = actual;
        patch(&mut self.writer, self.pos, [(fixup.value_offset, [actual])])
    }
}
