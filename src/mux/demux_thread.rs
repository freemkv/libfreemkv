//! The demux end of the read thread: [`DemuxOut`] runs the TS or the PS demuxer over each batch
//! where it was read and decrypted, and sends the packets to the caller over a bounded channel,
//! so reading and codec parse pipeline instead of serialise.
//!
//! [`spawn`] returns the thread's handle plus a `Receiver<DemuxBatch>`. Dropping the handle
//! joins the thread, which exits only once that receiver is gone: drop the receiver FIRST (an
//! owner declares it before the handle), or a thread blocked on a full channel deadlocks the join.

use crate::error::Error;
use crate::halt::{Halt, WAIT_SLICE};
use crate::sector::SectorSource;
use crate::sector::prefetched::{BatchOut, ByteView, PrefetchShell, send_or_stop, spawn_producer};
use crate::sector::read_stage::ExtentWalk;
use crossbeam_channel::{Receiver, Sender, bounded};
use std::time::{Duration, Instant};

/// Output channel depth: these wait while the consumer (codec parser) works on another batch and
/// the read thread on the next.
const DEMUX_CHANNEL_DEPTH: usize = 2;

/// One demuxed batch flowing from the read thread to the consumer.
pub(crate) enum DemuxBatch {
    /// Demuxed transport-stream packets; may be empty (sent so a consumer that is gone is
    /// noticed).
    Ts(Vec<super::ts::PesPacket>),
    /// Demuxed program-stream packets; may be empty, as for `Ts`.
    Ps(Vec<super::ps::PsPacket>),
    /// Underlying reader returned an error. Terminal.
    Err(std::io::Error),
    /// Explicit clean-completion sentinel. The worker sends this as its
    /// LAST message when the input is exhausted and no Stop is pending (a Stop
    /// is `Err(Halted)`, never EOF) so the consumer can distinguish a normal end-of-stream
    /// from a bare channel disconnection, which it reports as a panic rather than silently
    /// truncating output.
    Eof,
}

/// Read and decrypt the title on one thread, as `walk` and `view` say, and demux it there.
pub(crate) fn spawn<S: SectorSource + Send + 'static>(
    reader: S,
    walk: ExtentWalk,
    view: Option<ByteView>,
    ctx: &crate::ctx::Ctx,
    ts: Option<super::ts::TsDemuxer>,
    ps: Option<super::ps::PsDemuxer>,
) -> crate::error::Result<(PrefetchShell, Receiver<DemuxBatch>)> {
    let (out, rx) = DemuxOut::new(ctx, ts, ps);
    Ok((spawn_producer(reader, walk, view, &ctx.halt, out)?, rx))
}

/// Demuxes the producer's batches and sends the packets on.
pub(crate) struct DemuxOut {
    ts: Option<super::ts::TsDemuxer>,
    ps: Option<super::ps::PsDemuxer>,
    tx: Sender<DemuxBatch>,
    // The one read buffer, filled again once it is demuxed.
    buf: Vec<u8>,
    // Bytes fed so far: the source offset of the next batch's first byte, so every PES cut
    // from it carries its SourcePos.
    fed: u64,
    // Liveness heartbeat: a stuck upstream/downstream shows up as the beat going silent.
    // The total is unknown, so its position is `fed`.
    hb: crate::progress::Heartbeat,
    prof: Option<Profile>,
}

impl DemuxOut {
    pub(crate) fn new(
        ctx: &crate::ctx::Ctx,
        ts: Option<super::ts::TsDemuxer>,
        ps: Option<super::ps::PsDemuxer>,
    ) -> (Self, Receiver<DemuxBatch>) {
        let (tx, rx) = bounded(DEMUX_CHANNEL_DEPTH);
        let out = DemuxOut {
            ts,
            ps,
            tx,
            buf: Vec::new(),
            fed: 0,
            hb: crate::progress::Heartbeat::new("demux_feed"),
            prof: ctx.diag.profile.then(Profile::new),
        };
        (out, rx)
    }
}

impl BatchOut for DemuxOut {
    fn buffer(&mut self, _halt: &Halt) -> Option<Vec<u8>> {
        self.hb.tick(self.fed, 0);
        if let Some(p) = &mut self.prof {
            p.lap();
        }
        Some(std::mem::take(&mut self.buf))
    }

    fn batch(&mut self, halt: &Halt, buf: Vec<u8>) -> bool {
        if let Some(p) = &mut self.prof {
            let read = p.lap();
            p.read += read;
        }
        let packets = match (&mut self.ts, &mut self.ps) {
            (Some(d), _) => DemuxBatch::Ts(d.feed_at(self.fed, &buf)),
            (None, Some(d)) => DemuxBatch::Ps(d.feed_at(self.fed, &buf)),
            // A title with no stream.
            (None, None) => DemuxBatch::Ts(Vec::new()),
        };
        self.fed += buf.len() as u64;
        if let Some(p) = &mut self.prof {
            p.fed(buf.len());
        }
        self.buf = buf;
        // Always sent, even empty: the send is how an early consumer disconnect is detected, and
        // skipping it on mostly-null extents could hide that for a long time.
        send_or_stop(halt, &self.tx, packets)
    }

    fn end(mut self, halt: &Halt, end: std::io::Result<()>) {
        let sent = match end {
            // A Stop cut the input: its tail is not the title's end.
            _ if halt.is_cancelled() => false,
            Err(e) => send_or_stop(halt, &self.tx, DemuxBatch::Err(e)),
            // A panic in `flush` drops `tx`, which the consumer reads as an error, not clean EOF.
            Ok(()) => {
                let ts = self.ts.as_mut().map(|d| d.flush()).unwrap_or_default();
                let ps = self.ps.as_mut().map(|d| d.flush()).unwrap_or_default();
                (ts.is_empty() || send_or_stop(halt, &self.tx, DemuxBatch::Ts(ts)))
                    && (ps.is_empty() || send_or_stop(halt, &self.tx, DemuxBatch::Ps(ps)))
                    && send_or_stop(halt, &self.tx, DemuxBatch::Eof)
            }
        };
        // A Stop is `Halted`, never a clean EOF (LP11): a truncated title must not finalise as a
        // complete container. One slice only: the consumer may have stopped reading.
        if !sent && halt.is_cancelled() {
            let halted = DemuxBatch::Err(Error::Halted.into());
            let _ = Halt::new().send_timeout(&self.tx, halted, WAIT_SLICE);
        }
    }
}

// `ctx.diag.profile`: where the read thread's time goes, logged every 5 s.
struct Profile {
    since: Instant,
    mark: Instant,
    read: Duration,
    feed: Duration,
    bytes: u64,
}

impl Profile {
    fn new() -> Self {
        let now = Instant::now();
        Profile {
            since: now,
            mark: now,
            read: Duration::ZERO,
            feed: Duration::ZERO,
            bytes: 0,
        }
    }

    // The time since the last mark.
    fn lap(&mut self) -> Duration {
        let last = std::mem::replace(&mut self.mark, Instant::now());
        self.mark.duration_since(last)
    }

    fn fed(&mut self, bytes: usize) {
        let feed = self.lap();
        self.feed += feed;
        self.bytes += bytes as u64;
        let elapsed = self.mark.duration_since(self.since);
        if elapsed >= Duration::from_secs(5) {
            let el = elapsed.as_millis().max(1);
            tracing::debug!(
                target: "mux",
                "[demux] elapsed={}ms in={}MB/s read={}% feed={}%",
                el,
                u128::from(self.bytes) * 1000 / 1_000_000 / el,
                self.read.as_nanos() / 10_000 / el,
                self.feed.as_nanos() / 10_000 / el,
            );
            *self = Self::new();
        }
    }
}

#[cfg(test)]
#[path = "demux_thread_tests.rs"]
pub(crate) mod tests;
