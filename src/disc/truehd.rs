//! Corrects a TrueHD track's channels, sample rate and label from its own stream bytes.

use super::{AudioChannels, AudioStream, SampleRate};
#[cfg(test)]
use super::{Codec, DiscTitle, Stream};
#[cfg(test)]
use crate::consts::SECTOR_BYTES;
#[cfg(test)]
use crate::sector::SectorSource;

// Test-only: corrects a title's TrueHD channels/sample-rate/Atmos by probing the first decrypted
// major sync. The production path is `correct_truehd_stream`, driven from mux/driver.rs.
#[cfg(test)]
pub(crate) fn correct_truehd_channels(reader: &mut dyn SectorSource, title: &mut DiscTitle) {
    let pids: Vec<u16> = title
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Audio(a) if matches!(a.codec, Codec::TrueHd) => Some(a.pid),
            _ => None,
        })
        .collect();
    if pids.is_empty() {
        return;
    }
    let Some(ext) = title.extents.first() else {
        return;
    };
    // Bounded probe: up to 8 MiB from the start of the title — enough for the
    // first interleaved TrueHD major sync of each stream.
    const PROBE_SECTORS: u32 = 4096;
    let n = ext.sector_count.min(PROBE_SECTORS) as u16;
    if n == 0 {
        return;
    }
    let mut buf = vec![0u8; n as usize * SECTOR_BYTES];
    // Anchor the AACS unit-alignment gate to the title's start before probing;
    // otherwise DecryptingSectorSource's absolute `start_lba % 3` gate trips
    // DecryptFailed and TrueHD channels never get corrected. No-op for CSS/unencrypted.
    reader.set_unit_base(ext.start_lba);
    if reader
        .read_sectors(ext.start_lba, n, &mut buf, true)
        .is_err()
    {
        return;
    }

    let mut demux = crate::mux::ts::TsDemuxer::new(&pids);
    let mut payloads: std::collections::HashMap<u16, Vec<u8>> = std::collections::HashMap::new();
    for pes in demux.feed(&buf).into_iter().chain(demux.flush()) {
        payloads
            .entry(pes.pid)
            .or_default()
            .extend_from_slice(&pes.data);
    }

    for s in title.streams.iter_mut() {
        let Stream::Audio(a) = s else { continue };
        if !matches!(a.codec, Codec::TrueHd) {
            continue;
        }
        let Some(payload) = payloads.get(&a.pid) else {
            continue;
        };
        correct_truehd_stream(a, payload);
    }
}

/// Correct one TrueHD track from its stream bytes (the playlist understates 7.1/Atmos as
/// 5.1): channels, sample rate and label from the first major sync in `payload`. Returns
/// `false` when `payload` holds no major sync yet.
pub(crate) fn correct_truehd_stream(a: &mut AudioStream, payload: &[u8]) -> bool {
    use crate::mux::codec::truehd::{
        truehd_channels, truehd_lfe, truehd_sample_rate_hz, truehd_sync_info_from_stream,
    };
    // One major-sync read yields channels, sample rate and the Atmos signal.
    let Some(info) = truehd_sync_info_from_stream(payload) else {
        return false;
    };

    // Whether the label is still the plain descriptor (no richer editorial
    // label). Captured against the CURRENT channels before any correction so
    // a label promotion only happens when nothing editorial is present.
    let was_basic =
        a.label == crate::labels::generate_audio_label(&a.codec, &a.channels, a.secondary);

    // (1) Channels — only when the major sync resolves a different layout.
    if let Some(count) = truehd_channels(info.format_info) {
        let lfe = truehd_lfe(info.format_info);
        let new_ch = match AudioChannels::from_layout(count.saturating_sub(lfe), lfe) {
            AudioChannels::Unknown => AudioChannels::from_count(count),
            named => named,
        };
        if new_ch != AudioChannels::Unknown && new_ch != a.channels {
            a.channels = new_ch;
        }
    }

    // (2) Sample rate — whitelisted rates only; an unknown nibble or a rate
    // that maps to no enum variant leaves the container value untouched
    // (never write a wrong SamplingFrequency).
    if let Some(hz) = truehd_sample_rate_hz(info.format_info) {
        let new_sr = SampleRate::from_hz(hz);
        if new_sr != SampleRate::Unknown && new_sr != a.sample_rate {
            a.sample_rate = new_sr;
        }
    }

    // (3) Label — refresh to the corrected channels; promote to the Atmos
    // form only when the stream carried the basic descriptor (no editorial
    // Atmos already) AND a 4th substream was positively detected.
    if was_basic {
        a.label = if info.is_atmos == Some(true) {
            crate::labels::generate_audio_label_atmos(&a.codec, &a.channels, a.secondary)
        } else {
            crate::labels::generate_audio_label(&a.codec, &a.channels, a.secondary)
        };
    }
    true
}
