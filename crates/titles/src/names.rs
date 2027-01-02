//! The names of streams whose disc gives none: codec, channels and picture.

use crate::{AudioChannels, Codec, DiscTitle, HdrFormat, Resolution, Stream, VideoStream};
use std::borrow::Cow;

/// Names every stream without a label by its codec and its channels or picture. A label the disc
/// gave stays.
pub fn fill_defaults(titles: &mut [DiscTitle]) {
    for stream in titles.iter_mut().flat_map(|t| &mut t.streams) {
        match stream {
            Stream::Audio(a) if a.label.is_empty() => {
                a.label = generate_audio_label(&a.codec, &a.channels, a.secondary);
            }
            Stream::Video(v) if v.label.is_empty() => v.label = video_label(v),
            _ => {}
        }
    }
}

// Generated labels come from finite codec × layout × resolution × HDR tables, so each
// distinct text is leaked once into this table and shared by every stream naming it.
fn static_label(text: String) -> Cow<'static, str> {
    use std::collections::HashSet;
    use std::sync::{LazyLock, Mutex};
    static TABLE: LazyLock<Mutex<HashSet<&'static str>>> = LazyLock::new(Default::default);
    let mut table = TABLE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(&known) = table.get(text.as_str()) {
        return Cow::Borrowed(known);
    }
    let leaked: &'static str = Box::leak(text.into_boxed_str());
    table.insert(leaked);
    Cow::Borrowed(leaked)
}

fn video_label(v: &VideoStream) -> Cow<'static, str> {
    if v.secondary {
        // A brand, not English prose. Any other secondary video is for the caller to name.
        let enhancement = v.hdr == HdrFormat::DolbyVision;
        return Cow::Borrowed(if enhancement { "Dolby Vision EL" } else { "" });
    }
    let mut label = v.codec.name().to_string();
    let resolution = match v.resolution {
        Resolution::R4320p => "8K",
        Resolution::R2160p => "4K",
        Resolution::Unknown => "",
        r => r.texts()[0],
    };
    let hdr = match v.hdr {
        HdrFormat::Sdr => "",
        hdr => hdr.name(),
    };
    for part in [resolution, hdr].into_iter().filter(|p| !p.is_empty()) {
        label.push(' ');
        label.push_str(part);
    }
    static_label(label)
}

/// The friendly name of an audio track's codec and channels ("Dolby Digital 5.1", "DTS-HD
/// Master Audio 7.1"), as the library names a primary track whose disc gives no label of its own.
///
/// It is not told whether the track is secondary. A secondary [`Codec::DtsHdHr`] track is DTS
/// Express and is named so in [`AudioStream::label`](crate::AudioStream::label); here it
/// gets the name of DTS-HD High Resolution.
pub fn audio_codec_label(codec: &Codec, channels: &AudioChannels) -> String {
    generate_audio_label(codec, channels, false).into_owned()
}

/// The label of an audio track, shared by all that have the same. `secondary` only tells DTS
/// Express from DTS-HD High Resolution, whose codec it shares: that a track is secondary callers
/// show themselves.
pub fn generate_audio_label(
    codec: &Codec,
    channels: &AudioChannels,
    secondary: bool,
) -> Cow<'static, str> {
    audio_label(codec, channels, secondary, false)
}

/// [`generate_audio_label`] of a track with Atmos objects: "Dolby TrueHD Atmos 7.1".
pub fn generate_audio_label_atmos(
    codec: &Codec,
    channels: &AudioChannels,
    secondary: bool,
) -> Cow<'static, str> {
    // Only these two carry Atmos.
    let atmos = matches!(codec, Codec::TrueHd | Codec::Ac3Plus);
    audio_label(codec, channels, secondary, atmos)
}

fn audio_label(
    codec: &Codec,
    channels: &AudioChannels,
    secondary: bool,
    atmos: bool,
) -> Cow<'static, str> {
    let brand = match codec {
        Codec::TrueHd => "Dolby TrueHD",
        Codec::Ac3 => "Dolby Digital",
        Codec::Ac3Plus => "Dolby Digital Plus",
        Codec::DtsHdMa => "DTS-HD Master Audio",
        Codec::DtsHdHr if secondary => "DTS Express",
        Codec::DtsHdHr => "DTS-HD High Resolution",
        Codec::Dts => "DTS",
        Codec::Lpcm => "LPCM",
        Codec::Aac => "AAC",
        Codec::Mp2 => "MPEG Audio",
        Codec::Mp3 => "MP3",
        Codec::Flac => "FLAC",
        Codec::Opus => "Opus",
        _ => return Cow::Borrowed(""),
    };
    let atmos = if atmos { " Atmos" } else { "" };
    static_label(match channels.layout() {
        (0, _) => format!("{brand}{atmos}"),
        (full, lfe) => format!("{brand}{atmos} {full}.{lfe}"),
    })
}

#[cfg(test)]
#[path = "names_tests.rs"]
mod tests;
