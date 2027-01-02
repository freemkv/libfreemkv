/// Fill in default labels for any streams that don't have one.
/// Runs after BD-J label extraction — fills gaps with codec + channel descriptions.
/// This is the central place for all fallback label generation.
pub fn fill_defaults(titles: &mut [crate::disc::DiscTitle]) {
    use crate::disc::Stream;

    for title in titles.iter_mut() {
        for stream in &mut title.streams {
            match stream {
                Stream::Audio(a) if a.label.is_empty() => {
                    a.label = generate_audio_label(&a.codec, &a.channels, a.secondary);
                }
                Stream::Video(v) if v.label.is_empty() => {
                    // Unknown resolution: pass (0, 0) so the label omits the
                    // resolution token rather than tagging it a fabricated
                    // 1080p.
                    let px = v.resolution.pixels().unwrap_or((0, 0));
                    v.label = generate_video_label(
                        &v.codec,
                        px,
                        v.resolution.is_interlaced(),
                        &v.hdr,
                        v.secondary,
                    );
                }
                _ => {}
            }
        }
    }
}

// Generated labels come from finite codec × layout × resolution × HDR tables, so each
// distinct text is leaked once into this table and shared by every stream naming it.
fn static_label(text: String) -> std::borrow::Cow<'static, str> {
    use std::collections::HashSet;
    use std::sync::{LazyLock, Mutex};
    static TABLE: LazyLock<Mutex<HashSet<&'static str>>> = LazyLock::new(Default::default);
    if text.is_empty() {
        return std::borrow::Cow::Borrowed("");
    }
    let mut table = TABLE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(&known) = table.get(text.as_str()) {
        return std::borrow::Cow::Borrowed(known);
    }
    let leaked: &'static str = Box::leak(text.into_boxed_str());
    table.insert(leaked);
    std::borrow::Cow::Borrowed(leaked)
}

fn generate_video_label(
    codec: &crate::disc::Codec,
    pixels: (u32, u32),
    interlaced: bool,
    hdr: &crate::disc::HdrFormat,
    secondary: bool,
) -> std::borrow::Cow<'static, str> {
    static_label(video_label_text(codec, pixels, interlaced, hdr, secondary))
}

fn video_label_text(
    codec: &crate::disc::Codec,
    pixels: (u32, u32),
    interlaced: bool,
    hdr: &crate::disc::HdrFormat,
    secondary: bool,
) -> String {
    use crate::disc::HdrFormat;

    if secondary {
        // "Dolby Vision EL" is a brand identifier, not English prose, so the
        // library may emit it. Other "secondary video" wording is a CLI
        // concern — the library just leaves the label empty.
        return match hdr {
            HdrFormat::DolbyVision => "Dolby Vision EL".to_string(),
            _ => String::new(),
        };
    }

    let mut parts = Vec::new();

    // Codec
    parts.push(codec.name().to_string());

    // Resolution. Scan type (i/p) is honored for heights that can be
    // interlaced on disc (1080 and SD 576/480); 720/4K/8K are always
    // progressive.
    let (w, h) = pixels;
    let res = if w >= 7680 {
        "8K"
    } else if w >= 3840 {
        "4K"
    } else if w >= 1920 {
        if interlaced { "1080i" } else { "1080p" }
    } else if w >= 1280 {
        "720p"
    } else if h >= 576 {
        if interlaced { "576i" } else { "576p" }
    } else if h >= 480 {
        if interlaced { "480i" } else { "480p" }
    } else {
        ""
    };
    if !res.is_empty() {
        parts.push(res.into());
    }

    // HDR
    match hdr {
        HdrFormat::Sdr => {}
        _ => parts.push(hdr.name().to_string()),
    }

    parts.join(" ")
}

/// The friendly name of an audio track's codec and channels ("Dolby Digital 5.1", "DTS-HD
/// Master Audio 7.1"), as the library names a primary track whose disc gives no label of its own.
///
/// It is not told whether the track is secondary. A secondary [`Codec::DtsHdHr`] track is DTS
/// Express and is named so in [`AudioStream::label`](crate::disc::AudioStream::label); here it
/// gets the name of DTS-HD High Resolution.
pub fn audio_codec_label(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
) -> String {
    generate_audio_label(codec, channels, false).into_owned()
}

// The generated label, from the static label table: streams naming the same text share one
// copy. `secondary` only tells DTS Express (coding type 0xA2) from DTS-HD HR, whose codec it
// shares; that a track is secondary callers show from `AudioStream::secondary`.
pub(crate) fn generate_audio_label(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
    secondary: bool,
) -> std::borrow::Cow<'static, str> {
    static_label(generate_audio_label_inner(
        codec, channels, secondary, false,
    ))
}

// Atmos-aware variant of generate_audio_label: folds the object-audio marker into the codec
// brand (e.g. "Dolby TrueHD Atmos 7.1").
pub(crate) fn generate_audio_label_atmos(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
    secondary: bool,
) -> std::borrow::Cow<'static, str> {
    static_label(generate_audio_label_inner(codec, channels, secondary, true))
}

fn generate_audio_label_inner(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
    secondary: bool,
    atmos: bool,
) -> String {
    use crate::disc::{AudioChannels, Codec};

    // Full marketing names for disc audio codecs.
    // These are codec brand identifiers, not user-facing English prose.
    let base_name = match codec {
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
        _ => return String::new(),
    };

    // Atmos is an object-audio extension riding a lossless carrier (TrueHD or
    // DD+). Fold the marker into the brand name; "Atmos" is a label-layer
    // string, never asserted by the core parser.
    let codec_name = if atmos && matches!(codec, Codec::TrueHd | Codec::Ac3Plus) {
        std::borrow::Cow::Owned(format!("{base_name} Atmos"))
    } else {
        std::borrow::Cow::Borrowed(base_name)
    };

    // Channel layout
    let channel_str = match channels {
        AudioChannels::Mono => "1.0",
        AudioChannels::Stereo => "2.0",
        AudioChannels::Stereo21 => "2.1",
        AudioChannels::Surround30 => "3.0",
        AudioChannels::Surround31 => "3.1",
        AudioChannels::Quad => "4.0",
        AudioChannels::Surround41 => "4.1",
        AudioChannels::Surround50 => "5.0",
        AudioChannels::Surround51 => "5.1",
        AudioChannels::Surround60 => "6.0",
        AudioChannels::Surround61 => "6.1",
        AudioChannels::Surround70 => "7.0",
        AudioChannels::Surround71 => "7.1",
        AudioChannels::Unknown => "",
    };

    // The "(Secondary)" suffix is a CLI/UI concern — callers display it from
    // the AudioStream::secondary bool, not the library.
    if channel_str.is_empty() {
        codec_name.to_string()
    } else {
        format!("{} {}", codec_name, channel_str)
    }
}

#[cfg(test)]
#[path = "names_tests.rs"]
mod tests;
