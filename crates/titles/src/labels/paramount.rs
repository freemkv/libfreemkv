//! Paramount: `playlists.xml`, with the whole stream list of each playlist in XML attributes.
//!
//! No specification covers the files of `/BDMV/JAR/`; what each field means was found by
//! measuring real discs.
//!
//! ```xml
//! <playlist name="Feature" id="00222"
//!   aud="eng,deu,spa,spa,fra"
//!   sub="eng,eng,zho,ces,dan"
//!   forced_sub="0,0,0,1,3"
//!   aud_com1_idx="10"
//!   sub_com1_idx="23,24,25" />
//! ```

use super::{
    LabelPurpose, LabelQualifier, MIN_FEATURE_SECS, ParseResult, StreamLabel, StreamLabelType,
    element_hint, xml,
};
use std::collections::HashSet;
use udf::{SectorRead, UdfFs};

pub fn detect(_reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "playlists.xml")
}

pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    let data = super::read_jar_file(reader, udf, "playlists.xml")?;
    let text = String::from_utf8_lossy(&data);
    let feature = find_feature_playlist(&text)?;
    super::feature_result(udf, feature, labels_from_feature(feature))
}

// Whether a `forced_sub` cell names a track of forced narrative alone. `1` marks a full track
// that also holds forced segments, and any other value is not known: neither is a forced track.
fn is_forced_track(cell: &str) -> bool {
    matches!(cell.trim(), "2" | "3")
}

// The stream labels of one `<playlist .../>` element.
fn labels_from_feature(feature: &str) -> Vec<StreamLabel> {
    let list = |name| xml::attr(feature, name).unwrap_or_default();
    let mut labels = Vec::new();
    for (stream_type, languages, commentary, forced) in [
        (StreamLabelType::Audio, "aud", "aud_com1_idx", None),
        (
            StreamLabelType::Subtitle,
            "sub",
            "sub_com1_idx",
            Some("forced_sub"),
        ),
    ] {
        // 0-based cells of the language list. A set: the disc can name very many.
        let commentary: HashSet<u16> = list(commentary)
            .split(',')
            .filter_map(|i| i.trim().parse().ok())
            .collect();
        let forced = forced.map(list).unwrap_or_default();
        let mut forced = forced.split(',').map(is_forced_track);

        // The list is the STN list: a cell's position is its slot, also behind an empty cell.
        for (slot, language) in (1..=u16::MAX).zip(list(languages).split(',')) {
            let is_forced = forced.next() == Some(true);
            let language = language.trim();
            if language.is_empty() {
                continue;
            }
            let mut label = StreamLabel::slot(stream_type, slot, language);
            if commentary.contains(&(slot - 1)) {
                label.purpose = LabelPurpose::Commentary;
            }
            if is_forced {
                label.qualifier = LabelQualifier::Forced;
            }
            labels.push(label);
        }
    }
    labels
}

/// The feature playlist a `playlists.xml` document names.
pub(crate) fn feature_hint(text: &str) -> Option<super::FeaturePlaylistHint> {
    element_hint(find_feature_playlist(text)?)
}

// Whether a playlist name has the WORD "feature" (`_Feature`, `MainFeature`) and no
// extras word (`Feature_Trailer`, `FeatureCommentary`); `Featurette` is not "feature".
fn names_feature(name: &str) -> bool {
    const EXTRAS: &[&str] = &[
        "trailer",
        "trailers",
        "teaser",
        "commentary",
        "bonus",
        "featurette",
        "promo",
        "preview",
        "previews",
        "extra",
        "extras",
        "making",
        "deleted",
        "scenes",
        "behind",
        "interview",
        "recap",
        "sneak",
    ];
    let (mut feature, mut extra) = (false, false);
    for w in super::name_words(name) {
        feature |= w.eq_ignore_ascii_case("feature");
        extra |= EXTRAS.iter().any(|x| w.eq_ignore_ascii_case(x));
    }
    feature && !extra
}

/// The `<playlist>` element of the feature, by the first of these that one meets:
///   1. named exactly `Feature`: the longest, then the one with the most audio. It may list no
///      audio: its id is still the feature's;
///   2. a name with the word "feature" and some audio: the longest, then the most audio;
///   3. some audio: the most, then the longest.
///
/// A full tie keeps the first. One that states less than a minute is a decoy
/// (`_Start_Angle`), never the feature.
fn find_feature_playlist(text: &str) -> Option<&str> {
    // Per tier, the best element so far and its rank.
    let mut best: [Option<((u64, u64), &str)>; 3] = [None; 3];
    for element in xml::elements(text, "playlist") {
        let keys = ["duration", "durs", "dur", "runtime", "length", "len"];
        // A stated duration is never 0, so 0 ranks an unstated one below each of them.
        let secs = super::stated_duration_secs(element, &keys).unwrap_or(0);
        if (1..MIN_FEATURE_SECS).contains(&secs) {
            continue;
        }
        let languages = xml::attr(element, "aud").unwrap_or_default();
        let audio = languages.split(',').filter(|l| !l.trim().is_empty());
        let audio = audio.count() as u64;
        let name = xml::attr(element, "name").unwrap_or_default();
        let tiers = [
            (name.eq_ignore_ascii_case("Feature"), (secs, audio)),
            (audio > 0 && names_feature(&name), (secs, audio)),
            (audio > 0, (audio, secs)),
        ];
        for (best, (eligible, rank)) in best.iter_mut().zip(tiers) {
            if eligible && best.is_none_or(|(top, _)| rank > top) {
                *best = Some((rank, element));
            }
        }
    }
    best.into_iter()
        .flatten()
        .next()
        .map(|(_, element)| element)
}

#[cfg(test)]
#[path = "paramount_tests.rs"]
mod tests;
