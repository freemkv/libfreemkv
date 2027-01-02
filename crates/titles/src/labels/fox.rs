//! Fox: a loose `/BDMV/JAR/<id>/dcx.xml`, which lists the playlists; the one named `feature`
//! states the language, purpose and forced/SDH state of each stream.
//!
//! No specification covers the file; what each field means was read off real discs.
//!
//! ```xml
//! <dcx>
//!   <disc>
//!     <playlist id="00001" lang="eng" name="topmenu"/>
//!     <playlist id="00800" lang="eng" name="feature" vers="1" durs="7628">
//!       <audio id="01" lang="eng" type="feature"/>
//!       <audio id="02" lang="eng" type="rnib"/>
//!       <audio id="03" lang="spa" dial="lat" type="feature"/>
//!       <subtitle id="01" lang="eng" type="feature" form="sdh"/>
//!       <subtitle id="02" lang="spa" dial="lat" type="embed"/>
//!       <subtitle id="11" lang="eng" type="text"/>
//!       <properties> ...chapter marks... </properties>
//!     </playlist>
//!   </disc>
//! </dcx>
//! ```

use super::mpls_universal::normalize_language;
use super::{
    LabelPurpose, LabelQualifier, MIN_FEATURE_SECS, ParseResult, StreamLabel, StreamLabelType,
    element_hint, xml,
};
use udf::{SectorRead, UdfFs};

/// A loose `dcx.xml`, or a jar with `com/foxbd/` classes: newer discs carry the same data in
/// their bytecode, which [`parse`] does not read.
pub fn detect(reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "dcx.xml")
        || super::jar::any_jar_has_prefix(reader, udf, super::jar::FOX_PREFIX)
}

// A stream's `dial` (regional dialect) is not read, so two tracks of one language can look alike.
pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    let data = super::read_jar_file(reader, udf, "dcx.xml")?;
    let text = String::from_utf8_lossy(&data);
    let feature = select_feature_playlist(&text)?;
    super::feature_result(udf, feature, labels_from_feature(feature))
}

/// The feature playlist a `dcx.xml` document names.
pub(crate) fn feature_hint(text: &str) -> Option<super::FeaturePlaylistHint> {
    element_hint(select_feature_playlist(text)?)
}

#[cfg(test)]
pub(crate) fn labels_from_dcx(text: &str) -> Vec<StreamLabel> {
    select_feature_playlist(text)
        .map(labels_from_feature)
        .unwrap_or_default()
}

// Most labels of one type: the file is untrusted.
const MAX_LABELS_PER_TYPE: usize = 512;

// The stream labels of one `<playlist name="feature">` element.
fn labels_from_feature(feature: &str) -> Vec<StreamLabel> {
    let of_type = |stream_type: StreamLabelType, tag| {
        let labels = xml::elements(feature, tag).filter_map(move |el| {
            let stream_number = stream_number(&xml::attr(el, "id")?)?;
            let language = normalize_language(&xml::attr(el, "lang")?);
            let word = |name| {
                let value = xml::attr(el, name).unwrap_or_default();
                value.to_ascii_lowercase()
            };
            let mut label = StreamLabel::slot(stream_type, stream_number, language);
            match stream_type {
                StreamLabelType::Audio => label.purpose = audio_purpose(&word("type")),
                StreamLabelType::Subtitle => {
                    label.qualifier = subtitle_qualifier(&word("type"), &word("form"));
                }
            }
            Some(label)
        });
        labels.take(MAX_LABELS_PER_TYPE)
    };
    of_type(StreamLabelType::Audio, "audio")
        .chain(of_type(StreamLabelType::Subtitle, "subtitle"))
        .collect()
}

// The `<playlist name="feature">` with the most streams, then the longest `durs` (seconds); a
// full tie keeps the first. One that states less than a minute is a decoy.
fn select_feature_playlist(text: &str) -> Option<&str> {
    let mut best: Option<(&str, (usize, u64))> = None;
    for element in xml::elements(text, "playlist") {
        let name = xml::attr(element, "name").unwrap_or_default();
        // A stated duration is never 0, so 0 stands for an unstated one.
        let secs = super::stated_duration_secs(element, &["durs"]).unwrap_or(0);
        if !name.eq_ignore_ascii_case("feature") || (1..MIN_FEATURE_SECS).contains(&secs) {
            continue;
        }
        let count = |tag| xml::elements(element, tag).count();
        // One without streams still names the feature.
        let rank = (count("audio") + count("subtitle"), secs);
        if best.is_none_or(|(_, top)| rank > top) {
            best = Some((element, rank));
        }
    }
    best.map(|(element, _)| element)
}

// The STN slot a stream's `id` names: its digits. Slots start at 1.
fn stream_number(id: &str) -> Option<u16> {
    super::digits(id).parse::<u16>().ok().filter(|&n| n != 0)
}

// `rnib` is audio description.
fn audio_purpose(ty: &str) -> LabelPurpose {
    if ty == "rnib" {
        LabelPurpose::Descriptive
    } else if ty.contains("comment") {
        LabelPurpose::Commentary
    } else {
        LabelPurpose::Normal
    }
}

// `embed` is a forced track; `feature` and `text` are full ones.
fn subtitle_qualifier(ty: &str, form: &str) -> LabelQualifier {
    if form == "sdh" {
        LabelQualifier::Sdh
    } else if ty == "embed" {
        LabelQualifier::Forced
    } else {
        LabelQualifier::None
    }
}

#[cfg(test)]
#[path = "fox_tests.rs"]
mod tests;
