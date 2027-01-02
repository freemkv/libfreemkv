use super::*;
use crate::test_util::{
    audio_stream,
    bluray::{build_mpls_items, mpls, play_item, stn_entry},
    clip, subtitle_stream, video_stream,
};
use crate::{AudioStream, SubtitleStream, fill_defaults};
use AudioChannels::{Stereo, Surround51, Surround71};
use LabelQualifier::{Forced, Sdh};

const FEATURE: f64 = 7200.0;

// For titles whose playlists nobody kept.
fn apply_labels(labels: &[StreamLabel], titles: &mut [DiscTitle]) {
    super::apply_labels(labels, titles, &Playlists::default());
}

fn audio(pid: u16, codec: Codec, channels: AudioChannels, language: &str) -> Stream {
    Stream::Audio(AudioStream {
        channels,
        language: language.into(),
        ..audio_stream(pid, codec)
    })
}

fn subtitle(pid: u16, language: &str) -> Stream {
    Stream::Subtitle(SubtitleStream {
        language: language.into(),
        ..subtitle_stream(pid, Codec::Pgs)
    })
}

// Subtitles in these languages, on PIDs from 0x1200.
fn subtitles(languages: &[&str]) -> Vec<Stream> {
    (0x1200..)
        .zip(languages)
        .map(|(pid, language)| subtitle(pid, language))
        .collect()
}

// A title of `secs` seconds that plays `clips`.
fn title(playlist: &str, clips: &[&str], secs: f64, streams: Vec<Stream>) -> DiscTitle {
    let clips = clips.iter().map(|id| crate::Clip {
        duration_secs: 3600.0,
        ..clip(id, 0, 0)
    });
    DiscTitle {
        playlist: playlist.into(),
        duration_secs: secs,
        clips: clips.collect(),
        streams,
        ..DiscTitle::empty()
    }
}

// A title that does not say what it plays, with `labels` applied.
fn applied(labels: &[StreamLabel], streams: Vec<Stream>) -> DiscTitle {
    let mut title = title("00800.mpls", &[], FEATURE, streams);
    apply_labels(labels, std::slice::from_mut(&mut title));
    title
}

fn audio_labels(title: &DiscTitle) -> Vec<&str> {
    title.audio_streams().map(|a| &*a.label).collect()
}

fn purposes(title: &DiscTitle) -> Vec<LabelPurpose> {
    title.audio_streams().map(|a| a.purpose).collect()
}

// The qualifier of every subtitle; only a forced one has the flag.
fn qualifiers(title: &DiscTitle) -> Vec<LabelQualifier> {
    let subtitles = title.streams.iter().filter_map(|s| match s {
        Stream::Subtitle(s) => Some(s),
        _ => None,
    });
    subtitles
        .inspect(|s| assert_eq!(s.forced, s.qualifier == Forced))
        .map(|s| s.qualifier)
        .collect()
}

pub(super) fn sub_label(slot: u16, lang: &str, qualifier: LabelQualifier) -> StreamLabel {
    StreamLabel {
        qualifier,
        ..StreamLabel::slot(StreamLabelType::Subtitle, slot, lang)
    }
}

pub(super) fn audio_label(slot: u16, lang: &str, codec_hint: &str, variant: &str) -> StreamLabel {
    StreamLabel {
        codec_hint: codec_hint.into(),
        variant: variant.into(),
        ..StreamLabel::slot(StreamLabelType::Audio, slot, lang)
    }
}

// `label` as the playlist floor gives it: it names its stream.
pub(super) fn named(label: StreamLabel, clip: &str, pid: u16) -> StreamLabel {
    let clip_id = clip.to_string();
    StreamLabel {
        stream_id: Some(StreamId { clip_id, pid }),
        ..label
    }
}

// The floor's subtitle labels of each clip, on PIDs from 0x1200.
fn subtitle_floor(clips: &[&str], languages: &[&str]) -> Vec<StreamLabel> {
    let mut labels = Vec::new();
    for clip in clips {
        for (slot, language) in (1..).zip(languages) {
            let label = sub_label(slot, language, LabelQualifier::None);
            labels.push(named(label, clip, 0x1200 + slot - 1));
        }
    }
    labels
}

// A crafted playlist name is logged with its control bytes escaped: they could clear the line of
// a terminal and repaint it.
#[test]
fn a_disc_derived_playlist_name_is_escaped_in_the_log_not_written_verbatim() {
    let evil = "\u{1b}[2K\u{1b}[31mFMKV-PROBE\u{7}\u{1b}[0m.mpls";
    let labels = [(1, "eng"), (2, "spa"), (3, "fra")]
        .map(|(slot, lang)| sub_label(slot, lang, LabelQualifier::None));
    let streams = subtitles(&["eng", "spa", "fra"]);
    let mut titles = [title(evil, &["00294"], FEATURE, streams)];
    let ((), events) = crate::testlog::capture(|| apply_labels(&labels, &mut titles));
    let logged: Vec<&str> = events
        .iter()
        .filter(|e| e.target.starts_with("titles::labels"))
        .filter_map(|e| e.field("playlist"))
        .collect();
    assert!(!logged.is_empty(), "no anchoring event: {events:?}");
    for name in logged {
        assert!(name.contains("FMKV-PROBE"), "{name:?}");
        assert!(!name.contains(['\u{1b}', '\u{7}']), "{name:?}");
    }
}

/// A DVD MPEG-2 extension track is not a listed stream: it takes no vendor slot and keeps
/// its marker label, so slot 2 names the next real audio track.
#[test]
fn apply_skips_mp2_extension_tracks() {
    let extension = Stream::Audio(AudioStream {
        channels: AudioChannels::Unknown,
        label: crate::MP2_EXTENSION_LABEL.into(),
        ..audio_stream(0x00D0, Codec::Mp2)
    });
    let track = |pid| audio(pid, Codec::Mp2, Stereo, "eng");
    let title = applied(
        &[audio_label(2, "eng", "", "Commentary mix")],
        vec![track(0x00C0), extension, track(0x00C1)],
    );
    let got = audio_labels(&title);
    assert_eq!(got[..2], ["", crate::MP2_EXTENSION_LABEL]);
    assert!(got[2].contains("Commentary mix"), "{got:?}");
}

// A hint stays when it fits the stream's codec and says more than it (Atmos, DTS:X); otherwise
// the stream's own name is given, so that all tracks read alike.
#[test]
fn an_audio_label_names_the_codec_the_stream_has() {
    for (codec, channels, hint, variant, want) in [
        (Codec::TrueHd, Surround51, "Dolby Atmos", "", "Dolby Atmos"),
        (Codec::Ac3Plus, Surround51, "Dolby Atmos", "", "Dolby Atmos"),
        (Codec::DtsHdMa, Surround71, "DTS:X", "", "DTS:X"),
        (
            Codec::TrueHd,
            Surround51,
            "Dolby Atmos",
            "Brazilian",
            "(Brazilian) Dolby Atmos",
        ),
        // Plain names of the right codec.
        (
            Codec::Ac3Plus,
            Surround51,
            "AC-3+ 5.1",
            "",
            "Dolby Digital Plus 5.1",
        ),
        (Codec::Ac3, Stereo, "Dolby Digital", "", "Dolby Digital 2.0"),
        // Names of another codec: a label bound to the wrong stream.
        (
            Codec::TrueHd,
            Surround71,
            "AC-3 2.0",
            "",
            "Dolby TrueHD 7.1",
        ),
        (
            Codec::TrueHd,
            Surround51,
            "AC-3 5.1",
            "",
            "Dolby TrueHD 5.1",
        ),
        (
            Codec::Ac3Plus,
            Surround51,
            "TrueHD 5.1",
            "",
            "Dolby Digital Plus 5.1",
        ),
        (Codec::Dts, Surround51, "dtsx", "", "DTS 5.1"),
        // Beside a variant, the channels of TrueHD and LPCM are left out: they are corrected
        // later, and this text is not.
        (
            Codec::Ac3,
            Surround51,
            "",
            "Canadian",
            "(Canadian) Dolby Digital 5.1",
        ),
        (
            Codec::TrueHd,
            Surround51,
            "",
            "Canadian",
            "(Canadian) Dolby TrueHD",
        ),
        (
            Codec::TrueHd,
            Surround51,
            "TrueHD",
            "US",
            "(US) Dolby TrueHD",
        ),
        (Codec::TrueHd, Surround51, "AC-3", "US", "(US) Dolby TrueHD"),
        (Codec::Lpcm, Surround51, "LPCM", "US", "(US) LPCM"),
        (
            Codec::Ac3,
            Surround51,
            "Dolby Digital",
            "US",
            "(US) Dolby Digital 5.1",
        ),
    ] {
        let labels = [audio_label(1, "eng", hint, variant)];
        let title = applied(&labels, vec![audio(0x1100, codec, channels, "eng")]);
        assert_eq!(audio_labels(&title), [want], "{hint:?} on {codec:?}");
    }
}

#[test]
fn a_secondary_dts_express_track_keeps_its_name() {
    for (secondary, want) in [
        (true, "DTS Express 2.0"),
        (false, "DTS-HD High Resolution 2.0"),
    ] {
        for hint in [Some("DTS Express"), Some("DTS-HD Secondary 2.0"), None] {
            let stream = Stream::Audio(AudioStream {
                secondary,
                ..audio_stream(0x1A00, Codec::DtsHdHr)
            });
            let labels: Vec<_> = hint
                .map(|h| audio_label(1, "eng", h, ""))
                .into_iter()
                .collect();
            let mut title = applied(&labels, vec![stream]);
            if hint.is_some() {
                assert_eq!(audio_labels(&title), [want], "{hint:?}");
            }
            fill_defaults(std::slice::from_mut(&mut title));
            assert_eq!(audio_labels(&title), [want], "{hint:?}, defaults filled");
        }
    }
}

// A purpose is a field and never text; the name a parser read stands in when there is none.
#[test]
fn a_purpose_or_else_the_name_reaches_the_audio_track() {
    use LabelPurpose::{Commentary, Descriptive, Normal};
    let none = LabelQualifier::None;
    for (name, purpose, qualifier, want) in [
        ("", Commentary, none, ("", Commentary)),
        ("Commentary by Director", Commentary, none, ("", Commentary)),
        ("Director's Cut", Normal, none, ("Director's Cut", Normal)),
        (
            "",
            Normal,
            LabelQualifier::DescriptiveService,
            ("", Descriptive),
        ),
    ] {
        let label = StreamLabel {
            name: name.into(),
            purpose,
            qualifier,
            ..audio_label(1, "eng", "", "")
        };
        let title = applied(&[label], vec![audio(0x1100, Codec::Ac3, Stereo, "eng")]);
        assert_eq!((audio_labels(&title)[0], purposes(&title)[0]), want);
    }
}

// Audio and subtitle streams have a count of their own: audio 2 is not the second stream.
#[test]
fn apply_indexes_streams_by_type_separately() {
    let labels = [
        audio_label(1, "eng", "Dolby Atmos", ""),
        audio_label(2, "fra", "Dolby Digital", ""),
        sub_label(1, "eng", Sdh),
    ];
    let title = applied(
        &labels,
        vec![
            audio(0x1100, Codec::TrueHd, Surround51, "eng"),
            subtitle(0x1200, "eng"),
            audio(0x1101, Codec::Ac3, Stereo, "fra"),
        ],
    );
    assert_eq!(audio_labels(&title), ["Dolby Atmos", "Dolby Digital 2.0"]);
    assert_eq!(qualifiers(&title), [Sdh]);
}

#[test]
fn apply_ignores_labels_for_nonexistent_streams() {
    for labels in [vec![], vec![audio_label(99, "fra", "Dolby Digital", "")]] {
        let title = applied(
            &labels,
            vec![audio(0x1100, Codec::TrueHd, Surround51, "eng")],
        );
        assert_eq!(audio_labels(&title), [""]);
    }
}

// By the bare slot number a subtitle label binds only when it and the stream state the same
// language, an audio label when they do not contradict: unlabelled beats mislabelled.
#[test]
fn ordinal_binding_drops_a_label_the_stream_language_does_not_confirm() {
    let none = LabelQualifier::None;
    let labels = [sub_label(1, "eng", none), sub_label(2, "fra", Forced)];
    let title = applied(&labels, subtitles(&["eng", "spa"]));
    assert_eq!(qualifiers(&title), [none, none]);
    for (language, want) in [("eng", Forced), ("", none)] {
        let title = applied(&[sub_label(1, "eng", Forced)], subtitles(&[language]));
        assert_eq!(qualifiers(&title), [want], "{language:?}");
    }

    let mut labels = [audio_label(1, "eng", "", ""), audio_label(2, "fra", "", "")];
    labels[1].purpose = LabelPurpose::Commentary;
    let title = applied(
        &labels,
        vec![
            audio(0x1100, Codec::TrueHd, Surround51, "eng"),
            audio(0x1101, Codec::Ac3, Stereo, "spa"),
        ],
    );
    assert_eq!(purposes(&title), [LabelPurpose::Normal; 2]);
}

// A hint may name its codec in many ways, and each stream takes only its own family's.
#[test]
fn a_codec_hint_is_consistent_with_its_own_codec_family() {
    use Codec::{Ac3, Ac3Plus, Dts, DtsHdHr, DtsHdMa, Lpcm, TrueHd};
    let table: [(&str, &[Codec], &[Codec]); 26] = [
        ("True HD 7.1", &[TrueHd], &[Ac3]),
        ("Dolby Digital", &[Ac3], &[Ac3Plus, Dts, Lpcm]),
        ("AC-3 5.1", &[Ac3], &[TrueHd]),
        ("Dolby Digital Plus", &[Ac3Plus], &[Ac3]),
        ("E-AC-3", &[Ac3Plus], &[]),
        ("EAC3 5.1", &[Ac3Plus], &[Ac3]),
        ("AC3+ 5.1", &[Ac3Plus], &[Ac3]),
        ("DD+", &[Ac3Plus], &[]),
        ("Écoute dd+", &[Ac3Plus], &[Ac3]),
        ("DTS", &[Dts], &[DtsHdMa, DtsHdHr]),
        ("DTS-HD MA", &[DtsHdMa], &[]),
        ("Master Audio", &[DtsHdMa], &[DtsHdHr, Ac3]),
        ("DTS-HD HR", &[DtsHdHr], &[]),
        ("High Resolution", &[DtsHdHr], &[DtsHdMa]),
        ("LPCM 7.1", &[Lpcm], &[]),
        ("LPCM", &[], &[TrueHd, Ac3]),
        ("PCM", &[Lpcm], &[Ac3]),
        // Object audio fits the codecs that carry it, unless the hint names the other carrier.
        ("Atmos", &[TrueHd, Ac3Plus], &[DtsHdMa, Dts]),
        ("LPCM Atmos", &[TrueHd], &[]),
        ("Dolby Digital Plus Atmos", &[Ac3Plus], &[TrueHd]),
        ("Dolby TrueHD Atmos", &[TrueHd], &[Ac3Plus]),
        ("DTS:X", &[DtsHdMa], &[Dts, TrueHd, Ac3Plus]),
        ("DTS-X 7.1", &[DtsHdHr], &[]),
        ("dtsx", &[DtsHdMa], &[]),
        // No codec named, no contradiction.
        ("", &[TrueHd, Ac3, Lpcm], &[]),
        ("Commentary", &[TrueHd, Ac3, Dts], &[]),
    ];
    for (hint, fits, contradicts) in table {
        for codec in fits {
            assert!(codec_hint_consistent(hint, codec), "{hint:?} on {codec:?}");
        }
        for codec in contradicts {
            assert!(!codec_hint_consistent(hint, codec), "{hint:?} on {codec:?}");
        }
    }
}

// The slot index answers as a scan of the list does: the first vendor label of a slot counts,
// one that names its own stream never does, and the top slot is per type.
#[test]
fn the_vendor_slot_index_answers_as_a_scan_of_the_list() {
    let labels = [
        named(sub_label(9, "fra", LabelQualifier::None), "00002", 0x1200),
        named(sub_label(2, "fra", LabelQualifier::None), "00002", 0x1201),
        sub_label(2, "eng", Sdh),
        sub_label(2, "deu", LabelQualifier::None),
        audio_label(5, "eng", "", ""),
        sub_label(3, "spa", LabelQualifier::None),
    ];
    let vendor = VendorSlots::of(&labels);
    let (audio, sub) = (StreamLabelType::Audio, StreamLabelType::Subtitle);
    for stream_type in [audio, sub] {
        for n in 0..=10 {
            let scan = labels.iter().position(|l| {
                l.stream_id.is_none() && l.stream_type == stream_type && l.stream_number == n
            });
            assert_eq!(vendor.position(stream_type, n), scan, "slot {n}");
        }
    }
    assert_eq!(vendor.position(sub, 2), Some(2));
    assert_eq!(vendor.extent, [5, 3]);
    // Nor does such a label speak against a title, by its language or by its slot.
    let titles = [title(
        "",
        &["00001"],
        FEATURE,
        subtitles(&["eng", "eng", "spa"]),
    )];
    let none = Playlists::default();
    assert_eq!(find_anchor(&vendor, &titles, &none, sub), Some(0));

    // Labels that all name their own stream anchor nothing.
    let titles = [title("", &["00001"], FEATURE, subtitles(&["eng", "eng"]))];
    let floor = subtitle_floor(&["00001"], &["eng"]);
    let floor = VendorSlots::of(&floor);
    assert_eq!(find_anchor(&floor, &titles, &none, sub), None);
}

// The title a list of `(slot, language)` describes, of titles with these subtitle languages.
#[test]
fn the_anchor_is_the_title_that_confirms_most_of_the_list() {
    type Row<'a> = (&'a [(u16, &'a str)], &'a [&'a [&'a str]], Option<usize>);
    let table: [Row; 9] = [
        // One agreeing stream is no evidence: some menu clip always has it.
        (&[(1, "eng")], &[&["eng"]], None),
        // The longer one contradicts nothing and confirms nothing.
        (
            &[(1, "eng"), (2, "fra")],
            &[&["", "", ""], &["eng", "fra"]],
            Some(1),
        ),
        (
            &[(1, ""), (2, "")],
            &[&["eng", "fra"], &["eng", "fra", "spa"]],
            None,
        ),
        // Of two that confirm as much the longer table.
        (
            &[(1, "eng"), (2, "fra")],
            &[&["eng", "fra"], &["eng", "fra", "spa"]],
            Some(1),
        ),
        // Two streams cannot be a table with a third slot, however well they fit.
        (
            &[(1, "eng"), (2, "fra"), (3, "deu")],
            &[&["eng", "fra"], &["eng", "", ""]],
            Some(1),
        ),
        // A slot the list does not name constrains nothing.
        (
            &[(1, "eng"), (3, "fra")],
            &[&["eng", "deu", "fra"]],
            Some(0),
        ),
        // Codes that agree directly (`chi` is `zho`) beat a match through the general code, in
        // either order of the titles and however long the other one is.
        (
            &[(1, "yue"), (2, "zho")],
            &[&["zho", "yue", "eng"], &["yue", "chi"]],
            Some(1),
        ),
        (
            &[(1, "yue"), (2, "zho")],
            &[&["yue", "chi"], &["zho", "yue", "eng"]],
            Some(0),
        ),
        // Such a match still anchors when nothing agrees better.
        (&[(1, "yue"), (2, "zho")], &[&["zho", "cmn"]], Some(0)),
    ];
    for (labels, titles, want) in table {
        let list: Vec<_> = labels
            .iter()
            .map(|&(slot, lang)| sub_label(slot, lang, LabelQualifier::None))
            .collect();
        let discs: Vec<_> = titles
            .iter()
            .map(|languages| title("", &["00001"], FEATURE, subtitles(languages)))
            .collect();
        let (list, none) = (VendorSlots::of(&list), Playlists::default());
        let got = find_anchor(&list, &discs, &none, StreamLabelType::Subtitle);
        assert_eq!(got, want, "{labels:?} for {titles:?}");
    }
}

#[test]
fn a_stream_in_a_slot_the_list_does_not_name_stays_unlabelled() {
    let labels = [sub_label(1, "eng", Sdh), sub_label(3, "fra", Forced)];
    // The video takes no slot.
    let mut streams = vec![Stream::Video(video_stream(0x1011, Codec::H264))];
    streams.extend(subtitles(&["eng", "deu", "fra"]));
    let title = applied(&labels, streams);
    assert_eq!(qualifiers(&title), [Sdh, LabelQualifier::None, Forced]);
}

// Two playlists of one clip, of which the first lists one stream more, in the middle: what the
// list says follows the PIDs of the title it describes, not the slot numbers.
#[test]
fn forced_label_follows_the_pid_not_the_ordinal_across_sibling_playlists() {
    let none = LabelQualifier::None;
    let labels = [
        sub_label(1, "eng", none),
        sub_label(2, "spa", none),
        sub_label(3, "fra", none),
        sub_label(4, "eng", none),
        sub_label(5, "spa", Forced),
        sub_label(6, "fra", Forced),
    ];
    let seven = subtitles(&["eng", "spa", "fra", "eng", "eng", "spa", "fra"]);
    let mut six = seven.clone();
    six.remove(4);
    let mut titles = [
        title("00801.mpls", &["00294"], FEATURE, seven),
        title("00040.mpls", &["00294"], FEATURE, six),
    ];
    apply_labels(&labels, &mut titles);
    let want = [none, none, none, none, none, Forced, Forced];
    assert_eq!(qualifiers(&titles[0]), want);
    assert_eq!(qualifiers(&titles[1]), want[1..]);
}

// Record, as the title scan does, that the STN of `supplier` lists every stream of the title
// `playlist`, which goes on to play `next`.
fn record_supplier(kept: &mut Playlists, playlist: &str, supplier: &[u8; 5], next: &[u8; 5]) {
    let one = [(0x1100, 0x81, "eng")];
    let items = [(supplier, 3600, &one[..]), (next, 3600, &one[..])];
    let mpls = crate::mpls::parse(&build_mpls_items(&items)).expect("mpls");
    kept.keep_title(playlist, &mpls);
}

// A PID is only unique within a clip: what the described title proves about one holds for the
// clip that supplied its streams, in the titles that clip supplied too.
#[test]
fn an_anchor_proves_pids_only_for_the_clip_its_table_came_from() {
    let none = LabelQualifier::None;
    let labels = [sub_label(1, "eng", Sdh), sub_label(2, "fra", none)];
    let mut kept = Playlists::default();
    record_supplier(&mut kept, "00800.mpls", b"00082", b"00090");
    record_supplier(&mut kept, "00451.mpls", b"00050", b"00082");
    for (playlist, clips, language, want) in [
        // The clip the described title only goes on to play.
        ("00450.mpls", &["00090"][..], "spa", none),
        // A title that only goes on to play the supplying clip.
        ("00451.mpls", &["00050", "00082"], "spa", none),
        // On the supplying clip the fact holds, language stated or not.
        ("00452.mpls", &["00082"], "", Sdh),
    ] {
        let feature = subtitles(&["eng", "fra"]);
        let mut titles = [
            title("00800.mpls", &["00082", "00090"], FEATURE, feature),
            title(playlist, clips, FEATURE, subtitles(&[language])),
        ];
        super::apply_labels(&labels, &mut titles, &kept);
        assert_eq!(qualifiers(&titles[0]), [Sdh, none]);
        assert_eq!(qualifiers(&titles[1]), [want], "{playlist}");
    }
}

// Record, as the title scan does, that the playlist lists subtitles on these PIDs.
fn record_subtitles(kept: &mut Playlists, playlist: &str, pids: &[u16]) {
    let entries: Vec<_> = pids.iter().map(|&p| stn_entry(p, b"\x90eng")).collect();
    let counts = [0, 0, pids.len() as u8, 0, 0, 0, 0, 0];
    let list = mpls(&[play_item(b"00001", 0..45_000, counts, &entries)], &[]);
    kept.keep_title(playlist, &crate::mpls::parse(&list).expect("mpls"));
}

// The third slot repeats the first stream: the table still has room for a list of three.
#[test]
fn a_repeated_entry_at_the_end_counts_as_a_slot() {
    let none = LabelQualifier::None;
    let labels = [
        sub_label(1, "eng", none),
        sub_label(2, "fra", Sdh),
        sub_label(3, "eng", none),
    ];
    let mut kept = Playlists::default();
    record_subtitles(&mut kept, "00800.mpls", &[0x1200, 0x1201, 0x1200]);
    let streams = subtitles(&["eng", ""]);
    let mut titles = [title("00800.mpls", &["00001"], FEATURE, streams)];
    super::apply_labels(&labels, &mut titles, &kept);
    assert_eq!(qualifiers(&titles[0]), [none, Sdh]);
}

// The same streams without the repeat have other numbers: no table the list describes.
#[test]
fn a_repeated_entry_tells_two_tables_apart() {
    let none = LabelQualifier::None;
    let labels = [
        sub_label(1, "eng", none),
        sub_label(2, "eng", Forced),
        sub_label(3, "fra", Sdh),
    ];
    let mut kept = Playlists::default();
    record_subtitles(&mut kept, "00800.mpls", &[0x1200, 0x1200, 0x1201]);
    record_subtitles(&mut kept, "00801.mpls", &[0x1300, 0x1301]);
    let other = vec![subtitle(0x1300, "eng"), subtitle(0x1301, "fra")];
    let mut titles = [
        title(
            "00800.mpls",
            &["00001"],
            FEATURE,
            subtitles(&["eng", "fra"]),
        ),
        title("00801.mpls", &["00001"], FEATURE, other),
    ];
    super::apply_labels(&labels, &mut titles, &kept);
    assert_eq!(qualifiers(&titles[0]), [none, Sdh]);
    assert_eq!(qualifiers(&titles[1]), [none, none]);
}

// What the list says does not follow the slot number onto a clip the floor names.
#[test]
fn a_vendor_label_does_not_leak_onto_a_bonus_clips_own_stream() {
    let none = LabelQualifier::None;
    let mut labels = vec![sub_label(1, "eng", Sdh), sub_label(2, "fra", none)];
    labels.extend(subtitle_floor(&["00076"], &["eng"]));
    let mut titles = [
        title(
            "00800.mpls",
            &["00082"],
            FEATURE,
            subtitles(&["eng", "fra"]),
        ),
        title("00451.mpls", &["00076"], FEATURE, subtitles(&["eng"])),
    ];
    apply_labels(&labels, &mut titles);
    assert_eq!(qualifiers(&titles[0]), [Sdh, none]);
    assert_eq!(qualifiers(&titles[1]), [none]);

    // A framework that puts the codec in the name: no check of a hint can catch it there.
    let atmos = StreamLabel {
        name: "English Dolby Atmos".into(),
        ..audio_label(1, "eng", "", "")
    };
    let labels = [
        atmos,
        audio_label(2, "eng", "", ""),
        named(audio_label(1, "eng", "AC-3", ""), "00020", 0x1100),
    ];
    let feature = vec![
        audio(0x1100, Codec::TrueHd, Surround51, "eng"),
        audio(0x1101, Codec::Ac3, Stereo, "eng"),
    ];
    let bonus = vec![audio(0x1100, Codec::Ac3, Stereo, "eng")];
    let mut titles = [
        title("00001.mpls", &["00000"], FEATURE, feature),
        title("00301.mpls", &["00020"], FEATURE, bonus),
    ];
    apply_labels(&labels, &mut titles);
    assert_eq!(audio_labels(&titles[0])[0], "English Dolby Atmos");
    assert_eq!(audio_labels(&titles[1]), ["Dolby Digital 2.0"]);
}

/// A crafted union of STN tables can hold more streams than a `u16` slot numbers. Slots past
/// the last one are unnumbered: no overflow, and none wraps round onto a vendor label.
#[test]
fn streams_past_the_last_slot_number_take_no_vendor_label() {
    let n = usize::from(u16::MAX) + 2;
    let labels = [
        audio_label(1, "eng", "", "First"),
        audio_label(2, "eng", "", "Second"),
        sub_label(1, "eng", Forced),
        sub_label(2, "eng", Forced),
    ];
    let title = applied(
        &labels,
        vec![audio(0x1100, Codec::Ac3, Surround51, "eng"); n],
    );
    let got = audio_labels(&title);
    let (first, rest) = got.split_at(2);
    assert!(first.iter().all(|l| !l.is_empty()) && rest.iter().all(|l| l.is_empty()));

    let title = applied(&labels, vec![subtitle(0x1200, "eng"); n]);
    let forced = qualifiers(&title).iter().filter(|&&q| q == Forced).count();
    assert_eq!(forced, 2);
}

/// A title on several clips whose scan left no record does not say which clip carries a
/// stream: a label naming the longest, or the first, is not bound as this stream's own.
#[test]
fn a_stream_whose_clip_is_unknown_takes_no_label_by_id() {
    let labels = ["00001", "00002"]
        .map(|clip| named(audio_label(1, "eng", "Dolby Atmos", ""), clip, 0x1100));
    for (clips, want) in [
        (["00001", "00002"], ""),
        (["00002", "00002"], "Dolby Atmos"),
    ] {
        let stream = audio(0x1100, Codec::TrueHd, Surround71, "eng");
        let mut titles = [title("00800.mpls", &clips, FEATURE, vec![stream])];
        apply_labels(&labels, &mut titles);
        assert_eq!(audio_labels(&titles[0]), [want]);
    }
}

// eng, fra, eng: the third track's codec and channels tell two films apart.
fn eng_fra_eng(third: Codec, channels: AudioChannels) -> Vec<Stream> {
    vec![
        audio(0x1100, Codec::TrueHd, Surround51, "eng"),
        audio(0x1101, Codec::Ac3, Surround51, "fra"),
        audio(0x1102, third, channels, "eng"),
    ]
}

// A list whose last track is the commentary, and the floor of `clips`.
fn commentary_list(languages: &[&str], clips: &[&str]) -> Vec<StreamLabel> {
    let slots = || (1u16..).zip(languages);
    let mut labels: Vec<_> = slots()
        .map(|(slot, lang)| audio_label(slot, lang, "", ""))
        .collect();
    labels.last_mut().expect("a track").purpose = LabelPurpose::Commentary;
    for clip in clips {
        let floor = slots()
            .map(|(slot, lang)| named(audio_label(slot, lang, "", ""), clip, 0x1100 + slot - 1));
        labels.extend(floor);
    }
    labels
}

// Another cut of the feature and an episode under a "play all" are the same table; a second film
// with the same languages and another track layout is not.
#[test]
fn every_title_with_the_described_table_keeps_the_commentary() {
    use LabelPurpose::{Commentary, Normal};
    let clips = ["00001", "00002", "00003", "00004"];
    let labels = commentary_list(&["eng", "fra", "eng"], &clips);
    let table = || eng_fra_eng(Codec::Ac3, Stereo);
    let film = eng_fra_eng(Codec::DtsHdMa, Surround51);
    let feature = || title("00800.mpls", &["00001"], FEATURE, table());
    let play_all = title("00800.mpls", &clips, FEATURE, table());
    for (first, second, want) in [
        (
            feature(),
            title("00801.mpls", &["00002"], FEATURE, table()),
            Commentary,
        ),
        (
            play_all,
            title("00804.mpls", &["00004"], 1800.0, table()),
            Commentary,
        ),
        (
            feature(),
            title("00802.mpls", &["00002"], 7000.0, film),
            Normal,
        ),
    ] {
        let mut titles = [first, second];
        apply_labels(&labels, &mut titles);
        assert_eq!(purposes(&titles[0])[2], Commentary);
        assert_eq!(purposes(&titles[1])[2], want, "{}", titles[1].playlist);
    }
}

// A menu loop of one track that outlasts the feature.
#[test]
fn a_long_loop_does_not_take_the_features_labels() {
    let languages = ["eng", "fra", "spa", "eng"];
    let labels = commentary_list(&languages, &[]);
    let track = |(pid, language)| audio(pid, Codec::Ac3, Stereo, language);
    let feature = (0x1100..).zip(languages).map(track).collect();
    let mut titles = [
        title(
            "00900.mpls",
            &["00002"],
            14404.0,
            vec![track((0x1100, "eng"))],
        ),
        title("00800.mpls", &["00001"], 6454.0, feature),
    ];
    apply_labels(&labels, &mut titles);
    assert_eq!(purposes(&titles[1])[3], LabelPurpose::Commentary);
    assert_eq!(purposes(&titles[0]), [LabelPurpose::Normal]);
}

// `eng SDH` belongs to the feature alone: no extra takes it, from the feature or from another
// extra, and nobody does when the feature contradicts it.
#[test]
fn an_extra_does_not_take_the_features_sdh() {
    let none = LabelQualifier::None;
    let three = ["eng", "fra", "spa"];
    for (slots, feature, extra, secs, want) in [
        (&["eng"][..], &["eng"][..], None, 0.0, Sdh),
        // An extra with the languages of the feature.
        (
            &["eng", "fra"],
            &["eng", "fra"],
            Some(&["eng", "fra"][..]),
            300.0,
            Sdh,
        ),
        // A menu clip.
        (&["eng"], &["spa"], Some(&["eng"]), 60.0, none),
        // Featurettes alike.
        (&["eng"], &["eng"], Some(&three), 600.0, Sdh),
        (&["eng"], &["spa"], Some(&three), 600.0, none),
    ] {
        let clips = ["00001", "00002", "00003", "00004"];
        let mut labels: Vec<_> = (1..)
            .zip(slots)
            .map(|(slot, lang)| sub_label(slot, lang, none))
            .collect();
        labels[0].qualifier = Sdh;
        labels.extend(subtitle_floor(&clips, slots));
        let mut titles = vec![title(
            "00800.mpls",
            &clips[..1],
            FEATURE,
            subtitles(feature),
        )];
        if let Some(languages) = extra {
            let on = |clip| title("00900.mpls", &[clip], secs, subtitles(languages));
            titles.extend(clips[1..].iter().copied().map(on));
        }
        apply_labels(&labels, &mut titles);
        let got: Vec<_> = titles.iter().map(|t| qualifiers(t)[0]).collect();
        assert_eq!(got[0], want, "{feature:?}");
        assert!(got[1..].iter().all(|&q| q == none), "{extra:?}: {got:?}");
    }
}
