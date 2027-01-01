use super::*;

const S: i64 = 1_000_000_000;

fn aac_title() -> DiscTitle {
    aac_title_with(false)
}

fn aac_title_with(secondary: bool) -> DiscTitle {
    let mut t = DiscTitle::empty();
    t.streams.push(Stream::Audio(crate::disc::AudioStream {
        pid: 0x1100,
        codec: Codec::Aac,
        channels: crate::disc::AudioChannels::Stereo,
        language: "eng".into(),
        sample_rate: crate::disc::SampleRate::S48,
        secondary,
        purpose: crate::disc::LabelPurpose::Normal,
        label: Default::default(),
    }));
    t
}

fn waiting(g: &HeaderGate) -> bool {
    !g.ready(&aac_title(), |_| None)
}

fn lpcm_title(format: crate::disc::ContentFormat) -> DiscTitle {
    let mut t = aac_title();
    if let Stream::Audio(a) = &mut t.streams[0] {
        a.codec = Codec::Lpcm;
    }
    t.content_format = format;
    t
}

#[test]
fn lpcm_waits_for_its_codec_private_until_expiry() {
    use crate::disc::ContentFormat;
    let bd = lpcm_title(ContentFormat::BdTs);
    let mut g = HeaderGate::default();
    let dvd = lpcm_title(ContentFormat::MpegPs);
    assert!(!g.ready(&bd, |_| None), "BD LPCM needs its layout byte");
    assert!(!g.ready(&dvd, |_| None), "DVD LPCM needs its output depth");
    assert!(g.ready(&bd, |_| Some(vec![1])));
    assert!(g.ready(&dvd, |_| Some(vec![1])));
    g.expire();
    assert!(g.ready(&bd, |_| None), "bounded like AAC");
}

#[test]
fn frame_count_backstop_expires_when_pts_never_advances() {
    let mut g = HeaderGate::default();
    for _ in 0..CONFIG_WAIT_FRAMES - 1 {
        g.account(0, 0, 0);
    }
    assert!(waiting(&g));
    g.account(0, 0, 0);
    assert!(!waiting(&g), "backstop reached");
}

// A PTS wrap/backstep must not reset the clock: elapsed is the sum of
// plausible forward steps, so 3 s before + 2 s after the wrap is 5 s.
#[test]
fn elapsed_time_survives_a_pts_backstep() {
    let mut g = HeaderGate::default();
    for pts in [0, S, 2 * S, 3 * S, S / 100, S + S / 100, 2 * S + S / 100] {
        g.account(0, pts, 0);
    }
    assert!(!waiting(&g));
}

// A forward jump (discontinuity) is not elapsed time.
#[test]
fn a_forward_pts_jump_is_not_counted_as_waiting_time() {
    let mut g = HeaderGate::default();
    for pts in [0, S, 100 * S, 101 * S] {
        g.account(0, pts, 0);
    }
    assert!(waiting(&g));
}

// After a forward discontinuity the clock rebases: normal PTS past the jump counts again.
#[test]
fn the_clock_runs_again_after_a_forward_pts_jump() {
    let mut g = HeaderGate::default();
    for pts in [0, S, 100 * S, 101 * S, 102 * S, 103 * S, 104 * S] {
        g.account(0, pts, 0);
    }
    assert!(!waiting(&g), "5 s of content on either side of the jump");
}

// A subtitle track has no codec_private and never holds the headers.
#[test]
fn subtitle_tracks_never_gate() {
    let mut t = DiscTitle::empty();
    t.streams
        .push(Stream::Subtitle(crate::disc::SubtitleStream {
            pid: 0x1200,
            codec: Codec::Pgs,
            language: "eng".into(),
            forced: false,
            qualifier: crate::disc::LabelQualifier::None,
            codec_data: None,
        }));
    assert!(HeaderGate::default().ready(&t, |_| None));
}

// Decode-order reordering (B-frames) must not inflate elapsed time.
#[test]
fn reordered_pts_count_once() {
    let mut g = HeaderGate::default();
    let mut pts = Vec::new();
    for gop in 0..4 {
        let b = gop * 3 * (S / 3);
        pts.extend([b + S, b + S / 3, b + 2 * S / 3]);
    }
    for p in pts {
        g.account(0, p, 0);
    }
    assert!(waiting(&g), "PTS 1 s -> 4 s is 3 s of content, not 5+");
}

// Two dense tracks 1.2 s apart in PTS, muxed in bursts: 3 s of content
// must count as 3 s, not the sum over both tracks.
#[test]
fn interleaved_tracks_far_apart_in_pts_do_not_double_count() {
    let mut g = HeaderGate::default();
    let step = S / 25;
    for burst in 0..7i64 {
        for i in 0..10 {
            let t = (burst * 10 + i) * step;
            g.account(0, S + S / 5 + t, 0);
        }
        for i in 0..10 {
            let t = (burst * 10 + i) * step;
            g.account(1, t, 0);
        }
    }
    assert!(waiting(&g), "about 2.8 s of content per track");
}

// A high-rate track (TrueHD, ~1200 frames/s) advancing normally is not a
// stuck-PTS source: 2 s of it must not trip the frame backstop.
#[test]
fn high_frame_rate_track_does_not_trip_the_frame_backstop() {
    let mut g = HeaderGate::default();
    let step = S / 1200;
    for i in 0..2400 {
        g.account(0, i * step, 0);
    }
    assert!(waiting(&g));
}

#[test]
fn byte_bound_expires_before_the_driver_cap() {
    let mut g = HeaderGate::default();
    g.account(0, 0, CONFIG_WAIT_BYTES - 1);
    assert!(waiting(&g));
    g.account(0, 0, 1);
    assert!(!waiting(&g));
}

#[test]
fn secondary_aac_track_is_waited_for() {
    let t = aac_title_with(true);
    let g = HeaderGate::default();
    assert!(!g.ready(&t, |_| None), "commentary AAC still needs its ASC");
    assert!(g.ready(&t, |_| Some(vec![0x12, 0x10])));
}

#[test]
fn video_gate_is_never_expired() {
    let mut g = HeaderGate::default();
    g.expire();
    let mut t = DiscTitle::empty();
    t.streams.push(Stream::Video(crate::disc::VideoStream {
        pid: 0x1011,
        codec: Codec::Hevc,
        resolution: crate::disc::Resolution::R2160p,
        frame_rate: crate::disc::FrameRate::F23_976,
        hdr: crate::disc::HdrFormat::Hdr10,
        color_space: crate::disc::ColorSpace::Bt2020,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    }));
    assert!(!g.ready(&t, |_| None));
}

fn two_video_title(second_pid: u16) -> DiscTitle {
    let mut t = DiscTitle::empty();
    for (pid, secondary) in [(0x1011, false), (second_pid, true)] {
        t.streams.push(Stream::Video(crate::disc::VideoStream {
            pid,
            codec: Codec::Hevc,
            resolution: crate::disc::Resolution::R2160p,
            frame_rate: crate::disc::FrameRate::F23_976,
            hdr: crate::disc::HdrFormat::Hdr10,
            color_space: crate::disc::ColorSpace::Bt2020,
            display_aspect: None,
            secondary,
            label: Default::default(),
            measured_cicp: None,
        }));
    }
    t
}

#[test]
fn an_enhancement_layer_never_gates() {
    let t = two_video_title(0x1012);
    let g = HeaderGate::default();
    // Only the primary's config is awaited; the DV-EL track has none.
    assert!(g.ready(&t, |i| (i == 0).then(|| vec![1])));
    assert!(!g.ready(&t, |i| (i == 1).then(|| vec![1])));
}

#[test]
fn a_picture_in_picture_config_is_waited_for_until_expiry() {
    let t = two_video_title(0x1B00);
    let mut g = HeaderGate::default();
    assert!(!g.ready(&t, |i| (i == 0).then(|| vec![1])));
    assert!(g.ready(&t, |_| Some(vec![1])));
    g.expire();
    assert!(g.ready(&t, |i| (i == 0).then(|| vec![1])));
    assert!(!g.ready(&t, |i| (i == 1).then(|| vec![1])));
}

// The byte backstop counts what the frames hold, used or not.
#[test]
fn the_gate_counts_the_memory_frames_hold() {
    let mut g = HeaderGate::default();
    for _ in 0..4 {
        g.observe(&PesFrame {
            discard_padding_ns: 0,
            track: 0,
            pts: 0,
            keyframe: true,
            data: Vec::with_capacity(CONFIG_WAIT_BYTES / 4),
            duration_ns: None,
            source: None,
            coding: None,
        });
    }
    assert!(g.expired);
}
