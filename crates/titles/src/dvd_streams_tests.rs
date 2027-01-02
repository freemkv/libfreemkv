use super::*;

#[test]
fn stream_ids_have_their_pids_and_their_neighbours_none() {
    type Pid = fn(u8) -> Option<u16>;
    let in_bd00: Pid = |id| Some(0xBD00 | u16::from(id));
    let same: Pid = |id| Some(id.into());
    for (pid, ranges, want) in [
        (
            dvd_audio_pid as Pid,
            &[(0x80, 0x8F), (0xA0, 0xA7), (0xC0, 0xCF)][..],
            in_bd00,
        ),
        (dvd_mpeg_audio_pid, &[(0xC0, 0xC7)], same),
        (dvd_mpeg_audio_extension_pid, &[(0xD0, 0xD7)], same),
        (dvd_subtitle_pid, &[(0x20, 0x3F)], same),
    ] {
        for id in 0..=u8::MAX {
            let known = ranges.iter().any(|&(a, b)| (a..=b).contains(&id));
            assert_eq!(pid(id), known.then(|| want(id)).flatten(), "{id:#04x}");
        }
    }
}

#[test]
fn a_disc_audio_stream_has_the_pid_of_its_codec_and_number() {
    for (codec, first) in [
        (Codec::Ac3, 0xBD80),
        (Codec::Dts, 0xBD88),
        (Codec::Lpcm, 0xBDA0),
        (Codec::Mp2, 0x00C0),
    ] {
        for n in 0..8 {
            assert_eq!(audio_pid(codec, n), Some(first + u16::from(n)), "{codec:?}");
        }
    }
    assert_eq!(audio_pid(Codec::Unknown(1), 0), None);
}

// Entries are `[padding, Y, Cr, Cb]`. Red and blue tell the two chroma bytes apart.
#[test]
fn ycbcr_is_expanded_from_studio_range() {
    for (ycrcb, rgb) in [
        ([16, 128, 128], [0, 0, 0]),
        ([235, 128, 128], [255, 255, 255]),
        ([76, 255, 85], [255, 0, 0]),
        ([82, 240, 90], [255, 1, 0]),
        ([29, 107, 255], [0, 0, 255]),
        // Out of range on either side.
        ([255, 255, 128], [255, 175, 255]),
        ([0, 0, 128], [0, 85, 0]),
        ([128, 128, 255], [130, 81, 255]),
        // Green has a term for each chroma byte.
        ([128, 100, 90], [86, 168, 54]),
        ([128, 100, 128], [86, 153, 130]),
        ([128, 128, 90], [130, 145, 54]),
    ] {
        let [y, cr, cb] = ycrcb;
        assert_eq!(ycbcr_to_rgb(&[0, y, cr, cb]), rgb, "{ycrcb:?}");
    }
}

#[test]
fn the_palette_is_written_as_idx_lines() {
    let text =
        |palette: &[[u8; 4]], w, h| String::from_utf8(format_palette(palette, w, h)).expect("text");
    let grey = [0, 126, 128, 128];
    for (w, h, want) in [
        (720, 576, "size: 720x576\npalette: 808080\n"),
        (0, 576, "palette: 808080\n"),
        (720, 0, "palette: 808080\n"),
        (0, 0, "palette: 808080\n"),
    ] {
        assert_eq!(text(&[grey], w, h), want);
    }
    assert_eq!(text(&[], 0, 0), "palette: \n");
    // Two digits for each channel.
    let some = [[0, 0, 128, 128], [0, 20, 128, 128], [0, 255, 128, 128]];
    assert_eq!(text(&some, 0, 0), "palette: 000000, 050505, ffffff\n");
    let sixteen = text(&[grey; 16], 0, 0);
    assert_eq!(sixteen.matches("808080").count(), 16);
    assert_eq!(sixteen.matches(", ").count(), 15);
}
