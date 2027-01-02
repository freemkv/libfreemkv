use super::*;

#[test]
fn dvd_audio_pid_range_boundaries() {
    // AC3/DTS audio sub-ids 0x80..=0x8F and LPCM 0xA0..=0xA7 map to
    // 0xBD00|sub. Just-outside values must return None.
    assert_eq!(dvd_audio_pid(0x80), Some(0xBD80));
    assert_eq!(dvd_audio_pid(0x8F), Some(0xBD8F));
    assert_eq!(dvd_audio_pid(0xA0), Some(0xBDA0));
    assert_eq!(dvd_audio_pid(0xA7), Some(0xBDA7));
    // Boundaries just outside the ranges.
    assert_eq!(dvd_audio_pid(0x7F), None);
    assert_eq!(dvd_audio_pid(0x90), None);
    assert_eq!(dvd_audio_pid(0x9F), None);
    assert_eq!(dvd_audio_pid(0xA8), None);
}

#[test]
fn dvd_subtitle_pid_range_boundaries() {
    // VobSub subtitle sub-ids 0x20..=0x3F map to the identity PID.
    assert_eq!(dvd_subtitle_pid(0x20), Some(0x20));
    assert_eq!(dvd_subtitle_pid(0x3F), Some(0x3F));
    assert_eq!(dvd_subtitle_pid(0x1F), None);
    assert_eq!(dvd_subtitle_pid(0x40), None);
}

#[test]
fn ycbcr_to_rgb_white() {
    // Studio-range white: Y=235 at neutral chroma expands to full white.
    let color = [0x00, 235, 128, 128];
    assert_eq!(ycbcr_to_rgb(&color), [255, 255, 255]);
}

#[test]
fn ycbcr_to_rgb_black() {
    // Studio-range black: Y=16 at neutral chroma is true black.
    let color = [0x00, 16, 128, 128];
    assert_eq!(ycbcr_to_rgb(&color), [0, 0, 0]);
}

#[test]
fn ycbcr_to_rgb_clamps_overflow() {
    // Y=255, Cr=255 → R would be 255 + 1.402*127 = ~433, should clamp to 255.
    // Cr is byte 2 in the on-disc [pad, Y, Cr, Cb] layout.
    let color = [0x00, 255, 255, 128];
    let [r, _g, _b] = ycbcr_to_rgb(&color);
    assert_eq!(r, 255);
}

#[test]
fn ycbcr_to_rgb_clamps_underflow() {
    // Y=0, Cr=0 → R = 0 + 1.402*(0-128) = -179, should clamp to 0.
    // Cr is byte 2 in the on-disc [pad, Y, Cr, Cb] layout.
    let color = [0x00, 0, 0, 128];
    let [r, _g, _b] = ycbcr_to_rgb(&color);
    assert_eq!(r, 0);
}

#[test]
fn ycbcr_to_rgb_red() {
    // Approximate red: Y=82, Cr=240, Cb=90 — on disc as [pad, Y, Cr, Cb].
    let color = [0x00, 82, 240, 90];
    let [r, g, b] = ycbcr_to_rgb(&color);
    assert!(r > 200, "R should be high for red, got {}", r);
    assert!(g < 30, "G should be low for red, got {}", g);
    assert!(b < 30, "B should be low for red, got {}", b);
}

// Real on-disc red entry (byte 2=Cr, byte 3=Cb); catches a chroma-byte swap.
// `_white`/`_black` can't catch this (Cb=Cr=128 is a no-op swap).
#[test]
fn ycbcr_to_rgb_reads_byte2_as_cr_and_byte3_as_cb() {
    // On-disc [pad, Y, Cr, Cb] for saturated red.
    let on_disc_red = [0x00u8, 76, 255, 85];
    let [r, g, b] = ycbcr_to_rgb(&on_disc_red);

    assert!(
        r > 200 && b < 60,
        "on-disc red [0,Y=76,Cr=255,Cb=85] must render red-dominant, \
             got R={r} G={g} B={b} (R and B swapped => byte 2/3 are transposed)"
    );
    assert_eq!([r, g, b], [255, 0, 0], "exact studio-range BT.601 red");

    // And the converse: a saturated BLUE on-disc entry (Y=29, Cr=107, Cb=255)
    // must not come out red.
    let on_disc_blue = [0x00u8, 29, 107, 255];
    let [r2, g2, b2] = ycbcr_to_rgb(&on_disc_blue);
    assert!(
        b2 > 200 && r2 < 60,
        "on-disc blue [0,Y=29,Cr=107,Cb=255] must render blue-dominant, \
             got R={r2} G={g2} B={b2}"
    );
}

#[test]
fn format_palette_basic() {
    // Two colors: black and white (at neutral chroma)
    let palette = vec![
        [0x00, 0, 128, 128],   // Y=0 → RGB (0,0,0)
        [0x00, 255, 128, 128], // Y=255 → RGB (255,255,255)
    ];
    let result = format_palette(&palette, 0, 0);
    let text = String::from_utf8(result).unwrap();
    assert!(
        text.starts_with("palette: "),
        "should start with 'palette: '"
    );
    assert!(text.ends_with('\n'), "should end with newline");
    // First color: 000000
    assert!(
        text.contains("000000"),
        "black should be 000000, got: {}",
        text
    );
    // Second color: ffffff
    assert!(
        text.contains("ffffff"),
        "white should be ffffff, got: {}",
        text
    );
}

#[test]
fn format_palette_16_colors() {
    let palette: Vec<[u8; 4]> = (0..16).map(|i| [0x00, (i * 16) as u8, 128, 128]).collect();
    let result = format_palette(&palette, 0, 0);
    let text = String::from_utf8(result).unwrap();
    // Should have exactly 15 commas (16 colors separated by ", ")
    let comma_count = text.matches(", ").count();
    assert_eq!(
        comma_count, 15,
        "16 colors should have 15 separators, got {}",
        comma_count
    );
}

#[test]
fn format_palette_hex_format() {
    // Y=126 at neutral chroma → R=G=B=128 → "808080"
    let palette = vec![[0x00, 126, 128, 128]];
    let result = format_palette(&palette, 0, 0);
    let text = String::from_utf8(result).unwrap();
    assert_eq!(text, "palette: 808080\n");
}

#[test]
fn format_palette_emits_size_line_before_palette() {
    // With non-zero dimensions the `.idx` `size:` line is prepended ahead of
    // the palette so players place/scale the VobSub bitmap (PAL 720x576).
    let palette = vec![[0x00, 126, 128, 128]];
    let result = format_palette(&palette, 720, 576);
    let text = String::from_utf8(result).unwrap();
    assert_eq!(
        text, "size: 720x576\npalette: 808080\n",
        "size: line must precede palette: line"
    );
}

#[test]
fn format_palette_omits_size_line_when_dimensions_unknown() {
    // 0 width/height (unknown resolution) omits the size line rather than
    // emitting a 0x0 frame; the palette line is still present.
    let palette = vec![[0x00, 126, 128, 128]];
    let result = format_palette(&palette, 0, 576);
    let text = String::from_utf8(result).unwrap();
    assert_eq!(text, "palette: 808080\n", "no size line when a dim is 0");
}

#[test]
fn ycbcr_blue_channel_clamps_high() {
    // B = 1.164*(Y-16) + 2.017*(Cb-128) ≈ 130 + 256 → clamp 255.
    // Cb is byte 3 in the on-disc [pad, Y, Cr, Cb] layout.
    let [_r, _g, b] = ycbcr_to_rgb(&[0x00, 128, 128, 255]);
    assert_eq!(b, 255, "blue clamps at 255");
}

#[test]
fn ycbcr_to_rgb_green_uses_both_chroma_terms() {
    // Y=128, Cr=100, Cb=90: G = 1.164*112 - 0.392*(-38) - 0.813*(-28) = 167.9.
    assert_eq!(ycbcr_to_rgb(&[0x00, 128, 100, 90])[1], 168);
    // Each chroma term alone: Cr moves G by -0.813/step, Cb by -0.392/step.
    assert_eq!(ycbcr_to_rgb(&[0x00, 128, 100, 128])[1], 153);
    assert_eq!(ycbcr_to_rgb(&[0x00, 128, 128, 90])[1], 145);
}

#[test]
fn format_palette_empty_is_just_prefix() {
    // An empty palette yields "palette: \n" (prefix + newline, no entries).
    let result = format_palette(&[], 0, 0);
    assert_eq!(String::from_utf8(result).unwrap(), "palette: \n");
}

#[test]
fn format_palette_pads_each_channel_to_two_hex_digits() {
    // Each RGB channel is formatted as exactly 2 hex digits (zero-padded).
    // Y=20,neutral → 5 → "050505" (each channel two digits).
    let result = format_palette(&[[0x00, 20, 128, 128]], 0, 0);
    assert_eq!(String::from_utf8(result).unwrap(), "palette: 050505\n");
}
