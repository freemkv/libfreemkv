use super::*;

// L044: once poisoned, later drops are collateral; they must not add to the verified count.
#[test]
fn drops_after_poison_are_collateral() {
    let mut af = AudioFrames::new(
        "test",
        SyncSpec {
            mask: 0xf0,
            frame_len: |_| None,
            fixed: |_| 0,
            frame_ns: |_| None,
            min_frame: 7,
            unframed: true,
        },
    );
    while !af.tally.is_poisoned() {
        af.tally.record_drop(0, 0, 1, "bad");
    }
    let verified = af.tally.verified_dropped();
    let pes = PesPacket {
        source: None,
        pid: 0x1100,
        pts: Some(0),
        dts: None,
        data: vec![0xFF; 16],
        discontinuity: false,
    };
    assert!(af.parse(&pes, 7, |_| None).is_empty());
    assert_eq!(
        af.dropped_frames(),
        verified + 1,
        "the poisoned PES is counted"
    );
    assert_eq!(af.tally.verified_dropped(), verified);
}

// A refused candidate's end offset means nothing once its buffer is gone.
#[test]
fn a_veto_does_not_outlive_its_buffer() {
    let mut af = AudioFrames::new(
        "test",
        SyncSpec {
            mask: 0xf0,
            frame_len: |d| (d.len() >= 4 && d[..2] == [0xFF, 0xF1]).then(|| usize::from(d[2])),
            fixed: |_| 0,
            frame_ns: |_| Some(1000),
            min_frame: 4,
            unframed: true,
        },
    );
    let mut frame = [0u8; 16];
    frame[..4].copy_from_slice(&[0xFF, 0xF1, 0x10, 0x00]);
    af.veto_end = Some(16);
    let pes = PesPacket {
        source: None,
        pid: 0x1100,
        pts: Some(0),
        dts: None,
        data: frame.repeat(2),
        discontinuity: true,
    };
    let frames = af.parse(&pes, 4, |d| {
        (d[..2] == [0xFF, 0xF1]).then_some(Header {
            bytes: 16,
            skip: 0,
            samples: 1,
            rate: 1_000_000,
        })
    });
    assert_eq!(frames.len(), 2);
}

// Work bound: a buffer dense in long false headers must not be searched once per header.
#[test]
fn twin_search_work_is_bounded() {
    use crate::mux::codec::CodecParser;
    let data = [0xFF, 0xF1, 0x50, 0x80, 0xFF, 0xFF, 0xFC].repeat(9000);
    let len = data.len();
    let mut parser = crate::mux::codec::adts::AdtsParser::new();
    TWIN_BYTES.with(|c| c.set(0));
    parser.parse(&PesPacket {
        source: None,
        pid: 0x1100,
        pts: Some(0),
        dts: None,
        data,
        discontinuity: false,
    });
    let searched = TWIN_BYTES.with(|c| c.get());
    assert!(searched > 0, "the fixture must reach the twin search");
    assert!(
        searched <= 4 * len + 64 * 1024,
        "{searched} bytes searched for {len} fed"
    );
}

// An ADTS frame of `len` bytes at sampling frequency index `rate`, no CRC.
fn adts(len: usize, rate: u8) -> Vec<u8> {
    let mut f = vec![0u8; len];
    f[..7].copy_from_slice(&[
        0xFF,
        0xF1,
        0x40 | (rate << 2),
        0x80 | (len >> 11) as u8,
        (len >> 3) as u8,
        ((len & 7) << 5) as u8 | 0x1F,
        0xFC,
    ]);
    f
}

fn packet(data: Vec<u8>, pts: Option<i64>) -> PesPacket {
    PesPacket {
        source: None,
        pid: 0x1100,
        pts,
        dts: None,
        data,
        discontinuity: false,
    }
}

// Work bound: a lock waiting for a timestamp is not searched again for each small packet.
#[test]
fn a_lock_waiting_for_a_timestamp_is_not_searched_again() {
    use crate::mux::codec::CodecParser;
    use crate::mux::codec::pesbuf::MARK_WORK;
    use crate::mux::codec::pts_to_ns;
    // 1024 samples at 48 kHz in 90 kHz ticks.
    const SLOT: i64 = 1920;
    let good = adts(400, 3);
    // Index 13 is reserved: the second frame is damaged.
    let first = [good.clone(), adts(400, 13), good.repeat(2)].concat();
    let trickle = good.repeat(10);
    let fed = first.len() + trickle.len() + good.len();
    let packets = 2 + trickle.len();

    let mut parser = crate::mux::codec::adts::AdtsParser::new();
    MARK_WORK.with(|c| c.set(0));
    TWIN_BYTES.with(|c| c.set(0));
    let mut f = parser.parse(&packet(first, Some(0)));
    for &b in &trickle {
        f.extend(parser.parse(&packet(vec![b], None)));
    }
    f.extend(parser.parse(&packet(good, Some(14 * SLOT))));
    f.extend(parser.flush());
    let work = MARK_WORK.with(|c| c.get());
    let searched = TWIN_BYTES.with(|c| c.get());

    let slots: Vec<i64> = [0].into_iter().chain(2..=14).collect();
    assert_eq!(f.len(), slots.len());
    for (frame, slot) in f.iter().zip(slots) {
        let off = frame.pts_ns - pts_to_ns(slot * SLOT);
        assert!(off.abs() <= 16, "slot {slot} is {off} ns off");
    }
    assert!(work <= 32 * packets, "{work} marks for {packets} packets");
    assert!(
        searched <= 4 * fed + 64 * 1024,
        "{searched} bytes searched for {fed} fed"
    );
}

// Work bound: headers that are placed and then refused must not each walk the held bytes.
#[test]
fn lock_placement_work_is_bounded() {
    use crate::mux::codec::CodecParser;
    let good = adts(400, 4);
    // A CRC and several raw data blocks: sized, but refused.
    let refused = [0xFF, 0xF0, 0x50, 0x80, 0x01, 0x3F, 0xFD, 0, 0].repeat(3000);
    let fed = 3 * good.len() + refused.len();
    let mut parser = crate::mux::codec::adts::AdtsParser::new();
    WALKED.with(|c| c.set(0));
    parser.parse(&packet(good.repeat(2), Some(0)));
    parser.parse(&packet(refused, None));
    parser.parse(&packet(good, Some(90_000)));
    let walked = WALKED.with(|c| c.get());
    assert!(walked > 0, "the fixture must reach the walk");
    assert!(
        walked <= 64 * fed + 64 * 1024,
        "{walked} bytes walked for {fed} fed"
    );
}

#[test]
fn lost_slots_are_claimed_once() {
    let mut af = AudioFrames::new(
        "test",
        SyncSpec {
            mask: 0xf0,
            frame_len: |_| None,
            fixed: |_| 0,
            frame_ns: |_| None,
            min_frame: 7,
            unframed: true,
        },
    );
    af.last_frame = Some((100, 1000));
    af.unpinned = (6993, 0);
    for _ in 0..2 {
        let r = Resync {
            skipped: 7,
            start: Some(0),
            advance: true,
            mid: None,
        };
        let p = af.count(&r, 1_000_000, false, 1000);
        af.end_run(0, p);
    }
    // No more than the bytes of both runs hold.
    let dropped = af.dropped_frames();
    assert!(dropped <= 7007 / 7 + 2, "{dropped}");
}

// Work bound: sizing a free-format header is a search of its own, and is charged as one.
#[test]
fn twin_search_charges_free_format_headers() {
    use crate::mux::codec::CodecParser;
    let mut data = Vec::new();
    // One free-format header in 43 units. The same kind comes back after 18 * 43 * 6 = 4644 bytes,
    // past the longest frame, so each search runs its full length.
    for i in 0..10_000usize {
        data.extend_from_slice(&[0xFF, 0xE5, 0xEA]);
        if i % 43 != 0 {
            data.extend_from_slice(&[0; 3]);
            continue;
        }
        let k = i / 43 % 18;
        let (version, bare, rate) = ([0u8, 2, 3][k % 3], (k / 3 % 2) as u8, (k / 6) as u8);
        data.extend_from_slice(&[0xFF, 0xE0 | version << 3 | 0b10 << 1 | bare, rate << 2]);
    }
    let len = data.len();
    let mut parser = crate::mux::codec::mpegaudio::MpegAudioParser::new();
    let mut pes = packet(data, Some(0));
    pes.discontinuity = true;
    TWIN_BYTES.with(|c| c.set(0));
    parser.parse(&pes);
    let searched = TWIN_BYTES.with(|c| c.get());
    assert!(searched > 0, "the fixture must reach the twin search");
    assert!(
        searched <= 4 * len + 64 * 1024,
        "{searched} bytes searched for {len} fed"
    );
}

// Work bound: a crafted run of long lengths that end on no sync is searched within a budget.
#[test]
fn false_length_search_work_is_bounded() {
    // A framed-only stream also pays for the searches a free-format header would take.
    for unframed in [true, false] {
        search_within_budget(unframed);
    }
}

fn search_within_budget(unframed: bool) {
    let mut data = Vec::new();
    // Two 6-byte frames and one header stating 8000 bytes, in 440 stream keys in turn.
    for g in 0..11_200u32 {
        let k = ((g % 440) as u16).to_be_bytes();
        for len in [6u16, 6, 8000] {
            let len = len.to_be_bytes();
            data.extend_from_slice(&[0xFF, 0xF1, k[0], k[1], len[0], len[1]]);
        }
    }
    let len = data.len();
    let mut af = AudioFrames::new(
        "test",
        SyncSpec {
            mask: 0xf0,
            frame_len: |d| {
                (d.len() >= 6 && d[..2] == [0xFF, 0xF1])
                    .then(|| usize::from(u16::from_be_bytes([d[4], d[5]])))
            },
            fixed: |d| u32::from(u16::from_be_bytes([d[2], d[3]])),
            frame_ns: |_| Some(1000),
            min_frame: 6,
            unframed,
        },
    );
    let pes = PesPacket {
        source: None,
        pid: 0x1100,
        pts: Some(0),
        dts: None,
        data,
        discontinuity: false,
    };
    LENGTH_BYTES.with(|c| c.set(0));
    af.parse(&pes, 6, |d| {
        (d.len() >= 6).then(|| Header {
            bytes: usize::from(u16::from_be_bytes([d[4], d[5]])),
            skip: 0,
            samples: 1,
            rate: 1_000_000,
        })
    });
    let searched = LENGTH_BYTES.with(|c| c.get());
    assert!(searched > 0, "the fixture must reach the length search");
    assert!(
        searched <= 4 * len + 64 * 1024,
        "{searched} bytes searched for {len} fed, unframed {unframed}"
    );
}
