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
