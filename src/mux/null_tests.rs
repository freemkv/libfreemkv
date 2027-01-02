use super::*;
use crate::packetizer::FrameSink;
use crate::test_util::parts::pes_frame;

/// Verify NullStream routes through the `Stream` trait object cleanly.
#[test]
fn stream_via_dyn_object_writes_and_finishes() {
    let mut sink: Box<dyn FrameSink> = Box::new(NullStream);

    let frame = pes_frame(0, 0, true, vec![0x01, 0x02, 0x03]);
    sink.write(&frame).unwrap();
    sink.finish().unwrap();
}

/// finish() must be idempotent and safe to call repeatedly — a benchmark
/// driver may finish more than once. Each must be Ok(()), and writes
/// after finish must still succeed (NullStream has no terminal state).
#[test]
fn finish_is_idempotent_and_write_after_finish_ok() {
    let mut sink = NullStream;
    sink.finish().unwrap();
    sink.finish().unwrap();
    let frame = crate::packetizer::Frame {
        duration_ns: Some(1000),
        ..pes_frame(3, 42, false, vec![0xFF; 4096])
    };
    // Discard-sink contract: write always returns Ok regardless of frame
    // size, track index, or post-finish state.
    sink.write(&frame).unwrap();
}
