//! A frame header's length is the sender's claim, not a size to allocate.

#![cfg(feature = "rip")]

#[allow(dead_code)]
#[path = "../benches/common/alloc.rs"]
mod alloc;

#[global_allocator]
static ALLOCATOR: alloc::Counting = alloc::Counting;

#[test]
fn a_truncated_frame_does_not_allocate_its_declared_length() {
    // A header declaring 64 MiB, with 10 bytes after it.
    let mut buf = Vec::new();
    buf.push(0u8); // track
    buf.extend_from_slice(&0i64.to_le_bytes()); // pts
    buf.push(0u8); // keyframe
    buf.extend_from_slice(&u64::MAX.to_le_bytes()); // duration None sentinel
    buf.extend_from_slice(&(64 * 1024 * 1024u32).to_le_bytes()); // len
    buf.extend_from_slice(&[0xAB; 10]);
    let mut src = std::io::Cursor::new(buf);
    let (_, requested, result) = alloc::measure(|| libfreemkv::PesFrame::deserialize(&mut src));
    assert!(result.is_err(), "a truncated body is an error");
    assert!(requested < 4 * 1024 * 1024, "requested {requested} bytes");
}
