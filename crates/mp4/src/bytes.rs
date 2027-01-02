//! Integers out of a byte slice. The plain readers panic past the end, as an index does; the
//! `_at` one answers `None`.

#[inline]
fn take<const N: usize>(b: &[u8], o: usize) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&b[o..o + N]);
    out
}

#[inline]
pub(crate) fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes(take(b, o))
}

#[inline]
pub(crate) fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes(take(b, o))
}

#[inline]
pub(crate) fn be64(b: &[u8], o: usize) -> u64 {
    u64::from_be_bytes(take(b, o))
}

#[inline]
pub(crate) fn be32_at(b: &[u8], o: usize) -> Option<u32> {
    b.get(o..)?.first_chunk().copied().map(u32::from_be_bytes)
}
