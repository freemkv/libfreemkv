//! Integers out of a byte slice, `None` past its end.

#[inline]
fn take_at<const N: usize>(b: &[u8], o: usize) -> Option<[u8; N]> {
    b.get(o..)?.first_chunk().copied()
}

#[inline]
pub(crate) fn be16_at(b: &[u8], o: usize) -> Option<u16> {
    take_at(b, o).map(u16::from_be_bytes)
}

#[inline]
pub(crate) fn be32_at(b: &[u8], o: usize) -> Option<u32> {
    take_at(b, o).map(u32::from_be_bytes)
}
