//! Integers out of a sector. Those without `_at` panic past its end, as an index does.

#[inline]
fn take<const N: usize>(b: &[u8], o: usize) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&b[o..o + N]);
    out
}

#[inline]
pub(crate) fn le16(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes(take(b, o))
}

#[inline]
pub(crate) fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(take(b, o))
}

#[inline]
pub(crate) fn le64(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(take(b, o))
}

pub(crate) fn be32_at(b: &[u8], o: usize) -> Option<u32> {
    Some(u32::from_be_bytes(*b.get(o..)?.first_chunk()?))
}
