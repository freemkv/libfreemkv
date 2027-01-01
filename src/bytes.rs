//! Fixed-width integers out of a byte slice. The plain readers panic past the end, as an index
//! does; the `_at` ones answer `None`.

#[inline]
fn take<const N: usize>(b: &[u8], o: usize) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&b[o..o + N]);
    out
}

#[inline]
fn take_at<const N: usize>(b: &[u8], o: usize) -> Option<[u8; N]> {
    b.get(o..)?.first_chunk().copied()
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

#[inline]
pub(crate) fn be16_at(b: &[u8], o: usize) -> Option<u16> {
    take_at(b, o).map(u16::from_be_bytes)
}

#[inline]
pub(crate) fn be32_at(b: &[u8], o: usize) -> Option<u32> {
    take_at(b, o).map(u32::from_be_bytes)
}
