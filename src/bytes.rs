//! Fixed-width integers out of a byte slice; a read past the end panics, as an index does.

#[inline]
fn take<const N: usize>(b: &[u8], o: usize) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&b[o..o + N]);
    out
}

#[inline]
pub(crate) fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(take(b, o))
}

#[inline]
pub(crate) fn le64(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(take(b, o))
}
