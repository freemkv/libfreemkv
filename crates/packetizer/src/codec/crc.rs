//! Bit-exact CRC helpers shared by the audio codec decodability gates.
//!
//! Each matches the CRC defined by its format's bitstream specification, so a
//! frame these routines flag as a CRC mismatch is exactly the frame a
//! spec-conformant decoder would reject. All are MSB-first (non-reflected),
//! init 0, no final XOR. `crc16_ansi` runs to the end of the frame, trailing CRC
//! included (AC-3: from behind the syncword), and is zero for a good one.
//! `crc16_mlp` covers only a prefix:
//! `truehd::mlp_major_sync_crc_ok` finishes it against the stored check word.

// Byte tables for an MSB-first CRC-16 with polynomial `poly`: `[k][i]` is the CRC register
// after the byte `i` and `k` zero bytes, so eight lookups advance it by eight bytes.
const fn crc16_tables(poly: u16) -> [[u16; 256]; 8] {
    let mut tables = [[0u16; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = (i as u16) << 8;
        let mut k = 0;
        while k < 8 {
            let mut bit = 0;
            while bit < 8 {
                crc = if crc & 0x8000 != 0 {
                    (crc << 1) ^ poly
                } else {
                    crc << 1
                };
                bit += 1;
            }
            tables[k][i] = crc;
            k += 1;
        }
        i += 1;
    }
    tables
}

static CRC16_ANSI: [[u16; 256]; 8] = crc16_tables(0x8005);
static CRC16_MLP: [[u16; 256]; 8] = crc16_tables(0x002D);

fn crc16_with(t: &[[u16; 256]; 8], data: &[u8]) -> u16 {
    let (words, rest) = data.as_chunks::<8>();
    let crc = words.iter().fold(0u16, |crc, w| {
        let [hi, lo] = crc.to_be_bytes();
        t[7][usize::from(w[0] ^ hi)]
            ^ t[6][usize::from(w[1] ^ lo)]
            ^ t[5][usize::from(w[2])]
            ^ t[4][usize::from(w[3])]
            ^ t[3][usize::from(w[4])]
            ^ t[2][usize::from(w[5])]
            ^ t[1][usize::from(w[6])]
            ^ t[0][usize::from(w[7])]
    });
    rest.iter().fold(crc, |crc, &b| {
        (crc << 8) ^ t[0][usize::from((crc >> 8) as u8 ^ b)]
    })
}

// CRC-16/ANSI (CRC-16/BUYPASS): poly 0x8005, init 0, MSB-first, no
// reflection, no final XOR. Used by AC-3/E-AC-3 frame-CRC (ETSI TS 102 366)
// and FLAC frame footer; MPEG-audio/AAC-ADTS don't verify their optional CRC.
pub(crate) fn crc16_ansi(data: &[u8]) -> u16 {
    crc16_with(&CRC16_ANSI, data)
}

// CRC-16, poly 0x002D, init 0, MSB-first — MLP/TrueHD major-sync checksum. Emits bytes in
// reversed order vs a standard little-endian CRC readout.
pub(crate) fn crc16_mlp(data: &[u8]) -> u16 {
    crc16_with(&CRC16_MLP, data)
}

#[cfg(test)]
#[path = "crc_tests.rs"]
mod tests;
