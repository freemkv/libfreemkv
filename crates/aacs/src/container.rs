//! The container that holds one file of an HD DVD's menus: a picture, a font, a sound or a script
//! (`[HD]` §4.4.2, "Encapsulation Formats"). A container is a file of the disc, or one of many in
//! an archive (`.ACA`), which is none itself.
//!
//! [`decrypted_head`] and [`PackCipher::decrypt_after`] make a container with clear data of an
//! encrypted one, of the same size and in the form that the book has for it, so that a player does
//! not decrypt it once more. A content hash is over the encrypted bytes, so it does not fit clear
//! data. [`PackCipher::decrypt_file`] decrypts one in memory for a program that only wants the file
//! in it.

use crate::crypto::{AACS_IV, cbc_decrypt_blocks, cbc_encrypt_blocks};
use crate::hddvd::{FILE_DATA, PackCipher};

/// The bytes that [`Container::parse`] looks at.
pub const START_LEN: usize = 11;
/// The bytes before the data: the start, then the name of the file.
pub const HEAD_LEN: usize = FILE_DATA;
const KIND: usize = 4;
const RESERVED: usize = 5;
const TITLE_KEY_PTR: usize = 6;
const LEN: usize = 7;
const EXTENSION: &[u8] = b".AACS";
// Each hash covers so many encrypted bytes.
const HASHED: u64 = 512;

/// What protects the file in a container.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protection {
    /// Its name and its data are encrypted.
    Encrypted,
    /// The same, and a content hash table has hashes of the encrypted bytes.
    EncryptedHashed,
    /// It is clear; a MAC follows.
    Mac,
    /// It is clear; a content hash table has its hash.
    Hash,
    /// It is clear, but for its name.
    None,
}

/// The start of a container.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Container {
    pub protection: Protection,
    /// A byte of the head that says nothing: 0 in every container made by the book.
    pub reserved: u8,
    /// The number of its Title Key in the Title Key File of the playlist, from 1.
    pub title_key_ptr: u32,
    /// The bytes of its data, from [`HEAD_LEN`] on.
    pub len: u32,
}

impl Container {
    /// The container that starts with `start`. `None` for anything else.
    pub fn parse(start: &[u8]) -> Option<Self> {
        let start = start.get(..START_LEN)?;
        if !start.starts_with(b"AACS") {
            return None;
        }
        let protection = match start[KIND] {
            0x01 => Protection::Encrypted,
            0x11 => Protection::EncryptedHashed,
            0x02 => Protection::Mac,
            0x12 => Protection::Hash,
            0x21 => Protection::None,
            _ => return None,
        };
        let title_key_ptr = start[TITLE_KEY_PTR];
        // A Title Key File has 64 keys. The hash of a clear file needs none.
        if !(1..=64).contains(&title_key_ptr) && protection != Protection::Hash {
            return None;
        }
        Some(Self {
            protection,
            reserved: start[RESERVED],
            title_key_ptr: title_key_ptr.into(),
            len: u32::from_be_bytes(*start[LEN..].first_chunk()?),
        })
    }

    /// Whether the data is encrypted.
    pub fn is_encrypted(&self) -> bool {
        matches!(
            self.protection,
            Protection::Encrypted | Protection::EncryptedHashed
        )
    }

    /// The bytes of the whole container, with what follows its data.
    pub fn size(&self) -> u64 {
        let data = HEAD_LEN as u64 + u64::from(self.len);
        let hashed = data - START_LEN as u64;
        data + match self.protection {
            Protection::Encrypted | Protection::None => 0,
            Protection::EncryptedHashed => 4 * hashed.div_ceil(HASHED),
            Protection::Mac => 16,
            Protection::Hash => 4,
        }
    }

    /// The encrypted bytes, which begin at [`START_LEN`]: whole blocks. What is left stays clear.
    pub fn encrypted_len(&self) -> u64 {
        (HEAD_LEN as u64 + u64::from(self.len) - START_LEN as u64) / 16 * 16
    }
}

/// The head that an encrypted container has once its data is clear: it says so, and its name is
/// encrypted as the book asks for it. `None` when `head` is of no encrypted container, or the name
/// does not come out, so that `key` is not its Title Key.
pub fn decrypted_head(key: &PackCipher, head: &[u8; HEAD_LEN]) -> Option<[u8; HEAD_LEN]> {
    if !Container::parse(head)?.is_encrypted() {
        return None;
    }
    let mut head = *head;
    head[KIND] = 0x21;
    let name = &mut head[START_LEN..];
    cbc_decrypt_blocks(&key.0, name);
    let end = name.iter().position(|&b| b == 0)?;
    let (given, padding) = name.split_at_mut(end);
    let stem = end.checked_sub(EXTENSION.len()).filter(|stem| *stem > 0)?;
    let extension = &mut given[stem..];
    if !extension.eq_ignore_ascii_case(EXTENSION) || padding.iter().any(|&b| b != 0) {
        return None;
    }
    // "The filename must not have the ".AACS" extension."
    extension.fill(0);
    cbc_encrypt_blocks(&key.0, name);
    Some(head)
}

impl PackCipher {
    /// Decrypts whole blocks of 16 bytes in place, which follow the encrypted block `before`.
    pub fn decrypt_after(&self, before: &[u8; 16], blocks: &mut [u8]) {
        cbc_decrypt_blocks(&self.0, blocks);
        // That took them for the first ones.
        let first = blocks.iter_mut().zip(AACS_IV.iter().zip(before));
        first.for_each(|(byte, (iv, before))| *byte ^= iv ^ before);
    }
}

#[cfg(test)]
#[path = "container_tests.rs"]
mod tests;
