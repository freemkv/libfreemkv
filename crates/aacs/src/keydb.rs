//! A key file (`KEYDB.cfg`) that you have: its keys for every disc, and those for one disc.

use crate::types::{DeviceKey, HostCert};
use std::io::{self, BufRead, Read};

/// The keys of a key file that are of use for one disc. [`KeyDb::read`] adds those of a file.
#[derive(Default)]
pub struct KeyDb {
    pub device_keys: Vec<DeviceKey>,
    pub processing_keys: Vec<[u8; 16]>,
    /// Host certificates for the login to a drive (`login`), in the order of the file.
    pub host_certs: Vec<HostCert>,
    /// The last entry for the disc; one that comes later takes the place of one before it.
    pub disc: Option<DiscKeys>,
}

/// An entry for one disc.
#[derive(Default)]
pub struct DiscKeys {
    /// `M`
    pub media_key: Option<[u8; 16]>,
    /// `I`
    pub volume_id: Option<[u8; 16]>,
    /// `V`
    pub volume_key: Option<[u8; 16]>,
    /// `U`: numbers from 1 and their keys, in the order of the file.
    pub unit_keys: Vec<(u32, [u8; 16])>,
    /// `T`: the title keys of an HD DVD, in the same form.
    pub title_keys: Vec<(u32, [u8; 16])>,
}

// Print no key.
impl std::fmt::Debug for KeyDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyDb")
            .field("device_keys", &self.device_keys.len())
            .field("processing_keys", &self.processing_keys.len())
            .field("host_certs", &self.host_certs.len())
            .field("disc", &self.disc)
            .finish()
    }
}

impl std::fmt::Debug for DiscKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscKeys")
            .field("media_key", &self.media_key.is_some())
            .field("volume_id", &self.volume_id.is_some())
            .field("volume_key", &self.volume_key.is_some())
            .field("unit_keys", &self.unit_keys.len())
            .field("title_keys", &self.title_keys.len())
            .finish()
    }
}

// The longest entry that is read whole: longer than any with real keys. The rest of a longer one
// is read as lines of its own.
const MAX_LINE: u64 = 1 << 20;

impl KeyDb {
    /// Adds the keys of `file`; of the entries for discs only those for `disc`, the hash of its key
    /// file ([`crate::inf::disc_hash`]). A line that is none of the format is passed over.
    pub fn read(&mut self, mut file: impl BufRead, disc: &[u8; 20]) -> io::Result<()> {
        let mut line = Vec::new();
        while next_line(&mut file, &mut line)? {
            self.line(&String::from_utf8_lossy(&line), disc);
        }
        Ok(())
    }

    fn line(&mut self, line: &str, disc: &[u8; 20]) {
        let line = line.trim_start_matches('\u{feff}').trim();
        if let Some(fields) = line.strip_prefix('|') {
            self.global_keys(fields);
        } else if let Some((id, rest)) = line.split_once('=')
            && bytes::<20>(id) == Some(*disc)
        {
            self.disc = Some(DiscKeys::parse(rest));
        }
    }

    // A line of keys or certificates for every disc, after its first bar.
    fn global_keys(&mut self, fields: &str) {
        let mut fields = without_comment(fields).split('|').map(str::trim);
        let tag = fields.next().unwrap_or_default();
        if tag.eq_ignore_ascii_case("PK") {
            self.processing_keys.extend(fields.next().and_then(bytes));
        } else if tag.eq_ignore_ascii_case("DK") {
            self.device_keys.extend(device_key(fields));
        } else if tag.eq_ignore_ascii_case("HC") {
            self.host_certs.extend(host_cert(fields));
        }
    }

    /// Adds the keys of `file`, a list with a processing key at the start of each line.
    pub fn read_processing_keys(&mut self, file: impl BufRead) -> io::Result<()> {
        for line in file.split(b'\n') {
            let line = line?;
            self.processing_keys.extend(bytes_at_start(&line));
        }
        Ok(())
    }

    /// Adds the host certificate of `file`: its private key on the first line, and the certificate
    /// itself on the second.
    pub fn read_host_cert(&mut self, file: impl BufRead) -> io::Result<()> {
        let mut lines = file.split(b'\n');
        let mut line = || lines.next().transpose().map(Option::unwrap_or_default);
        let (private_key, certificate) = (line()?, line()?);
        let cert = bytes_at_start(&private_key).zip(bytes_at_start(&certificate));
        self.host_certs.extend(cert.map(aacs1_cert));
        Ok(())
    }
}

// Reads the next line into `line`, with those after it that a backslash at the end joins to it.
// `false` at the end of the file.
fn next_line(file: &mut impl BufRead, line: &mut Vec<u8>) -> io::Result<bool> {
    line.clear();
    loop {
        let room = MAX_LINE.saturating_sub(line.len() as u64);
        if file.by_ref().take(room).read_until(b'\n', line)? == 0 {
            return Ok(!line.is_empty());
        }
        while let Some(b'\n' | b'\r') = line.last() {
            line.pop();
        }
        if line.last() != Some(&b'\\') {
            return Ok(true);
        }
        // A blank in its place: it parts two words, and a long run of them still comes to an end.
        line.pop();
        line.push(b' ');
    }
}

// `DEVICE_KEY 0x.. | DEVICE_NODE 0x.. | KEY_UV 0x.. | KEY_U_MASK_SHIFT 0x..`. A key without its
// last two fields is of no use: nothing says where in the tree it is.
fn device_key<'a>(fields: impl Iterator<Item = &'a str>) -> Option<DeviceKey> {
    let (mut key, mut node, mut place, mut shift) = (None, None, None, None);
    for field in fields {
        let (name, value) = field.split_once(|c: char| c.is_ascii_whitespace())?;
        let number = || u32::from_str_radix(strip_0x(value.trim()), 16).ok();
        match name.to_ascii_uppercase().as_str() {
            "DEVICE_KEY" => key = bytes(value),
            "DEVICE_NODE" => node = number(),
            "KEY_UV" => place = number(),
            "KEY_U_MASK_SHIFT" => shift = number(),
            _ => return None,
        }
    }
    Some(DeviceKey {
        key: key?,
        node: node?.try_into().ok()?,
        uv: place.filter(|&place| place != 0)?,
        u_mask_shift: shift?.try_into().ok()?,
    })
}

// `HOST_PRIV_KEY 0x.. | HOST_CERT 0x..`. What else a file has there is of no use for the login.
fn host_cert<'a>(fields: impl Iterator<Item = &'a str>) -> Option<HostCert> {
    let (mut private_key, mut certificate) = (None, None);
    for field in fields {
        let (name, value) = field
            .split_once(|c: char| c.is_ascii_whitespace())
            .unwrap_or_default();
        match name.to_ascii_uppercase().as_str() {
            "HOST_PRIV_KEY" => private_key = bytes(value),
            "HOST_CERT" => certificate = bytes(value),
            _ => {}
        }
    }
    Some(aacs1_cert((private_key?, certificate?)))
}

fn aacs1_cert((private_key, certificate): ([u8; 20], [u8; 92])) -> HostCert {
    HostCert {
        private_key,
        certificate: certificate.to_vec(),
        private_key_v2: None,
        certificate_v2: None,
    }
}

impl DiscKeys {
    // `title | TAG | value | TAG | value | value ...`. A value that does not parse is left out.
    fn parse(rest: &str) -> Self {
        let mut keys = DiscKeys::default();
        // The title can hold anything but a bar.
        let fields = rest.split_once('|').map_or("", |(_, fields)| fields);
        let mut tag = b' ';
        for field in without_comment(fields).split('|').map(str::trim) {
            if let [letter @ (b'a'..=b'z' | b'A'..=b'Z')] = field.as_bytes() {
                tag = letter.to_ascii_uppercase();
                continue;
            }
            match tag {
                b'M' => keys.media_key = bytes(field),
                b'I' => keys.volume_id = bytes(field),
                b'V' => keys.volume_key = bytes(field),
                b'U' => numbered(field, &mut keys.unit_keys),
                b'T' => numbered(field, &mut keys.title_keys),
                _ => {}
            }
        }
        keys
    }
}

// Adds the keys of `1-0x.. 2-0x..` to `keys`. The digits of a key can stand in several parts.
fn numbered(field: &str, keys: &mut Vec<(u32, [u8; 16])>) {
    let mut next: Option<(u32, String)> = None;
    let mut add = |entry: Option<(u32, String)>| {
        keys.extend(entry.and_then(|(number, digits)| Some((number, bytes(&digits)?))));
    };
    let words = field.split(|c: char| c == '-' || c.is_ascii_whitespace());
    for word in words.filter(|w| !w.is_empty()) {
        if let Ok(number) = word.parse() {
            add(next.replace((number, String::new())));
        } else if let Some((_, digits)) = &mut next {
            digits.push_str(strip_0x(word));
        }
    }
    add(next);
}

fn without_comment(line: &str) -> &str {
    line.split(';').next().unwrap_or_default()
}

fn strip_0x(digits: &str) -> &str {
    let rest = digits.strip_prefix("0x");
    rest.or_else(|| digits.strip_prefix("0X")).unwrap_or(digits)
}

// The `N` bytes that a line of a list starts with, whatever comes after them.
fn bytes_at_start<const N: usize>(line: &[u8]) -> Option<[u8; N]> {
    let digits = line.trim_ascii_start().get(..2 * N)?;
    bytes(std::str::from_utf8(digits).ok()?)
}

// `N` bytes in hexadecimal digits, in one part or in several with a `0x` each.
fn bytes<const N: usize>(text: &str) -> Option<[u8; N]> {
    let mut out = [0u8; N];
    let mut count = 0;
    for c in text
        .split_ascii_whitespace()
        .flat_map(|part| strip_0x(part).chars())
    {
        let digit = c.to_digit(16)? as u8;
        let byte = out.get_mut(count / 2)?;
        *byte = (*byte << 4) | digit;
        count += 1;
    }
    (count == 2 * N).then_some(out)
}

#[cfg(test)]
#[path = "keydb_tests.rs"]
mod tests;
