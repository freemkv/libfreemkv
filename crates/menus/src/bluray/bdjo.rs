//! The BD-J objects `/BDMV/BDJO/*.bdjo`: which Java programs a title runs, and from which jars. Of
//! the whole file only its Application Management Table is read.

use crate::bytes::be16;

/// One Java program of a title.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BdjoApp {
    /// `application_control_code`: 1 = AUTOSTART, 2 = PRESENT.
    pub control_code: u8,
    /// `base_directory`: the primary jar ("00000" is `/BDMV/JAR/00000.jar`), optionally followed
    /// by a directory inside it ("00000/app").
    pub base_directory: String,
    /// `classpath_extension`: further `;`-separated classpath entries, or empty. "/00002/dir" is
    /// a directory in another jar; without the leading "/" it is one in the base jar.
    pub classpath_extension: String,
    /// `initial_class`: the full name of the class it starts with, such as
    /// "com.studio.MainXlet".
    pub initial_class: String,
}

impl BdjoApp {
    /// Whether it starts with the title.
    pub fn is_autostart(&self) -> bool {
        self.control_code == AUTOSTART
    }

    /// The jars of its classpath, `base_directory`'s first, each once: the `<id>` of
    /// `/BDMV/JAR/<id>.jar`. The first five characters of a path name the jar, the rest is a
    /// directory in it. A shorter path names no jar.
    pub fn jar_ids(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        // An entry without a leading "/" is a directory in the base jar: no further jar.
        let others = self
            .classpath_extension
            .split(';')
            .filter_map(|part| part.trim().strip_prefix('/'));
        for path in std::iter::once(self.base_directory.trim()).chain(others) {
            if let Some(id) = jar_of(path)
                && !out.contains(&id)
            {
                out.push(id);
            }
        }
        out
    }
}

// The jar a classpath names: its first five characters.
fn jar_of(path: &str) -> Option<String> {
    let id: String = path.chars().take(5).collect();
    (id.chars().count() == 5).then_some(id)
}

const AUTOSTART: u8 = 1;

/// Parses a `.bdjo` file as far as its Application Management Table: the applications in the order
/// of the file, or `None` when it is damaged or cut short.
pub fn parse(data: &[u8]) -> Option<Vec<BdjoApp>> {
    let mut r = Fields(data);
    if r.take(4)? != b"BDJO" {
        return None;
    }
    // The version, which a newer file may raise, and the table of section addresses: the sections
    // follow in order.
    r.skip(4 + 40)?;

    // TerminalInfo: length, font, and five bytes of flags.
    r.skip(4 + 5 + 5)?;

    // AppCacheInfo: each item has a type, a name, a language code and padding.
    r.skip(4)?;
    let items = r.byte()?;
    r.skip(1 + usize::from(items) * 12)?;

    // AccessiblePlaylists: 11 bits of count, then flags; each is a name and padding.
    r.skip(4)?;
    let playlists = r.u16()? >> 5;
    r.skip(2 + usize::from(playlists) * 6)?;

    // ApplicationManagementTable
    r.skip(4)?;
    let apps = r.byte()?;
    r.skip(1)?;
    (0..apps).map(|_| parse_app(&mut r)).collect()
}

fn parse_app(r: &mut Fields<'_>) -> Option<BdjoApp> {
    let control_code = r.byte()?;
    // Type, organization, application, and the descriptor's tag and length.
    r.skip(1 + 4 + 2 + 10)?;
    // The profiles: 4 bits of count, then padding.
    let profiles = r.u16()? >> 12;
    // Six bytes each, then priority, binding and visibility.
    r.skip(usize::from(profiles) * 6 + 2)?;
    // The names in all languages, padded to an even length.
    let names = usize::from(r.u16()?);
    r.skip(names.next_multiple_of(2))?;
    // The icon's place and flags.
    r.string()?;
    r.skip(2)?;
    let app = BdjoApp {
        control_code,
        base_directory: r.string()?,
        classpath_extension: r.string()?,
        initial_class: r.string()?,
    };
    // The parameters.
    r.string()?;
    Some(app)
}

// The rest of the file, read from the front. `None` past its end.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }

    fn skip(&mut self, n: usize) -> Option<()> {
        self.take(n).map(|_| ())
    }

    fn byte(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| be16(b, 0))
    }

    // A length byte and as many of Latin-1, padded to an even length together. Trailing NULs go.
    fn string(&mut self) -> Option<String> {
        let len = usize::from(self.byte()?);
        let text = self.take(len)?;
        self.skip(1 - len % 2)?;
        let text: String = text.iter().map(|&b| char::from(b)).collect();
        Some(text.trim_end_matches('\0').to_string())
    }
}

#[cfg(test)]
#[path = "bdjo_tests.rs"]
mod tests;
