//! A file to read and seek in.

use crate::error::Error;
use crate::{AbsExtent, SECTOR_BYTES, SECTOR_BYTES_U64, SectorRead, read_up_to_bad};
use std::io::{self, Read, Seek, SeekFrom};

/// A file on the disc, from [`UdfFs::open`](crate::UdfFs::open) or over a reader of your own. Holds
/// one sector.
pub struct File<R> {
    reader: R,
    map: FileMap,
    pos: u64,
    sector: [u8; SECTOR_BYTES],
    // Which sector of the file `sector` holds.
    held: Option<u64>,
}

/// Where the bytes of a file are, from [`UdfFs::file_map`](crate::UdfFs::file_map). It holds no
/// reader, so a program can read many files of one disc at the same time.
#[derive(Debug, Clone)]
pub struct FileMap {
    size: u64,
    link: bool,
    data: Data,
}

// Where a file's bytes are: in its File Entry, or in runs of sectors, each by its first sector of
// the file and its place on the disc. A run without one was never recorded and reads as zeros.
#[derive(Debug, Clone)]
pub(crate) enum Data {
    Inline(Vec<u8>),
    // The last run has no place: nothing is recorded there.
    Runs(Vec<(u64, Option<u32>)>),
}

impl FileMap {
    pub(crate) fn new(size: u64, link: bool, data: Data) -> Self {
        FileMap { size, link, data }
    }

    /// The size of the file in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Whether it is a symbolic link, whose bytes are a path and not a file's.
    pub fn is_link(&self) -> bool {
        self.link
    }

    /// The extents that hold the file, in whole sectors, as far as the disc has any for it. An
    /// unrecorded one has no place of its own: 0.
    pub fn extents(&self) -> Vec<AbsExtent> {
        let Data::Runs(runs) = &self.data else {
            return Vec::new();
        };
        let extent = |run: &[(u64, Option<u32>)]| AbsExtent {
            lba: run[0].1.unwrap_or(0),
            // One extent is shorter than 2^30 bytes.
            len: ((run[1].0 - run[0].0) * SECTOR_BYTES_U64) as u32,
            recorded: run[0].1.is_some(),
        };
        runs.windows(2).map(extent).collect()
    }

    /// The bytes of a file that is stored in its File Entry and so has no sectors of its own.
    pub fn inline(&self) -> Option<&[u8]> {
        match &self.data {
            Data::Inline(bytes) => Some(bytes),
            Data::Runs(_) => None,
        }
    }

    /// The disc sector that holds sector `sector` of the file; `None` when none does.
    pub fn lba(&self, sector: u64) -> Option<u32> {
        let (into, start, _) = self.run(sector)?;
        start?.checked_add(u32::try_from(into).ok()?)
    }

    /// Reads whole sectors of the file from `sector` on, as many as fit in `buf`, and returns their
    /// bytes: fewer at the end of the file, and before a sector that does not read. `Err` when that
    /// is the first one. What was never recorded is zeros.
    pub fn read_sectors<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        sector: u64,
        buf: &mut [u8],
    ) -> io::Result<usize> {
        let end = self.size.div_ceil(SECTOR_BYTES_U64);
        let mut done = 0;
        loop {
            let at = sector.saturating_add((done / SECTOR_BYTES) as u64);
            let room = ((buf.len() - done) / SECTOR_BYTES) as u64;
            let Some((_, start, left)) = self.run(at).filter(|_| at < end && room > 0) else {
                return Ok(done);
            };
            let sectors = left.min(end - at).min(room) as usize;
            let part = &mut buf[done..done + sectors * SECTOR_BYTES];
            let read = match (start, self.lba(at)) {
                (None, _) => {
                    part.fill(0);
                    Ok(part.len())
                }
                (_, Some(lba)) => read_up_to_bad(reader, lba, part),
                // The run passes the last sector number a disc can have.
                (Some(start), None) => Err(damaged(start)),
            };
            match read {
                // The source gave less than a sector: it ends here.
                Ok(..SECTOR_BYTES) => return Ok(done),
                Ok(n) => done += n / SECTOR_BYTES * SECTOR_BYTES,
                Err(e) if done == 0 => return Err(e),
                Err(_) => return Ok(done),
            }
        }
    }

    // The run that holds `sector`: how far into it that is, its place, and the sectors left in it.
    fn run(&self, sector: u64) -> Option<(u64, Option<u32>, u64)> {
        let Data::Runs(runs) = &self.data else {
            return None;
        };
        let next = runs.partition_point(|r| r.0 <= sector);
        let (first, start) = *runs.get(next.checked_sub(1)?)?;
        let left = runs.get(next).map_or(u64::MAX, |r| r.0 - sector);
        Some((sector - first, start, left))
    }
}

fn damaged(lba: u32) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, Error::Damaged { lba })
}

impl<R> File<R> {
    /// The file that is where `map` says, read through `reader`.
    pub fn new(reader: R, map: FileMap) -> Self {
        File {
            reader,
            map,
            pos: 0,
            sector: [0; SECTOR_BYTES],
            held: None,
        }
    }

    /// Where the file is on the disc.
    pub fn map(&self) -> &FileMap {
        &self.map
    }
}

impl<R: SectorRead> Read for File<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.map.size.saturating_sub(self.pos)).unwrap_or(usize::MAX);
        let want = buf.len().min(left);
        if want == 0 {
            return Ok(0);
        }
        let sector = self.pos / SECTOR_BYTES_U64;
        let at = (self.pos % SECTOR_BYTES_U64) as usize;
        let n = match &self.map.data {
            Data::Inline(bytes) => {
                let at = usize::try_from(self.pos).ok();
                let held = at.and_then(|at| bytes.get(at..)).unwrap_or_default();
                let n = held.len().min(want);
                buf[..n].copy_from_slice(&held[..n]);
                // The entry holds less than the size it states.
                buf[n..want].fill(0);
                want
            }
            // With room for it, the file's last sector comes whole in the same read.
            Data::Runs(_) if at == 0 && buf.len() >= SECTOR_BYTES => {
                let whole = left.div_ceil(SECTOR_BYTES).saturating_mul(SECTOR_BYTES);
                let most = buf.len().min(whole);
                load(&mut self.reader, &self.map, sector, &mut buf[..most])?.min(want)
            }
            Data::Runs(_) => {
                if self.held != Some(sector) {
                    self.held = None;
                    load(&mut self.reader, &self.map, sector, &mut self.sector)?;
                    self.held = Some(sector);
                }
                let n = want.min(SECTOR_BYTES - at);
                buf[..n].copy_from_slice(&self.sector[at..at + n]);
                n
            }
        };
        self.pos += n as u64;
        Ok(n)
    }
}

impl<R> Seek for File<R> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let to = match to {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::End(d) => self.map.size.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        self.pos = to.ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.pos)
    }
}

// [`FileMap::read_sectors`] inside of the file, where no sector is damage. It ends with the run, so
// that a sector that does not read fails one read and not the one before it too.
fn load<R: SectorRead>(
    reader: &mut R,
    map: &FileMap,
    sector: u64,
    buf: &mut [u8],
) -> io::Result<usize> {
    let left = map.run(sector).map_or(0, |run| run.2);
    let most = left.min((buf.len() / SECTOR_BYTES) as u64) as usize * SECTOR_BYTES;
    match map.read_sectors(reader, sector, &mut buf[..most])? {
        0 => Err(damaged(map.lba(sector).unwrap_or(0))),
        n => Ok(n),
    }
}
