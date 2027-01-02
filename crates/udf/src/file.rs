//! A file to read and seek in.

use crate::error::Error;
use crate::{SECTOR_BYTES, SECTOR_BYTES_U64, SectorRead};
use std::io::{self, Read, Seek, SeekFrom};

/// A file on the disc, from [`UdfFs::open`](crate::UdfFs::open). Holds one sector.
pub struct File<'a, R: ?Sized> {
    reader: &'a mut R,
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
    pub(crate) fn new(size: u64, data: Data) -> Self {
        FileMap { size, data }
    }

    /// The size of the file in bytes.
    pub fn size(&self) -> u64 {
        self.size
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

    /// Reads whole sectors of the file from `sector` on, as many as fit in `buf` and lie side by
    /// side on the disc, and returns their bytes: fewer where the source ends or fails.
    pub fn read_sectors<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        sector: u64,
        buf: &mut [u8],
    ) -> io::Result<usize> {
        let Some((_, start, left)) = self.run(sector) else {
            return Ok(0);
        };
        let sectors = left.min((buf.len() / SECTOR_BYTES) as u64) as usize;
        let buf = &mut buf[..sectors * SECTOR_BYTES];
        let Some(start) = start else {
            buf.fill(0);
            return Ok(buf.len());
        };
        // The run passes the last sector number a disc can have.
        let lba = self.lba(sector).ok_or_else(|| damaged(start))?;
        reader.read_sectors(lba, buf, true)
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

impl<'a, R: ?Sized> File<'a, R> {
    // `map` holds at least its size.
    pub(crate) fn new(reader: &'a mut R, map: FileMap) -> Self {
        File {
            reader,
            map,
            pos: 0,
            sector: [0; SECTOR_BYTES],
            held: None,
        }
    }
}

impl<R: SectorRead + ?Sized> Read for File<'_, R> {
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
                buf[..want].copy_from_slice(&bytes[self.pos as usize..][..want]);
                want
            }
            // With room for it, the file's last sector comes whole in the same read.
            Data::Runs(_) if at == 0 && buf.len() >= SECTOR_BYTES => {
                let whole = left.div_ceil(SECTOR_BYTES).saturating_mul(SECTOR_BYTES);
                let most = buf.len().min(whole);
                load(self.reader, &self.map, sector, &mut buf[..most])?.min(want)
            }
            Data::Runs(_) => {
                if self.held != Some(sector) {
                    self.held = None;
                    load(self.reader, &self.map, sector, &mut self.sector)?;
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

impl<R: SectorRead + ?Sized> Seek for File<'_, R> {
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

// Reads whole sectors of the file from `sector` on; fewer than it asked for is damage. Returns
// their bytes.
fn load<R: SectorRead + ?Sized>(
    reader: &mut R,
    map: &FileMap,
    sector: u64,
    buf: &mut [u8],
) -> io::Result<usize> {
    let left = map.run(sector).map_or(0, |r| r.2);
    let want = left.min((buf.len() / SECTOR_BYTES) as u64) as usize * SECTOR_BYTES;
    match map.read_sectors(reader, sector, &mut buf[..want])? {
        n if n < want => Err(damaged(map.lba(sector).unwrap_or(0))),
        n => Ok(n),
    }
}
