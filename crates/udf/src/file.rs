//! A file to read and seek in.

use crate::error::Error;
use crate::{SECTOR_BYTES, SECTOR_BYTES_U64, SectorRead};
use std::io::{self, Read, Seek, SeekFrom};

/// A file on the disc, from [`UdfFs::open`](crate::UdfFs::open). Holds one sector.
pub struct File<'a, R: ?Sized> {
    reader: &'a mut R,
    size: u64,
    data: Data,
    pos: u64,
    sector: [u8; SECTOR_BYTES],
    // Which sector of the file `sector` holds.
    held: Option<u64>,
}

// Where a file's bytes are: in its File Entry, or in runs of sectors, each by its first sector of
// the file and its place on the disc. A run without one was never recorded and reads as zeros.
pub(crate) enum Data {
    Inline(Vec<u8>),
    Runs(Vec<(u64, Option<u32>)>),
}

impl<'a, R: ?Sized> File<'a, R> {
    // `data` holds at least `size` bytes.
    pub(crate) fn new(reader: &'a mut R, size: u64, data: Data) -> Self {
        File {
            reader,
            size,
            data,
            pos: 0,
            sector: [0; SECTOR_BYTES],
            held: None,
        }
    }
}

impl<R: SectorRead + ?Sized> Read for File<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.size.saturating_sub(self.pos)).unwrap_or(usize::MAX);
        let want = buf.len().min(left);
        if want == 0 {
            return Ok(0);
        }
        let sector = self.pos / SECTOR_BYTES_U64;
        let at = (self.pos % SECTOR_BYTES_U64) as usize;
        let n = match &self.data {
            Data::Inline(bytes) => {
                buf[..want].copy_from_slice(&bytes[self.pos as usize..][..want]);
                want
            }
            // With room for it, the file's last sector comes whole in the same read.
            Data::Runs(runs) if at == 0 && buf.len() >= SECTOR_BYTES => {
                let whole = left.div_ceil(SECTOR_BYTES).saturating_mul(SECTOR_BYTES);
                let most = buf.len().min(whole);
                load(&mut self.reader, runs, sector, &mut buf[..most])?.min(want)
            }
            Data::Runs(runs) => {
                if self.held != Some(sector) {
                    self.held = None;
                    load(&mut self.reader, runs, sector, &mut self.sector)?;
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
            SeekFrom::End(d) => self.size.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        self.pos = to.ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.pos)
    }
}

// Reads the file from its sector `sector` on, as many whole sectors as fit in `buf` and lie in one
// run. Returns their bytes.
fn load(
    reader: &mut dyn SectorRead,
    runs: &[(u64, Option<u32>)],
    sector: u64,
    buf: &mut [u8],
) -> io::Result<usize> {
    let next = runs.partition_point(|r| r.0 <= sector);
    let (first, start) = runs[next - 1];
    let in_run = runs.get(next).map_or(u64::MAX, |r| r.0 - sector);
    let sectors = in_run.min((buf.len() / SECTOR_BYTES) as u64) as usize;
    let buf = &mut buf[..sectors * SECTOR_BYTES];
    let Some(start) = start else {
        buf.fill(0);
        return Ok(buf.len());
    };
    let damaged = |lba| io::Error::new(io::ErrorKind::InvalidData, Error::Damaged { lba });
    let lba = u32::try_from(sector - first)
        .ok()
        .and_then(|d| start.checked_add(d))
        .ok_or_else(|| damaged(start))?;
    if reader.read_sectors(lba, buf, true)? < buf.len() {
        return Err(damaged(lba));
    }
    Ok(buf.len())
}
