//! NullStream — discards all data. Write-only PES sink. For benchmarking.

use std::io;

/// Null stream — accepts PES writes, discards data. For benchmarking rip speed.
pub struct NullStream;

impl packetizer::FrameSink for NullStream {
    fn write(&mut self, _: &packetizer::Frame) -> io::Result<()> {
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "null_tests.rs"]
mod tests;
