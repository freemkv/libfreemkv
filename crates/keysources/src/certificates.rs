//! Host certificates for the login to a drive.

use crate::source::Halt;
use crate::{Error, halt};
use aacs::login::{HostCertSupply, SupplyStopped};
use aacs::mkb::host_is_revoked;
use aacs::types::HostCert;

/// The host certificates of several places, for [`Login`](aacs::login::Login): one list after the
/// other, each made only when the ones before it did not open the drive.
///
/// `lists` is best an iterator that looks a place up when it is asked, such as
/// `std::iter::once_with(|| files.host_certs(halt))` for [`KeyFiles`](crate::KeyFiles), or a
/// `map` over key sources. A place that fails is logged and has no certificate; a Stop ends the
/// login.
pub struct Certificates<'a, I> {
    mkb: &'a [u8],
    lists: I,
    halt: Option<&'a Halt>,
}

impl<'a, I> Certificates<'a, I>
where
    I: Iterator<Item = Result<Vec<HostCert>, Error>>,
{
    /// The certificates of `lists`, best first in each. `mkb` is that of the disc and tells which
    /// hosts are revoked. Empty, it revokes none.
    pub fn new(mkb: &'a [u8], lists: I, halt: Option<&'a Halt>) -> Self {
        Self { mkb, lists, halt }
    }

    fn check_stop(&self) -> Result<(), SupplyStopped> {
        let check = self.halt.map_or(Ok(()), |flag| halt::check(flag));
        check.map_err(|_| SupplyStopped)
    }
}

impl<I> HostCertSupply for Certificates<'_, I>
where
    I: Iterator<Item = Result<Vec<HostCert>, Error>>,
{
    fn next_source(&mut self) -> Result<Option<Vec<HostCert>>, SupplyStopped> {
        self.check_stop()?;
        let Some(list) = self.lists.next() else {
            return Ok(None);
        };
        // A place that does not watch the flag may have given its list after a Stop.
        self.check_stop()?;
        match list {
            Ok(certs) => Ok(Some(certs)),
            Err(Error::Halted) => Err(SupplyStopped),
            Err(reason) => {
                tracing::warn!(target: "freemkv::keysource", %reason, "no host certificates");
                Ok(Some(Vec::new()))
            }
        }
    }

    fn is_revoked(&self, host_id: &[u8; 6]) -> bool {
        host_is_revoked(self.mkb, host_id)
    }
}

#[cfg(test)]
#[path = "certificates_tests.rs"]
mod tests;
