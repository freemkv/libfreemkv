//! Host-certificate collection — the one libfreemkv-side concern left from the
//! old in-tree AACS handshake. The cert mutual-auth itself now lives in the
//! `freemkv-unlock` AACS unlocker; libfreemkv only gathers the certs (a
//! keysource concern) and hands them across the seam.

use crate::error::{Error, Result};
use crate::halt::Halt;

/// [`collect_host_certs_with_halt`] with no Stop.
pub fn collect_host_certs(
    opts: &crate::disc::ScanOptions,
    mkb: Option<u32>,
) -> Vec<crate::aacs::types::HostCert> {
    // With no token there is no Stop to report.
    collect_host_certs_with_halt(opts, mkb, None).unwrap_or_default()
}

/// Union the host certificates a scan can offer the drive: the explicit
/// `DriveCredentials`, then each key source's `host_certs_with_halt(mkb, halt)`. Host certs
/// are keysource-served, never compiled in. The scan passes `None` for `mkb`: the
/// argument is reserved and will be removed at the next breaking window.
/// [`Error::Halted`] once `halt` is cancelled, however many certificates were gathered.
pub fn collect_host_certs_with_halt(
    opts: &crate::disc::ScanOptions,
    mkb: Option<u32>,
    halt: Option<&Halt>,
) -> Result<Vec<crate::aacs::types::HostCert>> {
    if let Some(halt) = halt {
        halt.check()?;
    }
    let mut host_certs: Vec<crate::aacs::types::HostCert> = Vec::new();
    if let Some(c) = &opts.credentials {
        host_certs.extend(c.host_certs.iter().cloned());
    }
    for src in &opts.key_sources {
        match src.host_certs_with_halt(mkb, halt) {
            Ok(certs) => host_certs.extend(certs),
            Err(Error::Halted) => return Err(Error::Halted),
            Err(e) => tracing::warn!(
                target: "freemkv::disc",
                source = src.label(),
                error_code = e.code(),
                "a key source could not give its host certificates"
            ),
        }
        // A source on the default method has no token to watch.
        if let Some(halt) = halt {
            halt.check()?;
        }
    }
    Ok(host_certs)
}

#[cfg(test)]
#[path = "host_certs_tests.rs"]
mod tests;
