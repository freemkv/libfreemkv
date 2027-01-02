//! Where a disc may be played.

/// Disc playback region.
#[derive(Debug, Clone, PartialEq)]
pub enum DiscRegion {
    /// Region-free: every UHD disc, and a DVD whose mask prohibits no region.
    Free,
    /// Blu-ray regions (A/B/C or combination). No scan yields it: a Blu-ray records no region,
    /// so it is [`DiscRegion::Unknown`].
    BluRay(Vec<BdRegion>),
    /// DVD regions the disc plays in (1-8 or combination); empty when the disc's
    /// region mask prohibits every region.
    Dvd(Vec<u8>),
    /// Not recorded anywhere a scan can read: a Blu-ray or HD DVD enforces region in
    /// its own navigation program (BD checks player register PSR20), not a static field.
    Unknown,
}

/// Blu-ray region codes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BdRegion {
    /// Region A/1 -- Americas, East Asia (Japan, Korea, Southeast Asia)
    A,
    /// Region B/2 -- Europe, Africa, Australia, Middle East
    B,
    /// Region C/3 -- Central/South Asia, China, Russia
    C,
}
