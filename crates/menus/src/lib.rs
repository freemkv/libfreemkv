#![doc = include_str!("../README.md")]

pub mod bluray;
mod bytes;
pub mod dvd;
#[cfg(test)]
mod harness;

#[cfg(test)]
#[path = "../../../src/sweep.rs"]
mod sweep;
#[cfg(test)]
#[path = "../../../src/testlog.rs"]
mod testlog;
