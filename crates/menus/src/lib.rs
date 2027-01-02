#![doc = include_str!("../README.md")]

pub mod bluray;
mod bytes;
pub mod dvd;
#[cfg(test)]
mod harness;

#[cfg(test)]
#[path = "../../../tests/sweep.rs"]
mod sweep;
#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
