//! Edge audio utilities.
//!
//! Resampling is owned by the edge: the session spec declares the rates the
//! client must deliver and accept. These helpers exist for adapters and for
//! clients written in Rust; the bundled JS clients are expected to do the same.

mod resample;

pub use resample::Pcm16Resampler;
