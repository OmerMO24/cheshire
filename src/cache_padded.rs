//! Cache-line padding to prevent false sharing.

use core::ops::{Deref, DerefMut};

/// The granularity, in bytes, at which two cores writing nearby addresses
/// interfere with each other.
///
/// This is deliberately **not** just the L1 line size:
///
/// * On x86-64, Intel's L2 *spatial prefetcher* fetches cache lines in
///   128-byte-aligned pairs, so two 64-byte lines in the same pair still
///   ping-pong between cores.
/// * On aarch64, Apple M-series cores use 128-byte lines outright.
/// * powerpc64 uses 128-byte lines.
///
/// This matches the choice made by `crossbeam_utils::CachePadded`.
#[cfg(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "powerpc64"
))]
pub const FALSE_SHARING_RANGE: usize = 128;

/// See the documentation on the 128-byte variant above.
#[cfg(not(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "powerpc64"
)))]
pub const FALSE_SHARING_RANGE: usize = 64;

/// Pads and aligns `T` to [`FALSE_SHARING_RANGE`] bytes, so that it never
/// shares a cache line (or prefetch pair) with any neighbouring data.
// `repr(align)` only accepts a literal, so the two arms must mirror the
// constant above. A compile-time assertion below keeps them in sync.
#[cfg_attr(
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64"
    ),
    repr(align(128))
)]
#[cfg_attr(
    not(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64"
    )),
    repr(align(64))
)]
#[derive(Default)]
pub struct CachePadded<T>(T);

const _: () = assert!(core::mem::align_of::<CachePadded<u8>>() == FALSE_SHARING_RANGE);
const _: () = assert!(core::mem::size_of::<CachePadded<usize>>() == FALSE_SHARING_RANGE);

impl<T> CachePadded<T> {
    pub const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for CachePadded<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}
