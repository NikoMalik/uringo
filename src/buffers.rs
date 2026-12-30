// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

//! provided buffer ring for multishot receives
//!
//! - `BufRing`: buffers the kernel picks from for incoming data

use std::io;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU16, Ordering};

use io_uring::types::BufRingEntry;

pub struct BufRing {
    group: u16,
    entries: NonNull<BufRingEntry>,
    map_len: usize,
    memory: NonNull<u8>,
    memory_len: usize,
    count: u16,
    size: u32,
    tail: u16,
}

impl BufRing {
    pub fn new(
        group: u16,
        count: u16,
        size: u32,
    ) -> io::Result<Self> {
        assert!(
            count.is_power_of_two() && count <= 1 << 15,
            "buffer count {count} must be a power of two up to 32768"
        );
        assert!(size > 0, "buffer size must be positive");
        let map_len = usize::from(count) * size_of::<BufRingEntry>();
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                map_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let entries =
            NonNull::new(raw.cast::<BufRingEntry>()).expect("mmap never returns null on success");
        let bytes = usize::from(count) * usize::try_from(size).expect("u32 fits usize");
        let memory = NonNull::from(Box::leak(vec![0u8; bytes].into_boxed_slice())).cast::<u8>();
        let mut ring = Self {
            group,
            entries,
            map_len,
            memory,
            memory_len: bytes,
            count,
            size,
            tail: 0,
        };
        for bid in 0..count {
            ring.push(bid);
        }
        ring.publish();
        Ok(ring)
    }

    pub fn group(&self) -> u16 {
        self.group
    }

    pub(crate) fn ring_addr(&self) -> u64 {
        self.entries.as_ptr().addr() as u64
    }

    pub fn buffer(
        &self,
        bid: u16,
        len: usize,
    ) -> &[u8] {
        assert!(bid < self.count, "buffer {bid} of {}", self.count);
        let size = usize::try_from(self.size).expect("u32 fits usize");
        assert!(len <= size, "{len} bytes in a {size} byte buffer");
        let start = usize::from(bid) * size;
        assert!(
            start + size <= self.memory_len,
            "buffer {bid} outside the pool"
        );
        unsafe { std::slice::from_raw_parts(self.memory.as_ptr().add(start), len) }
    }

    pub fn recycle(
        &mut self,
        bid: u16,
    ) {
        assert!(bid < self.count, "buffer {bid} of {}", self.count);
        self.push(bid);
        self.publish();
    }

    fn push(
        &mut self,
        bid: u16,
    ) {
        let size = usize::try_from(self.size).expect("u32 fits usize");
        let start = usize::from(bid) * size;
        assert!(
            start + size <= self.memory_len,
            "buffer {bid} outside the pool"
        );
        let addr = unsafe { self.memory.as_ptr().add(start) }.addr() as u64;
        let slot = usize::from(self.tail & (self.count - 1));
        let entry = unsafe { &mut *self.entries.as_ptr().add(slot) };
        entry.set_addr(addr);
        entry.set_len(self.size);
        entry.set_bid(bid);
        self.tail = self.tail.wrapping_add(1);
    }

    fn publish(&self) {
        let tail = unsafe { BufRingEntry::tail(self.entries.as_ptr()) }.cast_mut();
        let tail = unsafe { AtomicU16::from_ptr(tail) };
        tail.store(self.tail, Ordering::Release);
    }
}

impl Drop for BufRing {
    fn drop(&mut self) {
        let memory = std::ptr::slice_from_raw_parts_mut(self.memory.as_ptr(), self.memory_len);
        drop(unsafe { Box::from_raw(memory) });
        if unsafe { libc::munmap(self.entries.as_ptr().cast(), self.map_len) } != 0 {
            tracing::warn!(group = self.group, err = %io::Error::last_os_error(), "munmap of a buffer ring failed");
        }
    }
}
