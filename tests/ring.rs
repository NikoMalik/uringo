// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

#![cfg(not(miri))]

use std::ffi::CString;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::time::{Duration, Instant};

use uringo::{At, Completion, Ring, Tag};

fn drain(
    ring: &mut Ring,
    want: usize,
) -> Vec<Completion> {
    let mut out = Vec::new();
    let start = Instant::now();
    while out.len() < want {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "only {} of {want} completions",
            out.len()
        );
        ring.wait(Duration::from_millis(10)).expect("wait");
        while let Some(done) = ring.next_completion() {
            out.push(done);
        }
    }
    out
}

#[test]
fn more_operations_than_the_kernel_queue_holds() {
    let mut ring = Ring::new(8).expect("ring");
    for i in 0..1000 {
        ring.nop(Tag::new(1, i));
    }
    assert_eq!(
        ring.pending(),
        1000,
        "nothing is lost when the kernel queue is full"
    );
    let done = drain(&mut ring, 1000);
    let mut ids: Vec<u64> = done.iter().map(|c| c.tag.id()).collect();
    ids.sort_unstable();
    assert_eq!(ids, (0..1000).collect::<Vec<_>>());
    assert!(done.iter().all(|c| c.result == 0 && !c.more));
    assert!(ring.is_idle());
    assert!(ring.tasks_allocated() <= 1000);
}

#[test]
fn tasks_are_reused() {
    let mut ring = Ring::new(64).expect("ring");
    for round in 0..50 {
        for i in 0..10 {
            ring.nop(Tag::new(2, round * 10 + i));
        }
        drain(&mut ring, 10);
    }
    assert_eq!(
        ring.tasks_allocated(),
        10,
        "the free list hands back finished tasks"
    );
}

#[test]
fn write_and_fsync_reach_the_file() {
    let path = std::env::temp_dir().join(format!("uringo-ring-{}", std::process::id()));
    let file = std::fs::File::create(&path).expect("file");
    let data = b"hello ring".to_vec();
    let mut ring = Ring::new(8).expect("ring");
    unsafe { ring.write(file.as_raw_fd(), &data, 0, Tag::new(3, 1)) };
    ring.fsync(file.as_raw_fd(), Tag::new(4, 1));
    let done = drain(&mut ring, 2);
    let write = done.iter().find(|c| c.tag.kind() == 3).expect("write done");
    assert_eq!(write.result, i32::try_from(data.len()).expect("small"));
    assert_eq!(std::fs::read(&path).expect("read back"), data);
    std::fs::remove_file(&path).expect("cleanup");
}

#[test]
fn a_full_fsync_of_a_file_and_its_dir_completes() {
    let dir = std::env::temp_dir().join(format!("uringo-fsync-all-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let file = std::fs::File::create(dir.join("map")).expect("file");
    let opened = std::fs::File::open(&dir).expect("open the dir");
    let mut ring = Ring::new(8).expect("ring");
    ring.fsync_all(file.as_raw_fd(), Tag::new(4, 1));
    ring.fsync_all(opened.as_raw_fd(), Tag::new(4, 2));
    let done = drain(&mut ring, 2);
    assert!(
        done.iter().all(|c| c.result == 0),
        "{:?}",
        done.iter().map(|c| c.result).collect::<Vec<_>>()
    );
    std::fs::remove_dir_all(&dir).expect("cleanup");
}

#[test]
fn open_and_statx_by_path_and_errors_come_back_as_results() {
    let dir = std::env::temp_dir().join(format!("uringo-statx-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(dir.join("five"), b"12345").expect("file");
    let path = CString::new(dir.as_os_str().as_bytes()).expect("no nul");
    let mut ring = Ring::new(8).expect("ring");
    let at = At {
        dir: libc::AT_FDCWD,
        path: &path,
        flags: libc::O_DIRECTORY | libc::O_CLOEXEC,
    };
    unsafe { ring.open_at(at, 0, Tag::new(11, 0)) };
    let opened = drain(&mut ring, 1)[0].result;
    assert!(opened >= 0, "open failed: {opened}");
    let opened = unsafe { OwnedFd::from_raw_fd(opened) };
    let mut out = unsafe { std::mem::zeroed::<libc::statx>() };
    let mut unused = out;
    let at = |path| At {
        dir: opened.as_raw_fd(),
        path,
        flags: 0,
    };
    unsafe {
        ring.statx(at(c"five"), libc::STATX_SIZE, &raw mut out, Tag::new(12, 0));
        ring.statx(
            at(c"none"),
            libc::STATX_SIZE,
            &raw mut unused,
            Tag::new(12, 1),
        );
    }
    let done = drain(&mut ring, 2);
    let result = |id| done.iter().find(|c| c.tag.id() == id).expect("done").result;
    assert_eq!((result(0), result(1)), (0, -libc::ENOENT));
    assert_eq!(out.stx_size, 5);
    std::fs::remove_dir_all(&dir).expect("cleanup");
}

#[test]
fn timeout_fires_and_wait_does_not_fail_without_work() {
    let mut ring = Ring::new(8).expect("ring");
    ring.wait(Duration::from_millis(1)).expect("idle wait");
    assert!(ring.next_completion().is_none());
    let start = Instant::now();
    ring.timeout(Duration::from_millis(20), Tag::new(5, 0));
    let done = drain(&mut ring, 1);
    assert_eq!(done[0].result, -libc::ETIME);
    assert!(start.elapsed() >= Duration::from_millis(20));
}

#[test]
fn cancel_in_flight_and_pending_and_stale_ids() {
    let mut ring = Ring::new(8).expect("ring");
    let long = ring.timeout(Duration::from_secs(60), Tag::new(6, 1));
    ring.wait(Duration::from_millis(1))
        .expect("launch the timeout");
    assert_eq!(ring.in_flight(), 1);
    ring.cancel(long, Tag::new(7, 1));
    let done = drain(&mut ring, 2);
    let timer = done.iter().find(|c| c.tag.kind() == 6).expect("timer");
    assert_eq!(timer.result, -libc::ECANCELED);
    let queued = ring.timeout(Duration::from_secs(60), Tag::new(6, 2));
    ring.cancel(queued, Tag::new(7, 2));
    let done = drain(&mut ring, 2);
    assert!(
        done.iter()
            .any(|c| c.tag == Tag::new(6, 2) && c.result == -libc::ECANCELED)
    );
    assert!(ring.is_idle());
    let reused = ring.nop(Tag::new(8, 1));
    ring.cancel(long, Tag::new(7, 3));
    let done = drain(&mut ring, 2);
    let nop = done.iter().find(|c| c.tag == Tag::new(8, 1)).expect("nop");
    assert_eq!(
        nop.result, 0,
        "a stale id does not cancel the task that reused its slot"
    );
    let _ = reused;
}

#[test]
fn dropping_a_ring_with_work_in_flight_is_clean() {
    let mut ring = Ring::new(8).expect("ring");
    ring.timeout(Duration::from_secs(60), Tag::new(9, 0));
    ring.wait(Duration::from_millis(1)).expect("launch");
    for i in 0..100 {
        ring.nop(Tag::new(9, i));
    }
    drop(ring);
}

#[test]
fn tag_keeps_kind_and_id() {
    let t = Tag::new(7, 123_456);
    assert_eq!((t.kind(), t.id()), (7, 123_456));
    let max = (1u64 << 56) - 1;
    let t = Tag::new(255, max);
    assert_eq!((t.kind(), t.id()), (255, max));
}

#[test]
#[should_panic(expected = "does not fit 56 bits")]
fn tag_id_too_big_panics() {
    Tag::new(1, 1 << 56);
}

#[test]
fn read_waits_for_an_eventfd_write() {
    let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    assert!(efd >= 0, "eventfd");
    let mut buf = [0u8; 8];
    let mut ring = Ring::new(8).expect("ring");
    unsafe { ring.read(efd, &mut buf, 0, Tag::new(10, 0)) };
    ring.wait(Duration::from_millis(5)).expect("wait");
    assert!(ring.next_completion().is_none(), "nothing written yet");
    let one = 1u64.to_ne_bytes();
    assert_eq!(unsafe { libc::write(efd, one.as_ptr().cast(), 8) }, 8);
    let done = drain(&mut ring, 1);
    assert_eq!(done[0].result, 8);
    assert_eq!(u64::from_ne_bytes(buf), 1);
    unsafe { libc::close(efd) };
}

#[test]
fn a_ring_enters_by_its_registered_index_and_still_waits_and_submits() {
    let mut ring = Ring::new(8).expect("ring");
    assert!(ring.enters_registered(), "Linux 6.1 registers the ring fd");
    let start = Instant::now();
    ring.wait(Duration::from_millis(30)).expect("wait");
    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_millis(25) && waited < Duration::from_secs(1),
        "the timeout of a registered enter: {waited:?}"
    );
    for i in 0..100 {
        ring.nop(Tag::new(2, i));
    }
    assert_eq!(drain(&mut ring, 100).len(), 100);
}
