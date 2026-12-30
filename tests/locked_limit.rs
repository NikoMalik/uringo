// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

use std::io::ErrorKind;
use std::time::{Duration, Instant};

use uringo::{Ring, raise_locked_limit};

fn set_limit(
    soft: u64,
    hard: u64,
) {
    let limit = libc::rlimit {
        rlim_cur: soft,
        rlim_max: hard,
    };
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &raw const limit) },
        0
    );
}

fn limit() -> (u64, u64) {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &raw mut limit) },
        0
    );
    (limit.rlim_cur, limit.rlim_max)
}

#[test]
#[cfg_attr(miri, ignore = "io_uring syscalls")]
fn a_ring_over_the_locked_limit_waits_then_names_the_limit() {
    let (_, hard) = limit();
    set_limit(64 << 10, hard);
    let start = Instant::now();
    let err = Ring::new(2048)
        .err()
        .expect("64 KiB is too little for a ring");
    let waited = start.elapsed();
    assert_eq!(err.kind(), ErrorKind::OutOfMemory);
    let text = err.to_string();
    assert!(text.contains("locked memory limit"), "{text}");
    assert!(text.contains("64 KiB"), "{text}");
    assert!(text.contains("ulimit -l"), "{text}");
    assert!(
        waited >= Duration::from_millis(1500),
        "gave up after {waited:?} without waiting for rings that are being freed"
    );

    assert_eq!(raise_locked_limit().expect("raise"), Some((64 << 10, hard)));
    assert_eq!(limit(), (hard, hard));
    assert_eq!(raise_locked_limit().expect("raise again"), None);
    Ring::new(2048).expect("a ring fits under the hard limit");
}
