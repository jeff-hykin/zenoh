//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//
#![cfg(all(feature = "test", target_os = "linux"))]
// A receiver past RLIMIT_MEMLOCK (eclipse-zenoh/zenoh#2788) must still map the segment, unlocked, and never leak a mapping.
use std::{num::NonZeroUsize, slice};

use zenoh_shm::{posix_shm::segment::Segment, shm::locked_bytes};

// far below the segments below, like a service with LimitMEMLOCK reached
const MEMLOCK_LIMIT: u64 = 64 * 1024;
const SEGMENT_LEN: usize = 4 * 1024 * 1024;

fn lower_memlock_limit() {
    let limit = libc::rlimit {
        rlim_cur: MEMLOCK_LIMIT,
        rlim_max: MEMLOCK_LIMIT,
    };
    // SAFETY: setrlimit reads a valid rlimit struct
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &limit) }, 0);
}

fn zenoh_mappings() -> usize {
    std::fs::read_to_string("/proc/self/maps")
        .unwrap()
        .lines()
        .filter(|line| line.contains(".zenoh"))
        .count()
}

#[test]
fn attaching_past_the_memlock_limit_maps_unlocked_and_does_not_leak() {
    let len: NonZeroUsize = SEGMENT_LEN.try_into().unwrap();
    // the sender creates its pool under its own limit; this process then receives with a limit below the segment
    let created: Segment<u32> = Segment::create(len).expect("create the sender's segment");
    lower_memlock_limit();
    let locked_before = locked_bytes();
    let opened = Segment::open(created.id()).expect("attach past RLIMIT_MEMLOCK");
    assert_eq!(locked_bytes(), locked_before, "an attach past the limit is not counted as locked");

    // what the creator writes, the attached side reads
    let written = unsafe { slice::from_raw_parts_mut(created.as_ptr(), created.len().get()) };
    let read = unsafe { slice::from_raw_parts(opened.as_ptr(), opened.len().get()) };
    written[SEGMENT_LEN - 1] = 42;
    assert_eq!(read[SEGMENT_LEN - 1], 42);
    drop(opened);

    // attaching and dropping again and again leaves no mapping behind
    let baseline = zenoh_mappings();
    for _ in 0..50 {
        drop(Segment::open(created.id()).expect("reopen"));
    }
    assert_eq!(zenoh_mappings(), baseline);
}
