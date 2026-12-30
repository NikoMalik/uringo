// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

//! io_uring of one thread: ring,tasks and provided buffers

mod buffers;
mod intrusive;
mod ring;
mod task;

pub use ring::{At, Completion, Ring, Tag, raise_locked_limit};
pub use task::{Target, TaskId};
