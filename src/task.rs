// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

//! operations in flight and their bookkeeping
//!
//! - `TaskId`: index plus generation,so a stale completion is recognized
//! - `Target`: a raw fd or a registered file slot
//! - `State`: free,pending or in flight
//! - `Op`: what to do,accept,recv,send,write,read,open,statx,fsync of the data or of everything,timeout,cancel
//! - `Task`: one operation with its tag
//! - `Pool`: all tasks with free,pending and in flight lists

use std::os::fd::RawFd;
use std::ptr::NonNull;

use io_uring::types::Timespec;
use io_uring::{opcode, squeue, types};

use crate::intrusive::{Link, Linked, List};
use crate::ring::Tag;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskId {
    index: u32,
    generation: u32,
}

impl TaskId {
    pub(crate) fn user_data(self) -> u64 {
        (u64::from(self.generation) << 32) | u64::from(self.index)
    }

    pub(crate) fn from_user_data(user_data: u64) -> Self {
        Self {
            index: u32::try_from(user_data & 0xFFFF_FFFF).expect("low half"),
            generation: u32::try_from(user_data >> 32).expect("high half"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Fd(RawFd),
    Fixed(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Free,
    Pending,
    InFlight,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Op {
    Nop,
    Write {
        fd: RawFd,
        data: *const u8,
        len: u32,
        offset: u64,
    },
    Fsync {
        fd: RawFd,
    },
    FsyncAll {
        fd: RawFd,
    },
    Read {
        fd: RawFd,
        data: *mut u8,
        len: u32,
        offset: u64,
    },
    OpenAt {
        dir: RawFd,
        path: *const libc::c_char,
        flags: i32,
        mode: u32,
    },
    Statx {
        dir: RawFd,
        path: *const libc::c_char,
        flags: i32,
        mask: u32,
        out: *mut libc::statx,
    },
    Timeout,
    Cancel {
        target: u64,
    },
    AcceptMulti {
        fd: RawFd,
    },
    RecvMulti {
        target: Target,
        group: u16,
    },
    Send {
        target: Target,
        data: *const u8,
        len: u32,
    },
    Close {
        fd: RawFd,
    },
    Shutdown {
        target: Target,
    },
}

pub(crate) struct Task {
    link: Link<Task>,
    pub(crate) op: Op,
    pub(crate) tag: Tag,
    pub(crate) state: State,
    pub(crate) generation: u32,
    index: u32,
    timespec: Timespec,
}

impl Linked for Task {
    fn link(&mut self) -> &mut Link<Self> {
        &mut self.link
    }
}

impl Task {
    pub(crate) fn id(&self) -> TaskId {
        TaskId {
            index: self.index,
            generation: self.generation,
        }
    }

    pub(crate) fn sqe(&self) -> squeue::Entry {
        let sqe = match self.op {
            Op::Nop => opcode::Nop::new().build(),
            Op::Write {
                fd,
                data,
                len,
                offset,
            } => opcode::Write::new(types::Fd(fd), data, len)
                .offset(offset)
                .build(),
            Op::Read {
                fd,
                data,
                len,
                offset,
            } => opcode::Read::new(types::Fd(fd), data, len)
                .offset(offset)
                .build(),
            Op::OpenAt {
                dir,
                path,
                flags,
                mode,
            } => opcode::OpenAt::new(types::Fd(dir), path)
                .flags(flags)
                .mode(mode)
                .build(),
            Op::Statx {
                dir,
                path,
                flags,
                mask,
                out,
            } => opcode::Statx::new(types::Fd(dir), path, out.cast())
                .flags(flags)
                .mask(mask)
                .build(),
            Op::Fsync { fd } => opcode::Fsync::new(types::Fd(fd))
                .flags(types::FsyncFlags::DATASYNC)
                .build(),
            Op::FsyncAll { fd } => opcode::Fsync::new(types::Fd(fd)).build(),
            Op::Timeout => opcode::Timeout::new(&raw const self.timespec).build(),
            Op::Cancel { target } => opcode::AsyncCancel::new(target).build(),
            Op::AcceptMulti { fd } => opcode::AcceptMulti::new(types::Fd(fd))
                .flags(libc::SOCK_CLOEXEC)
                .build(),
            Op::RecvMulti { target, group } => match target {
                Target::Fd(fd) => opcode::RecvMulti::new(types::Fd(fd), group).build(),
                Target::Fixed(slot) => opcode::RecvMulti::new(types::Fixed(slot), group).build(),
            },
            Op::Send { target, data, len } => match target {
                Target::Fd(fd) => opcode::Send::new(types::Fd(fd), data, len),
                Target::Fixed(slot) => opcode::Send::new(types::Fixed(slot), data, len),
            }
            .flags(libc::MSG_NOSIGNAL)
            .build(),
            Op::Close { fd } => opcode::Close::new(types::Fd(fd)).build(),
            Op::Shutdown { target } => match target {
                Target::Fd(fd) => opcode::Shutdown::new(types::Fd(fd), libc::SHUT_RDWR).build(),
                Target::Fixed(slot) => {
                    opcode::Shutdown::new(types::Fixed(slot), libc::SHUT_RDWR).build()
                }
            },
        };
        sqe.user_data(self.id().user_data())
    }
}

pub(crate) struct Pool {
    tasks: Vec<NonNull<Task>>,
    pub(crate) free: List<Task>,
    pub(crate) pending: List<Task>,
    pub(crate) in_flight: List<Task>,
}

impl Pool {
    pub(crate) fn new() -> Self {
        Self {
            tasks: Vec::new(),
            free: List::new(),
            pending: List::new(),
            in_flight: List::new(),
        }
    }

    pub(crate) fn take(
        &mut self,
        op: Op,
        tag: Tag,
        timespec: Timespec,
    ) -> NonNull<Task> {
        let task = match self.free.pop_front() {
            Some(task) => task,
            None => self.grow(),
        };
        let t = unsafe { &mut *task.as_ptr() };
        assert_eq!(
            t.state,
            State::Free,
            "task taken from the free list is free"
        );
        t.op = op;
        t.tag = tag;
        t.timespec = timespec;
        t.state = State::Pending;
        unsafe { self.pending.push_back(task) };
        task
    }

    fn grow(&mut self) -> NonNull<Task> {
        let index = u32::try_from(self.tasks.len()).expect("fewer than 4 billion tasks");
        let task = Box::new(Task {
            link: Link::default(),
            op: Op::Nop,
            tag: Tag::new(0, 0),
            state: State::Free,
            generation: 0,
            index,
            timespec: Timespec::new(),
        });
        let task = NonNull::from(Box::leak(task));
        self.tasks.push(task);
        task
    }

    pub(crate) fn lookup(
        &self,
        id: TaskId,
    ) -> Option<NonNull<Task>> {
        let task = *self
            .tasks
            .get(usize::try_from(id.index).expect("u32 fits usize"))?;
        let t = unsafe { task.as_ref() };
        (t.generation == id.generation && t.state != State::Free).then_some(task)
    }

    pub(crate) fn recycle(
        &mut self,
        task: NonNull<Task>,
    ) {
        let t = unsafe { &mut *task.as_ptr() };
        match t.state {
            State::Pending => unsafe { self.pending.remove(task) },
            State::InFlight => unsafe { self.in_flight.remove(task) },
            State::Free => panic!("task {} recycled twice", t.index),
        }
        t.state = State::Free;
        t.generation = t.generation.wrapping_add(1);
        unsafe { self.free.push_back(task) };
    }

    pub(crate) fn launch(
        &mut self,
        task: NonNull<Task>,
    ) {
        let t = unsafe { &mut *task.as_ptr() };
        assert_eq!(
            t.state,
            State::Pending,
            "only a pending task goes to the kernel"
        );
        t.state = State::InFlight;
        unsafe { self.in_flight.push_back(task) };
    }

    pub(crate) fn allocated(&self) -> usize {
        self.tasks.len()
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        for task in self.tasks.drain(..) {
            drop(unsafe { Box::from_raw(task.as_ptr()) });
        }
    }
}
