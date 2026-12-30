// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

//! the io_uring wrapper of one core
//!
//! - `Tag`: kind and id the caller attaches to an operation
//! - `At`: a path under a directory fd with the flags of the call,for open and statx
//! - `Completion`: a finished operation with its tag,result and buffer
//! - `Ring`: queues operations,submits them and hands back completions
//! - `CQ_PER_SQ`: completion slots per submission slot,room for multishot recv of many connections in one loop turn
//! - `NOMEM_RETRIES`,`NOMEM_PAUSE`: how long a new ring waits for the rings of a process that just quit to give back their locked memory
//! - `raise_locked_limit`: lifts the soft locked memory limit to the hard one,io_uring rings count against it
//! - `register_ring_fd`: registers the ring's own fd so a wait passes its index and the kernel skips the fd lookup on every enter
//! - `KernelTimespec`,`GeteventsArg`,`RsrcUpdate`: the kernel structs of the enter timeout and of the ring fd registration
//! - `ENTER_GETEVENTS`,`ENTER_EXT_ARG`,`ENTER_REGISTERED_RING`,`REGISTER_RING_FDS`: the kernel flags and opcode those calls use

use std::collections::VecDeque;
use std::ffi::CStr;
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::time::Duration;

use io_uring::types::{SubmitArgs, Timespec};
use io_uring::{IoUring, cqueue};

use crate::buffers::BufRing;
use crate::task::{Op, Pool, State, Target, TaskId};

const KIND_SHIFT: u32 = 56;
const CQ_PER_SQ: u32 = 8;
const NOMEM_RETRIES: u32 = 20;
const NOMEM_PAUSE: Duration = Duration::from_millis(100);
const ID_MASK: u64 = (1 << KIND_SHIFT) - 1;
const ENTER_GETEVENTS: u32 = 1 << 0;
const ENTER_EXT_ARG: u32 = 1 << 3;
const ENTER_REGISTERED_RING: u32 = 1 << 4;
const REGISTER_RING_FDS: u32 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Tag(u64);

impl Tag {
    pub fn new(
        kind: u8,
        id: u64,
    ) -> Self {
        assert!(id <= ID_MASK, "tag id {id} does not fit 56 bits");
        Self((u64::from(kind) << KIND_SHIFT) | id)
    }

    pub fn kind(self) -> u8 {
        u8::try_from(self.0 >> KIND_SHIFT).expect("top byte")
    }

    pub fn id(self) -> u64 {
        self.0 & ID_MASK
    }
}

#[derive(Debug, Clone, Copy)]
pub struct At<'a> {
    pub dir: RawFd,
    pub path: &'a CStr,
    pub flags: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
    pub tag: Tag,
    pub result: i32,
    pub flags: u32,
    pub more: bool,
    pub buffer: Option<u16>,
}

pub struct Ring {
    uring: IoUring,
    enter_index: Option<u32>,
    pool: Pool,
    buffers: Vec<BufRing>,
    done: VecDeque<Completion>,
}

#[repr(C)]
struct KernelTimespec {
    tv_sec: i64,
    tv_nsec: i64,
}

#[repr(C)]
struct GeteventsArg {
    sigmask: u64,
    sigmask_sz: u32,
    min_wait_usec: u32,
    ts: u64,
}

#[repr(C)]
struct RsrcUpdate {
    offset: u32,
    resv: u32,
    data: u64,
}

fn register_ring_fd(uring: &IoUring) -> Option<u32> {
    let mut update = RsrcUpdate {
        offset: u32::MAX,
        resv: 0,
        data: u64::try_from(uring.as_raw_fd()).ok()?,
    };
    let done = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            uring.as_raw_fd(),
            REGISTER_RING_FDS,
            &raw mut update,
            1u32,
        )
    };
    (done == 1).then_some(update.offset)
}

pub fn raise_locked_limit() -> io::Result<Option<(u64, u64)>> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &raw mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if limit.rlim_cur >= limit.rlim_max {
        return Ok(None);
    }
    let was = limit.rlim_cur;
    limit.rlim_cur = limit.rlim_max;
    if unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &raw const limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Some((was, limit.rlim_max)))
}

fn locked_limit_text() -> String {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &raw mut limit) } != 0 {
        return "unknown".into();
    }
    if limit.rlim_cur == libc::RLIM_INFINITY {
        return "unlimited".into();
    }
    format!("{} KiB", limit.rlim_cur / 1024)
}

impl Ring {
    pub fn new(entries: u32) -> io::Result<Self> {
        let mut tries = 0;
        let uring = loop {
            let tuned = IoUring::builder()
                .setup_cqsize(entries.saturating_mul(CQ_PER_SQ))
                .setup_clamp()
                .setup_single_issuer()
                .setup_defer_taskrun()
                .setup_coop_taskrun()
                .setup_submit_all()
                .build(entries);
            match tuned {
                Ok(uring) => break uring,
                Err(err) if err.raw_os_error() == Some(libc::EINVAL) => {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "io_uring needs Linux 6.1 or newer",
                    ));
                }
                Err(err) if err.raw_os_error() == Some(libc::ENOMEM) && tries < NOMEM_RETRIES => {
                    tries += 1;
                    std::thread::sleep(NOMEM_PAUSE);
                }
                Err(err) if err.raw_os_error() == Some(libc::ENOMEM) => {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        format!(
                            "{err}, io_uring rings count against the locked memory limit of the user,which is {},raise it with ulimit -l or LimitMEMLOCK",
                            locked_limit_text()
                        ),
                    ));
                }
                Err(err) => return Err(err),
            }
        };
        let enter_index = register_ring_fd(&uring);
        Ok(Self {
            uring,
            enter_index,
            pool: Pool::new(),
            buffers: Vec::new(),
            done: VecDeque::new(),
        })
    }

    pub fn register_files(
        &mut self,
        count: u32,
    ) -> io::Result<()> {
        self.uring.submitter().register_files_sparse(count)
    }

    pub fn set_file(
        &mut self,
        slot: u32,
        fd: RawFd,
    ) -> io::Result<()> {
        let done = self.uring.submitter().register_files_update(slot, &[fd])?;
        assert_eq!(done, 1, "one file slot updated");
        Ok(())
    }

    pub fn provide_buffers(
        &mut self,
        group: u16,
        count: u16,
        size: u32,
    ) -> io::Result<()> {
        assert!(
            self.buffers.iter().all(|b| b.group() != group),
            "buffer group {group} already provided"
        );
        let ring = BufRing::new(group, count, size)?;
        unsafe {
            self.uring
                .submitter()
                .register_buf_ring_with_flags(ring.ring_addr(), count, group, 0)
        }?;
        self.buffers.push(ring);
        Ok(())
    }

    pub fn buffer(
        &self,
        group: u16,
        bid: u16,
        len: usize,
    ) -> &[u8] {
        self.buffers
            .iter()
            .find(|b| b.group() == group)
            .expect("buffer group was provided")
            .buffer(bid, len)
    }

    pub fn recycle_buffer(
        &mut self,
        group: u16,
        bid: u16,
    ) {
        let ring = self
            .buffers
            .iter_mut()
            .find(|b| b.group() == group)
            .expect("buffer group was provided");
        ring.recycle(bid);
    }

    pub fn accept_multi(
        &mut self,
        listener: RawFd,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::AcceptMulti { fd: listener }, tag, Timespec::new())
    }

    pub fn recv_multi(
        &mut self,
        target: Target,
        group: u16,
        tag: Tag,
    ) -> TaskId {
        assert!(
            self.buffers.iter().any(|b| b.group() == group),
            "buffer group {group} was not provided"
        );
        self.queue(Op::RecvMulti { target, group }, tag, Timespec::new())
    }

    pub unsafe fn send(
        &mut self,
        target: Target,
        data: &[u8],
        tag: Tag,
    ) -> TaskId {
        let len = u32::try_from(data.len()).expect("one send is below 4 GiB");
        self.queue(
            Op::Send {
                target,
                data: data.as_ptr(),
                len,
            },
            tag,
            Timespec::new(),
        )
    }

    pub fn close(
        &mut self,
        fd: RawFd,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::Close { fd }, tag, Timespec::new())
    }

    pub fn shutdown(
        &mut self,
        target: Target,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::Shutdown { target }, tag, Timespec::new())
    }

    pub fn nop(
        &mut self,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::Nop, tag, Timespec::new())
    }

    pub unsafe fn write(
        &mut self,
        fd: RawFd,
        data: &[u8],
        offset: u64,
        tag: Tag,
    ) -> TaskId {
        let len = u32::try_from(data.len()).expect("one write is below 4 GiB");
        self.queue(
            Op::Write {
                fd,
                data: data.as_ptr(),
                len,
                offset,
            },
            tag,
            Timespec::new(),
        )
    }

    pub unsafe fn read(
        &mut self,
        fd: RawFd,
        buf: &mut [u8],
        offset: u64,
        tag: Tag,
    ) -> TaskId {
        let len = u32::try_from(buf.len()).expect("one read is below 4 GiB");
        self.queue(
            Op::Read {
                fd,
                data: buf.as_mut_ptr(),
                len,
                offset,
            },
            tag,
            Timespec::new(),
        )
    }

    pub unsafe fn open_at(
        &mut self,
        at: At<'_>,
        mode: u32,
        tag: Tag,
    ) -> TaskId {
        self.queue(
            Op::OpenAt {
                dir: at.dir,
                path: at.path.as_ptr(),
                flags: at.flags,
                mode,
            },
            tag,
            Timespec::new(),
        )
    }

    pub unsafe fn statx(
        &mut self,
        at: At<'_>,
        mask: u32,
        out: *mut libc::statx,
        tag: Tag,
    ) -> TaskId {
        self.queue(
            Op::Statx {
                dir: at.dir,
                path: at.path.as_ptr(),
                flags: at.flags,
                mask,
                out,
            },
            tag,
            Timespec::new(),
        )
    }

    pub fn fsync(
        &mut self,
        fd: RawFd,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::Fsync { fd }, tag, Timespec::new())
    }

    pub fn fsync_all(
        &mut self,
        fd: RawFd,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::FsyncAll { fd }, tag, Timespec::new())
    }

    pub fn timeout(
        &mut self,
        after: Duration,
        tag: Tag,
    ) -> TaskId {
        self.queue(Op::Timeout, tag, Timespec::from(after))
    }

    pub fn cancel(
        &mut self,
        target: TaskId,
        tag: Tag,
    ) -> TaskId {
        if let Some(task) = self.pool.lookup(target)
            && unsafe { task.as_ref() }.state == State::Pending
        {
            let target_tag = unsafe { task.as_ref() }.tag;
            self.pool.recycle(task);
            self.done.push_back(Completion {
                tag: target_tag,
                result: -libc::ECANCELED,
                flags: 0,
                more: false,
                buffer: None,
            });
            self.done.push_back(Completion {
                tag,
                result: 0,
                flags: 0,
                more: false,
                buffer: None,
            });
            return target;
        }
        self.queue(
            Op::Cancel {
                target: target.user_data(),
            },
            tag,
            Timespec::new(),
        )
    }

    fn queue(
        &mut self,
        op: Op,
        tag: Tag,
        timespec: Timespec,
    ) -> TaskId {
        let task = self.pool.take(op, tag, timespec);
        unsafe { task.as_ref() }.id()
    }

    pub fn wait(
        &mut self,
        timeout: Duration,
    ) -> io::Result<()> {
        self.flush()?;
        if self.done.is_empty() {
            let timespec = Timespec::from(timeout);
            let waited = match self.enter_index {
                Some(index) => self.enter_registered(index, 1, Some(timeout)),
                None => {
                    let args = SubmitArgs::new().timespec(&timespec);
                    self.uring.submitter().submit_with_args(1, &args)
                }
            };
            match waited {
                Ok(_) => {}
                Err(err)
                    if matches!(
                        err.raw_os_error(),
                        Some(libc::ETIME | libc::EINTR | libc::EBUSY)
                    ) => {}
                Err(err) => return Err(err),
            }
        }
        self.reap();
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        while !self.pool.pending.is_empty() {
            let mut queued = false;
            while !self.uring.submission().is_full()
                && let Some(task) = self.pool.pending.pop_front()
            {
                let sqe = unsafe { task.as_ref() }.sqe();
                unsafe { self.uring.submission().push(&sqe) }.expect("checked the queue has room");
                self.pool.launch(task);
                queued = true;
            }
            if self.pool.pending.is_empty() || !queued {
                break;
            }
            match self.enter_index {
                Some(index) => self.enter_registered(index, 0, None)?,
                None => self.uring.submit()?,
            };
        }
        Ok(())
    }

    fn enter_registered(
        &mut self,
        index: u32,
        min_complete: u32,
        timeout: Option<Duration>,
    ) -> io::Result<usize> {
        let to_submit = u32::try_from(self.uring.submission().len()).expect("ring entries fit u32");
        let mut flags = ENTER_REGISTERED_RING;
        if min_complete > 0 {
            flags |= ENTER_GETEVENTS;
        }
        let ts = timeout.map(|t| KernelTimespec {
            tv_sec: i64::try_from(t.as_secs()).unwrap_or(i64::MAX),
            tv_nsec: i64::from(t.subsec_nanos()),
        });
        let arg = ts.as_ref().map(|ts| GeteventsArg {
            sigmask: 0,
            sigmask_sz: 0,
            min_wait_usec: 0,
            ts: std::ptr::from_ref(ts) as u64,
        });
        let (arg_ptr, arg_len) = match &arg {
            Some(arg) => {
                flags |= ENTER_EXT_ARG;
                (
                    std::ptr::from_ref(arg).cast::<libc::c_void>(),
                    size_of::<GeteventsArg>(),
                )
            }
            None => (std::ptr::null(), 0),
        };
        let done = unsafe {
            libc::syscall(
                libc::SYS_io_uring_enter,
                index,
                to_submit,
                min_complete,
                flags,
                arg_ptr,
                arg_len,
            )
        };
        if done < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(usize::try_from(done).unwrap_or(0))
    }

    fn reap(&mut self) {
        let Self {
            uring, pool, done, ..
        } = self;
        for cqe in uring.completion() {
            let more = cqueue::more(cqe.flags());
            let task = pool
                .lookup(TaskId::from_user_data(cqe.user_data()))
                .expect("every completion belongs to a live task");
            let tag = unsafe { task.as_ref() }.tag;
            if !more {
                pool.recycle(task);
            }
            done.push_back(Completion {
                tag,
                result: cqe.result(),
                flags: cqe.flags(),
                more,
                buffer: cqueue::buffer_select(cqe.flags()),
            });
        }
    }

    pub fn enters_registered(&self) -> bool {
        self.enter_index.is_some()
    }

    pub fn has_completions(&self) -> bool {
        !self.done.is_empty()
    }

    pub fn next_completion(&mut self) -> Option<Completion> {
        self.done.pop_front()
    }

    pub fn in_flight(&self) -> usize {
        self.pool.in_flight.len()
    }

    pub fn pending(&self) -> usize {
        self.pool.pending.len()
    }

    pub fn is_idle(&self) -> bool {
        self.pool.pending.is_empty() && self.pool.in_flight.is_empty() && self.done.is_empty()
    }

    pub fn tasks_allocated(&self) -> usize {
        self.pool.allocated()
    }
}
