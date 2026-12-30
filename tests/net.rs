// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

#![cfg(not(miri))]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::{Duration, Instant};

use uringo::{Completion, Ring, Tag, Target};

const ACCEPT: u8 = 1;
const RECV: u8 = 2;
const SEND: u8 = 3;
const CLOSE: u8 = 4;
const GROUP: u16 = 7;

struct Io {
    ring: Ring,
    stash: Vec<Completion>,
}

impl Io {
    fn new() -> Self {
        Self {
            ring: Ring::new(64).expect("ring"),
            stash: Vec::new(),
        }
    }

    fn next(
        &mut self,
        kind: u8,
    ) -> Completion {
        let start = Instant::now();
        loop {
            if let Some(at) = self.stash.iter().position(|c| c.tag.kind() == kind) {
                return self.stash.remove(at);
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "no completion of kind {kind}"
            );
            self.ring.wait(Duration::from_millis(10)).expect("wait");
            while let Some(done) = self.ring.next_completion() {
                self.stash.push(done);
            }
        }
    }
}

fn accept_one(
    io: &mut Io,
    listener: &TcpListener,
) -> (TcpStream, RawFd) {
    let client = TcpStream::connect(listener.local_addr().expect("addr")).expect("connect");
    let done = io.next(ACCEPT);
    assert!(done.result >= 0, "accept failed: {}", done.result);
    assert!(done.more, "multishot accept stays armed");
    (client, done.result)
}

#[test]
fn multishot_accept_takes_many_clients_with_one_task() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let mut io = Io::new();
    io.ring
        .accept_multi(listener.as_raw_fd(), Tag::new(ACCEPT, 0));
    let mut fds = Vec::new();
    for _ in 0..3 {
        let (client, fd) = accept_one(&mut io, &listener);
        fds.push((client, unsafe { OwnedFd::from_raw_fd(fd) }));
    }
    assert_eq!(
        io.ring.in_flight(),
        1,
        "still one accept task in the kernel"
    );
}

#[test]
fn recv_fills_provided_buffers_and_send_reaches_the_client() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let mut io = Io::new();
    io.ring.provide_buffers(GROUP, 8, 64).expect("buffers");
    io.ring
        .accept_multi(listener.as_raw_fd(), Tag::new(ACCEPT, 0));
    let (mut client, fd) = accept_one(&mut io, &listener);
    io.ring.recv_multi(Target::Fd(fd), GROUP, Tag::new(RECV, 1));
    for round in 0..20 {
        let message = format!("ping {round}");
        client.write_all(message.as_bytes()).expect("client write");
        let done = io.next(RECV);
        let len = usize::try_from(done.result).expect("data, not an error");
        let bid = done.buffer.expect("recv picked a buffer");
        assert_eq!(
            io.ring.buffer(GROUP, bid, len),
            message.as_bytes(),
            "round {round}"
        );
        assert!(done.more);
        io.ring.recycle_buffer(GROUP, bid);
    }
    let reply = b"+PONG\r\n".to_vec();
    unsafe { io.ring.send(Target::Fd(fd), &reply, Tag::new(SEND, 1)) };
    assert_eq!(io.next(SEND).result, 7);
    let mut got = [0u8; 7];
    client.read_exact(&mut got).expect("client read");
    assert_eq!(&got, b"+PONG\r\n");
    io.ring.shutdown(Target::Fd(fd), Tag::new(CLOSE, 1));
    assert_eq!(io.next(CLOSE).result, 0);
    let eof = io.next(RECV);
    assert_eq!(
        (eof.result, eof.more),
        (0, false),
        "shutdown ends the multishot recv"
    );
    io.ring.close(fd, Tag::new(CLOSE, 2));
    assert_eq!(io.next(CLOSE).result, 0);
    let mut rest = Vec::new();
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("timeout");
    assert_eq!(client.read_to_end(&mut rest).expect("eof after close"), 0);
}

#[test]
fn close_alone_keeps_the_socket_open_while_recv_is_armed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let mut io = Io::new();
    io.ring.provide_buffers(GROUP, 4, 16).expect("buffers");
    io.ring
        .accept_multi(listener.as_raw_fd(), Tag::new(ACCEPT, 0));
    let (mut client, fd) = accept_one(&mut io, &listener);
    io.ring.recv_multi(Target::Fd(fd), GROUP, Tag::new(RECV, 1));
    io.ring.wait(Duration::from_millis(5)).expect("arm recv");
    io.ring.close(fd, Tag::new(CLOSE, 1));
    assert_eq!(io.next(CLOSE).result, 0);
    client
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("timeout");
    let mut byte = [0u8; 1];
    let read = client.read(&mut byte);
    assert!(
        read.is_err(),
        "no EOF: the armed recv still holds the socket, got {read:?}"
    );
    client.write_all(b"late").expect("socket is still alive");
    let done = io.next(RECV);
    assert_eq!(
        done.result, 4,
        "the old recv still delivers data after close"
    );
}

#[test]
fn running_out_of_buffers_stops_recv_until_they_come_back() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let mut io = Io::new();
    io.ring.provide_buffers(GROUP, 2, 16).expect("buffers");
    io.ring
        .accept_multi(listener.as_raw_fd(), Tag::new(ACCEPT, 0));
    let (mut client, fd) = accept_one(&mut io, &listener);
    io.ring.recv_multi(Target::Fd(fd), GROUP, Tag::new(RECV, 1));
    let mut held = Vec::new();
    for _ in 0..2 {
        client.write_all(b"abc").expect("write");
        let done = io.next(RECV);
        assert_eq!(done.result, 3);
        held.push(done.buffer.expect("buffer"));
    }
    client.write_all(b"xyz").expect("write");
    let done = io.next(RECV);
    assert_eq!(done.result, -libc::ENOBUFS);
    assert!(
        !done.more,
        "the kernel drops a multishot recv without buffers"
    );
    for bid in held {
        io.ring.recycle_buffer(GROUP, bid);
    }
    io.ring.recv_multi(Target::Fd(fd), GROUP, Tag::new(RECV, 2));
    let done = io.next(RECV);
    assert_eq!(done.result, 3);
    let bid = done.buffer.expect("buffer");
    assert_eq!(
        io.ring.buffer(GROUP, bid, 3),
        b"xyz",
        "data waited in the socket"
    );
    drop(unsafe { OwnedFd::from_raw_fd(fd) });
}

#[test]
fn fixed_file_slots_carry_recv_send_and_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let mut io = Io::new();
    io.ring.register_files(4).expect("sparse table");
    io.ring.provide_buffers(GROUP, 4, 64).expect("buffers");
    io.ring
        .accept_multi(listener.as_raw_fd(), Tag::new(ACCEPT, 0));
    let (mut client, fd) = accept_one(&mut io, &listener);
    io.ring.set_file(2, fd).expect("install");
    io.ring
        .recv_multi(Target::Fixed(2), GROUP, Tag::new(RECV, 1));
    client.write_all(b"via slot").expect("write");
    let done = io.next(RECV);
    let len = usize::try_from(done.result).expect("data");
    let bid = done.buffer.expect("buffer");
    assert_eq!(io.ring.buffer(GROUP, bid, len), b"via slot");
    io.ring.recycle_buffer(GROUP, bid);
    let reply = b"+OK\r\n".to_vec();
    unsafe { io.ring.send(Target::Fixed(2), &reply, Tag::new(SEND, 1)) };
    assert_eq!(io.next(SEND).result, 5);
    let mut got = [0u8; 5];
    client.read_exact(&mut got).expect("read");
    assert_eq!(&got, b"+OK\r\n");
    io.ring.shutdown(Target::Fixed(2), Tag::new(CLOSE, 1));
    assert_eq!(io.next(CLOSE).result, 0);
    let eof = io.next(RECV);
    assert_eq!((eof.result, eof.more), (0, false));
    io.ring.set_file(2, -1).expect("clear the slot");
    drop(unsafe { OwnedFd::from_raw_fd(fd) });
}
