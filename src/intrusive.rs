// Copyright 2025-2026 NikoMalik
// SPDX-License-Identifier: Apache-2.0

//! intrusive doubly linked list,nodes carry their own links
//!
//! - `Link`: the links inside a node
//! - `Linked`: how to reach the link of a node
//! - `List`: the list of nodes

use std::ptr::NonNull;

pub struct Link<T> {
    next: Option<NonNull<T>>,
    prev: Option<NonNull<T>>,
}

impl<T> Default for Link<T> {
    fn default() -> Self {
        Self {
            next: None,
            prev: None,
        }
    }
}

impl<T> Link<T> {
    pub fn is_linked(&self) -> bool {
        self.next.is_some() || self.prev.is_some()
    }
}

pub trait Linked: Sized {
    fn link(&mut self) -> &mut Link<Self>;
}

pub struct List<T: Linked> {
    head: Option<NonNull<T>>,
    tail: Option<NonNull<T>>,
    len: usize,
}

impl<T: Linked> Default for List<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Linked> List<T> {
    pub const fn new() -> Self {
        Self {
            head: None,
            tail: None,
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub unsafe fn push_back(
        &mut self,
        node: NonNull<T>,
    ) {
        unsafe {
            let link = (*node.as_ptr()).link();
            assert!(
                !link.is_linked() && self.head != Some(node),
                "node is already in a list"
            );
            link.prev = self.tail;
            link.next = None;
            match self.tail {
                Some(tail) => (*tail.as_ptr()).link().next = Some(node),
                None => self.head = Some(node),
            }
        }
        self.tail = Some(node);
        self.len += 1;
    }

    pub fn pop_front(&mut self) -> Option<NonNull<T>> {
        let node = self.head?;
        unsafe { self.unlink(node) };
        Some(node)
    }

    pub unsafe fn remove(
        &mut self,
        node: NonNull<T>,
    ) {
        unsafe { self.unlink(node) };
    }

    unsafe fn unlink(
        &mut self,
        node: NonNull<T>,
    ) {
        assert!(self.len > 0, "remove from an empty list");
        let link = unsafe { (*node.as_ptr()).link() };
        let (prev, next) = (link.prev.take(), link.next.take());
        match prev {
            Some(prev) => unsafe { (*prev.as_ptr()).link().next = next },
            None => self.head = next,
        }
        match next {
            Some(next) => unsafe { (*next.as_ptr()).link().prev = prev },
            None => self.tail = prev,
        }
        self.len -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Node {
        value: u32,
        link: Link<Node>,
    }

    impl Linked for Node {
        fn link(&mut self) -> &mut Link<Self> {
            &mut self.link
        }
    }

    struct Nodes(Vec<NonNull<Node>>);

    impl Drop for Nodes {
        fn drop(&mut self) {
            for node in self.0.drain(..) {
                drop(unsafe { Box::from_raw(node.as_ptr()) });
            }
        }
    }

    fn nodes(n: u32) -> Nodes {
        Nodes(
            (0..n)
                .map(|value| {
                    NonNull::from(Box::leak(Box::new(Node {
                        value,
                        link: Link::default(),
                    })))
                })
                .collect(),
        )
    }

    fn values(list: &mut List<Node>) -> Vec<u32> {
        let mut out = Vec::new();
        while let Some(node) = list.pop_front() {
            out.push(unsafe { node.as_ref() }.value);
        }
        out
    }

    #[test]
    fn fifo_order_and_length() {
        let all = nodes(4);
        let mut list = List::new();
        for &node in &all.0 {
            unsafe { list.push_back(node) };
        }
        assert_eq!(list.len(), 4);
        assert_eq!(values(&mut list), vec![0, 1, 2, 3]);
        assert!(list.is_empty());
    }

    #[test]
    fn remove_from_head_middle_and_tail() {
        let all = nodes(5);
        let mut list = List::new();
        for &node in &all.0 {
            unsafe { list.push_back(node) };
        }
        unsafe {
            list.remove(all.0[2]);
            list.remove(all.0[0]);
            list.remove(all.0[4]);
        }
        assert_eq!(values(&mut list), vec![1, 3]);
        for &node in &all.0 {
            unsafe { list.push_back(node) };
        }
        assert_eq!(
            values(&mut list),
            vec![0, 1, 2, 3, 4],
            "removed nodes are reusable"
        );
    }

    #[test]
    fn node_moves_between_lists() {
        let all = nodes(3);
        let (mut a, mut b) = (List::new(), List::new());
        for &node in &all.0 {
            unsafe { a.push_back(node) };
        }
        while let Some(node) = a.pop_front() {
            unsafe { b.push_back(node) };
        }
        assert!(a.is_empty());
        assert_eq!(values(&mut b), vec![0, 1, 2]);
    }

    #[test]
    #[should_panic(expected = "node is already in a list")]
    fn double_push_panics() {
        let all = nodes(2);
        let mut list = List::new();
        unsafe {
            list.push_back(all.0[0]);
            list.push_back(all.0[1]);
            list.push_back(all.0[0]);
        }
    }
}
