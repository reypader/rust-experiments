use super::common::{RING_MASK, RING_SIZE, RingBufferError};
use std::{
    cell::UnsafeCell,
    sync::atomic::{
        AtomicUsize,
        Ordering::{self, Acquire},
    },
};
use zerocopy::{FromBytes, FromZeros, IntoBytes};

pub struct MPSCRingBuffer<T> {
    head: AtomicUsize,
    tail: AtomicUsize,
    buffer: UnsafeCell<[T; RING_SIZE]>,
    generations: [AtomicUsize; RING_SIZE],
}

impl<T: FromBytes + IntoBytes + FromZeros> MPSCRingBuffer<T> {
    pub fn new() -> Self {
        MPSCRingBuffer {
            head: 0.into(),
            tail: 0.into(),
            buffer: UnsafeCell::new_zeroed(),
            generations: [const { AtomicUsize::new(0) }; RING_SIZE],
        }
    }

    pub fn publish(&self, w: T) -> Result<(), RingBufferError> {
        let mut head = self.head.load(Ordering::Relaxed);
        loop {
            let tail = self.tail.load(Ordering::Acquire);
            if head.wrapping_sub(tail) >= RING_SIZE {
                return Err(RingBufferError::BufferFull);
            }
            match self.head.compare_exchange_weak(
                head,
                head + 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => head = actual,
            }
        }

        unsafe {
            //safe because consumers can only ever access containers whose generation is greater than or equal to the previous generation they saw
            (*self.buffer.get())[head & RING_MASK] = w;
        };
        self.generations[head & RING_MASK].store(head + 1, Ordering::Release);
        Ok(())
    }

    pub fn consume(&self, mut consumer: impl FnMut(&[T], &[T]) -> ()) {
        let tail = self.tail.load(Ordering::Relaxed);
        let from = tail & RING_MASK;

        let head = self.head.load(Ordering::Acquire);
        let to = head & RING_MASK;

        if head == tail {
            return;
        }

        if to <= from {
            let slice1 = self.find_ready_slice(tail, from, RING_SIZE);
            let slice2 = if slice1.len() < (RING_SIZE - from) {
                &[]
            } else {
                self.find_ready_slice(tail + slice1.len(), 0, to)
            };
            consumer(slice1, slice2);
            self.tail
                .store(tail + slice1.len() + slice2.len(), Ordering::Release);
        } else {
            let slice = self.find_ready_slice(tail, from, to);
            consumer(slice, &[]);
            self.tail.store(tail + slice.len(), Ordering::Release);
        }
    }

    fn find_ready_slice(&self, start_abs: usize, from: usize, to: usize) -> &[T] {
        let buffer = unsafe { &*self.buffer.get() };

        let mut ready_len = 0;
        for i in 0..(to - from) {
            let slot = from + i;
            let expected_ticket = start_abs + i + 1;
            if self.generations[slot].load(Acquire) == expected_ticket {
                ready_len += 1;
            } else {
                break;
            }
        }

        &buffer[from..from + ready_len]
    }
}

unsafe impl<T: Sync> Sync for MPSCRingBuffer<T> {}
// unsafe impl<T: Send> Send for RingBuffer<T> {}
