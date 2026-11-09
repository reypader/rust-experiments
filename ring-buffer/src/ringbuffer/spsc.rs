use super::common::{RING_MASK, RING_SIZE, RingBufferError};
use std::{
    cell::UnsafeCell,
    sync::atomic::{AtomicUsize, Ordering},
};
use zerocopy::{FromBytes, FromZeros, IntoBytes};
pub struct SPSCRingBuffer<T> {
    head: AtomicUsize,
    tail: AtomicUsize,
    buffer: UnsafeCell<[T; RING_SIZE]>,
}

impl<T: FromBytes + IntoBytes + FromZeros> SPSCRingBuffer<T> {
    pub fn new() -> Self {
        SPSCRingBuffer {
            head: 0.into(),
            tail: 0.into(),
            buffer: UnsafeCell::new_zeroed(),
        }
    }

    pub fn publish(&self, w: T) -> Result<(), RingBufferError> {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        if head.wrapping_sub(tail) >= RING_SIZE {
            Err(RingBufferError::BufferFull)
        } else {
            unsafe { (*self.buffer.get())[head & RING_MASK] = w };
            self.head.store(head + 1, Ordering::Release);
            Ok(())
        }
    }

    pub fn consume(&self, mut consumer: impl FnMut(&[T], &[T]) -> ()) {
        let tail = self.tail.load(Ordering::Relaxed);
        let from = tail & RING_MASK;

        let head = self.head.load(Ordering::Acquire);
        let to = head & RING_MASK;

        if head == tail {
            return;
        }

        let buffer = unsafe { &*self.buffer.get() };
        if to <= from {
            let slice1 = &buffer[from..RING_SIZE];
            let slice2 = &buffer[0..to];
            consumer(slice1, slice2);
            self.tail
                .store(tail + slice1.len() + slice2.len(), Ordering::Release);
        } else {
            let slice = &buffer[from..to];
            consumer(slice, &[]);
            self.tail.store(tail + slice.len(), Ordering::Release);
        }
    }
}

unsafe impl<T: Sync> Sync for SPSCRingBuffer<T> {}
// unsafe impl<T: Send> Send for RingBuffer<T> {}
