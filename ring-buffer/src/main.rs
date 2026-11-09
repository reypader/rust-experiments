mod ringbuffer;

use ringbuffer::{RingBufferError, SPSCRingBuffer};
use std::{
    cell::UnsafeCell,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use zerocopy::{FromBytes, IntoBytes};

use crate::ringbuffer::MPSCRingBuffer;

///
struct Process(i32);

#[repr(C)]
#[derive(FromBytes, IntoBytes)]
struct TestData {
    some_number: i32,
}

fn test_spsc() {
    let buffer = Arc::new(SPSCRingBuffer::new());
    let count = 20_000;
    let processor_buffer1 = buffer.clone();
    let producer1 = thread::spawn(move || {
        for i in 0..count {
            loop {
                match processor_buffer1.publish(TestData { some_number: i }) {
                    Ok(_) => {
                        break;
                    }
                    Err(x) => {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
            }
        }
    });

    let processor_buffer2 = buffer.clone();
    let producer2 = thread::spawn(move || {
        for i in count..count * 2 {
            loop {
                match processor_buffer2.publish(TestData { some_number: i }) {
                    Ok(_) => {
                        break;
                    }

                    Err(x) => {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
            }
        }
    });

    let mut collected = Vec::with_capacity((count * 2) as usize);

    let writer_buffer = buffer.clone();
    loop {
        writer_buffer.consume(|slice1, slice2| {
            for item in slice1.iter().chain(slice2) {
                collected.push(item.some_number);
            }
        });

        if producer1.is_finished() && producer2.is_finished() {
            // Drain any remaining items
            for _ in 0..10 {
                writer_buffer.consume(|s1, s2| {
                    for item in s1.iter().chain(s2) {
                        collected.push(item.some_number);
                    }
                });
            }
            break;
        }
    }
    println!("Target expected: {}", count * 2);
    println!("Total collected: {}", collected.len());
}

fn test_mpsc() {
    let buffer = Arc::new(MPSCRingBuffer::new());
    let count = 20_000;
    let processor_buffer1 = buffer.clone();
    let producer1 = thread::spawn(move || {
        for i in 0..count {
            loop {
                match processor_buffer1.publish(TestData { some_number: i }) {
                    Ok(_) => {
                        break;
                    }
                    Err(x) => {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
            }
        }
    });

    let processor_buffer2 = buffer.clone();
    let producer2 = thread::spawn(move || {
        for i in count..count * 2 {
            loop {
                match processor_buffer2.publish(TestData { some_number: i }) {
                    Ok(_) => {
                        break;
                    }

                    Err(x) => {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
            }
        }
    });

    let mut collected = Vec::with_capacity((count * 2) as usize);

    let writer_buffer = buffer.clone();
    loop {
        writer_buffer.consume(|slice1, slice2| {
            for item in slice1.iter().chain(slice2) {
                collected.push(item.some_number);
            }
        });

        if producer1.is_finished() && producer2.is_finished() {
            // Drain any remaining items
            for _ in 0..10 {
                writer_buffer.consume(|s1, s2| {
                    for item in s1.iter().chain(s2) {
                        collected.push(item.some_number);
                    }
                });
            }
            break;
        }
    }
    println!("Target expected: {}", count * 2);
    println!("Total collected: {}", collected.len());
}

fn main() {
    test_spsc();
    test_mpsc();
}
