use core::slice;
use std::{
    cell::UnsafeCell,
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

struct Process(String);

#[derive(Copy, Clone)]
struct Write([u8; 10]);

const RING_FACTOR: u8 = 4;
const RING_SIZE: usize = 1 << RING_FACTOR;
const RING_MASK: usize = RING_SIZE - 1;

type Buffer = [Write; RING_SIZE];

#[derive(Debug)]
enum RingBufferError {
    BufferFull,
}
struct RingBuffer {
    head: AtomicUsize,
    tail: AtomicUsize,
    buffer: UnsafeCell<Buffer>,
}

impl RingBuffer {
    fn new() -> Self {
        RingBuffer {
            head: 0.into(),
            tail: 0.into(),
            buffer: [Write([0u8; 10]); RING_SIZE].into(),
        }
    }

    fn publish(&self, w: Write) -> Result<(), RingBufferError> {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        if head - tail == RING_MASK {
            self.head.store(head, Ordering::Release);
            Err(RingBufferError::BufferFull)
        } else {
            println!(
                "publish {} ----- {} -> {} ----- {}",
                tail,
                head,
                tail & RING_MASK,
                head & RING_MASK
            );
            unsafe { (*self.buffer.get())[head & RING_MASK] = w };
            self.head.store(head + 1, Ordering::Release);
            Ok(())
        }
    }

    fn consume(&self, consumer: fn(&[Write]) -> ()) {
        let tail = self.tail.load(Ordering::Relaxed);
        let from = tail & RING_MASK;

        let head = self.head.load(Ordering::Acquire);
        let to = head & RING_MASK;

        if head == tail || from < to {
            let slice = unsafe {
                let ptr = self.buffer.get().cast::<Write>().add(from);
                slice::from_raw_parts(ptr, to - from)
            };
            consumer(slice);
            self.tail.store(head, Ordering::Release);
        } else {
            let slice = unsafe {
                let ptr = self.buffer.get().cast::<Write>().add(from);
                slice::from_raw_parts(ptr, RING_SIZE - from)
            };
            consumer(slice);
            self.tail.store(tail + slice.len(), Ordering::Release);
        };
    }
}

unsafe impl Sync for RingBuffer {}

fn main() {
    let buffer = Arc::new(RingBuffer::new());

    let (processor_sender, processor_receiver) = mpsc::channel();
    let processor_buffer = buffer.clone();
    let processor: thread::JoinHandle<()> = thread::spawn(move || {
        for Process(m) in processor_receiver {
            // println!("procs: {}", m);
            let w = m.as_bytes()[..10].try_into().unwrap();
            loop {
                match processor_buffer.publish(Write(w)) {
                    Ok(_) => break,
                    Err(_) => (),
                }
            }
        }
    });

    let writer = thread::spawn(move || {
        loop {
            buffer.consume(|slice| {
                if !slice.is_empty() {
                    println!("Got {} from consume", slice.len());
                }
                for Write(m) in slice {
                    let msg = str::from_utf8(m).expect("Parsing Errors");
                    if !msg.trim().is_empty() {
                        println!("write: {}", msg);
                    }
                }
            });

            thread::sleep(Duration::from_millis(10));
        }
    });

    let sender1 = processor_sender.clone();
    let producer1 = thread::spawn(move || {
        for i in 0..100 {
            sender1.send(Process(format!("p1-{:>7}", i))).unwrap();
        }
    });

    let sender2 = processor_sender;
    let producer2 = thread::spawn(move || {
        for i in 1..100 {
            sender2.send(Process(format!("p2-{:>7}", i))).unwrap();
        }
    });

    producer1.join().unwrap();
    producer2.join().unwrap();
    processor.join().unwrap();
    writer.join().unwrap();
}
