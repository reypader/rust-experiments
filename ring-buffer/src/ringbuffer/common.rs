#[derive(Debug)]
pub enum RingBufferError {
    BufferFull,
}

pub const RING_FACTOR: u8 = 4;
pub const RING_SIZE: usize = 1 << RING_FACTOR;
pub const RING_MASK: usize = RING_SIZE - 1;
