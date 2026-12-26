use bytes::{Bytes, BytesMut};
use std::alloc::{alloc, dealloc, Layout};
use std::ops::{Deref, DerefMut};

const fn make_crc32c_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let poly = 0x82F6_3B78u32;
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ poly;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1;
    while t < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
}

const CRC32C_TABLES: [[u32; 256]; 8] = make_crc32c_tables();

#[optimize(speed)]
#[inline]
fn compute_crc32c_sw_extend(initial_crc: u32, data: &[u8]) -> u32 {
    let mut crc = initial_crc ^ 0xFFFF_FFFFu32;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        let low = crc ^ u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        let high = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = CRC32C_TABLES[7][(low & 0xFF) as usize]
            ^ CRC32C_TABLES[6][((low >> 8) & 0xFF) as usize]
            ^ CRC32C_TABLES[5][((low >> 16) & 0xFF) as usize]
            ^ CRC32C_TABLES[4][(low >> 24) as usize]
            ^ CRC32C_TABLES[3][(high & 0xFF) as usize]
            ^ CRC32C_TABLES[2][((high >> 8) & 0xFF) as usize]
            ^ CRC32C_TABLES[1][((high >> 16) & 0xFF) as usize]
            ^ CRC32C_TABLES[0][(high >> 24) as usize];
    }
    for &b in remainder {
        crc = (crc >> 8) ^ CRC32C_TABLES[0][((crc ^ (b as u32)) & 0xFF) as usize];
    }
    crc ^ 0xFFFF_FFFFu32
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
#[inline(always)]
unsafe fn compute_crc32c_x86_sse42_extend(initial_crc: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let mut crc = (initial_crc ^ 0xFFFF_FFFFu32) as u64;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        crc = _mm_crc32_u64(crc, u64::from_le_bytes(*chunk));
    }
    let mut crc32 = crc as u32;
    for &b in remainder {
        crc32 = _mm_crc32_u8(crc32, b);
    }
    crc32 ^ 0xFFFF_FFFFu32
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "crc")]
#[inline(always)]
unsafe fn compute_crc32c_aarch64_hw_extend(initial_crc: u32, data: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd};
    let mut crc = initial_crc ^ 0xFFFF_FFFFu32;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        crc = __crc32cd(crc, u64::from_le_bytes(*chunk));
    }
    for &b in remainder {
        crc = __crc32cb(crc, b);
    }
    crc ^ 0xFFFF_FFFFu32
}

/// Extends an existing CRC32C (Castagnoli) checksum with additional bytes using
/// hardware SSE4.2 / ARMv8 CRC intrinsics with a Slicing-by-8 software fallback.
#[inline]
#[optimize(speed)]
pub fn compute_crc32c_extend(initial_crc: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: Checked SSE4.2 support at runtime.
            return unsafe { compute_crc32c_x86_sse42_extend(initial_crc, data) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: Checked ARMv8 CRC extension at runtime.
            return unsafe { compute_crc32c_aarch64_hw_extend(initial_crc, data) };
        }
    }
    compute_crc32c_sw_extend(initial_crc, data)
}

/// Calculate CRC32C (Castagnoli) using hardware SSE4.2 / ARMv8 CRC intrinsics
/// with a compile-time Slicing-by-8 software fallback (Kafka polynomial 0x1EDC6F41).
#[inline]
#[optimize(speed)]
pub fn compute_crc32c(data: &[u8]) -> u32 {
    compute_crc32c_extend(0, data)
}

/// An aligned memory buffer suitable for Linux `O_DIRECT` raw device I/O.
/// Direct I/O requires buffer addresses and lengths to be multiples of the block size (typically 4096 bytes).
pub struct AlignedBuffer {
    ptr: *mut u8,
    layout: Layout,
    capacity: usize,
    len: usize,
}

// Safety: The buffer owns its allocated memory and is safe to transfer between threads.
unsafe impl Send for AlignedBuffer {}
unsafe impl Sync for AlignedBuffer {}

impl AlignedBuffer {
    pub const DEFAULT_ALIGNMENT: usize = 4096;

    /// Allocate a new buffer aligned to `alignment` bytes (default 4096).
    pub fn new(capacity: usize, alignment: usize) -> Self {
        assert!(alignment > 0 && alignment.is_power_of_two());
        let rounded_capacity = (capacity + alignment - 1) & !(alignment - 1);
        let layout = Layout::from_size_align(rounded_capacity, alignment)
            .expect("Valid memory layout for aligned buffer");

        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }

        Self {
            ptr,
            layout,
            capacity: rounded_capacity,
            len: 0,
        }
    }

    pub fn with_default_alignment(capacity: usize) -> Self {
        Self::new(capacity, Self::DEFAULT_ALIGNMENT)
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Appends a byte slice to the aligned buffer.
    #[optimize(speed)]
    pub fn extend_from_slice(&mut self, data: &[u8]) -> bool {
        if self.len + data.len() > self.capacity {
            return false;
        }
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(self.len), data.len());
        }
        self.len += data.len();
        true
    }

    /// Sets the length manually (e.g. after a direct read).
    ///
    /// # Safety
    /// Caller must ensure `new_len <= self.capacity` and bytes up to `new_len` are initialized.
    pub unsafe fn set_len(&mut self, new_len: usize) {
        assert!(new_len <= self.capacity);
        self.len = new_len;
    }

    /// Returns a raw pointer to the aligned memory.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    /// Returns a mutable raw pointer to the aligned memory.
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }

    /// Converts the initialized prefix into an immutable `Bytes` object without copying if possible,
    /// or by slicing into a new Bytes.
    pub fn to_bytes(&self) -> Bytes {
        Bytes::copy_from_slice(&self[..self.len])
    }
}

impl Deref for AlignedBuffer {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl DerefMut for AlignedBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        unsafe {
            dealloc(self.ptr, self.layout);
        }
    }
}

/// Helper for splitting a byte stream efficiently.
pub fn slice_range(bytes: &Bytes, start: usize, len: usize) -> Bytes {
    bytes.slice(start..start + len)
}

/// Zero-copy byte ring buffer utilities.
#[derive(Debug, Default)]
pub struct ByteAccumulator {
    inner: BytesMut,
}

impl ByteAccumulator {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: BytesMut::with_capacity(capacity),
        }
    }

    pub fn extend_from_slice(&mut self, slice: &[u8]) {
        self.inner.extend_from_slice(slice);
    }

    pub fn freeze(&mut self) -> Bytes {
        self.inner.split().freeze()
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crc32c() {
        assert_eq!(compute_crc32c(b"123456789"), 0xE3069283);
        let data = b"oxideMq-streaming-storage";
        let crc1 = compute_crc32c(data);
        let crc2 = compute_crc32c(data);
        assert_eq!(crc1, crc2);
        assert_ne!(crc1, 0);
    }

    #[test]
    fn test_aligned_buffer() {
        let mut buf = AlignedBuffer::with_default_alignment(8192);
        assert_eq!(buf.capacity() % 4096, 0);
        assert_eq!((buf.as_ptr() as usize) % 4096, 0);
        assert!(buf.is_empty());
        assert_eq!(buf.len(), 0);

        let test_data = b"hello direct io world";
        assert!(buf.extend_from_slice(test_data));
        assert!(!buf.is_empty());
        assert_eq!(buf.len(), test_data.len());
        assert_eq!(&buf[..], test_data);
        assert_eq!(buf.to_bytes().as_ref(), test_data);

        // Mutate through DerefMut
        buf[0] = b'H';
        assert_eq!(&buf[0..1], b"H");

        // Pointer manipulation
        assert!(!buf.as_mut_ptr().is_null());
        unsafe {
            buf.set_len(5);
        }
        assert_eq!(buf.len(), 5);
        assert_eq!(&buf[..], b"Hello");

        buf.clear();
        assert!(buf.is_empty());

        // Capacity overflow
        let large = vec![0u8; buf.capacity() + 1];
        assert!(!buf.extend_from_slice(&large));
    }

    #[test]
    fn test_byte_accumulator() {
        let mut acc = ByteAccumulator::with_capacity(64);
        assert!(acc.is_empty());
        acc.extend_from_slice(b"record-batch-1");
        assert_eq!(acc.len(), 14);
        assert!(!acc.is_empty());
        let frozen = acc.freeze();
        assert_eq!(frozen.as_ref(), b"record-batch-1");
        assert_eq!(acc.len(), 0);
        assert!(acc.is_empty());

        let default_acc = ByteAccumulator::default();
        assert!(default_acc.is_empty());
    }

    #[test]
    fn test_slice_range() {
        let b = Bytes::from_static(b"0123456789");
        let sliced = slice_range(&b, 2, 4);
        assert_eq!(sliced.as_ref(), b"2345");
    }

    #[test]
    fn test_crc32c_extend_matches_contiguous() {
        let part1: Vec<u8> = (0..28u8).collect();
        let part2: Vec<u8> = (0..4099).map(|i| (i * 31) as u8).collect();
        let mut combined = Vec::with_capacity(part1.len() + part2.len());
        combined.extend_from_slice(&part1);
        combined.extend_from_slice(&part2);

        let expected = compute_crc32c(&combined);
        let extended = compute_crc32c_extend(compute_crc32c(&part1), &part2);
        assert_eq!(extended, expected);
        assert_eq!(
            compute_crc32c_sw_extend(compute_crc32c_sw_extend(0, &part1), &part2),
            expected
        );
    }
}
