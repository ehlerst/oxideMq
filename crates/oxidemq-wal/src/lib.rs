//! # oxideMq WAL (Write-Ahead Log)
//!
//! Ultra-low latency, append-only durability engine featuring group commit,
//! crash-recovery, segment rotation, and pluggable storage backends.

pub mod file;
pub mod frame;
pub mod memory;
pub mod recovery;
pub mod segment;

pub use file::FileWal;
pub use frame::{WalRecord, HEADER_SIZE, WAL_MAGIC};
pub use memory::MemoryWal;
pub use recovery::{RecoveryReport, StreamWatermark, WalRecovery};
pub use segment::{WalSegment, WAL_FILE_EXTENSION};

use bytes::Bytes;
use oxidemq_core::error::Result;

/// A trait defining Write-Ahead Log operations.
pub trait WalEngine: Send + Sync {
    /// Appends a payload for a stream at a given logical offset, returning the assigned monotonic sequence number.
    fn append(&self, stream_id: u64, offset: i64, data: &[u8]) -> Result<u64>;

    /// Zero-copy append accepting an owned `Bytes` payload.
    #[inline]
    fn append_bytes(&self, stream_id: u64, offset: i64, data: Bytes) -> Result<u64> {
        self.append(stream_id, offset, &data)
    }

    /// Zero-copy batched append submitting multiple `(stream_id, offset, payload)` entries
    /// in a single WAL commit, returning the last assigned monotonic sequence number.
    fn append_batch(&self, entries: Vec<(u64, i64, Bytes)>) -> Result<u64> {
        let mut last_seq = 0;
        for (stream_id, offset, data) in entries {
            last_seq = self.append_bytes(stream_id, offset, data)?;
        }
        Ok(last_seq)
    }

    /// Flushes all pending writes to durable storage.
    fn flush(&self) -> Result<()>;

    /// Trims stream records that have been confirmed uploaded to object storage up to `up_to_offset`.
    fn trim(&self, stream_id: u64, up_to_offset: i64) -> Result<()>;
}
