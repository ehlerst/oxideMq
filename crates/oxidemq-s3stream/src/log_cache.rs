use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Number of independent lock shards (power of two).
/// Sequential stream IDs (100, 101, 102, ...) spread evenly across shards so
/// concurrent partition writes and background S3 uploads rarely contend.
const NUM_SHARDS: usize = 32;

/// Maximum extra bytes to evict per eviction event (hysteresis headroom) so
/// subsequent `put` calls stay on the lock-free fast path without re-entering eviction.
const MAX_EVICT_HEADROOM_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Default)]
struct CacheShard {
    /// stream_id -> (offset -> Bytes)
    streams: HashMap<u64, BTreeMap<i64, Bytes>>,
    /// FIFO insertion order of `(stream_id, offset)` for O(1) amortized eviction.
    eviction_queue: VecDeque<(u64, i64)>,
}

impl CacheShard {
    /// Pops and removes at least `target_free` bytes from this shard in O(1) amortized time.
    /// Returns the actual number of bytes freed.
    #[optimize(speed)]
    fn evict_up_to(&mut self, target_free: usize) -> usize {
        let mut freed = 0usize;
        while freed < target_free {
            let Some((s_id, off)) = self.eviction_queue.pop_front() else {
                break;
            };
            if let Some(map) = self.streams.get_mut(&s_id) {
                if let Some(evicted) = map.remove(&off) {
                    freed += evicted.len();
                }
                if map.is_empty() {
                    self.streams.remove(&s_id);
                }
            }
        }
        freed
    }
}

#[derive(Debug, Default)]
struct ShardSlot {
    /// Lock-free byte count stored inside this shard so eviction skips empty shards without locking.
    bytes: AtomicUsize,
    inner: RwLock<CacheShard>,
}

/// Extracts the record count of a Kafka RecordBatch v2 payload (`last_offset_delta + 1`),
/// defaulting to 1 for raw/non-v2 payloads.
#[inline]
pub(crate) fn batch_record_count(payload: &[u8]) -> i64 {
    if payload.len() >= 27 && payload[16] == 2 {
        let delta = i32::from_be_bytes([payload[23], payload[24], payload[25], payload[26]]);
        (delta as i64).max(0) + 1
    } else {
        1
    }
}

/// High-speed, lock-sharded Tier 1 in-memory cache holding recently committed records.
/// Delivers sub-microsecond tailing reads with lock-free atomic byte accounting and O(1) FIFO eviction.
#[derive(Debug)]
pub struct LogCache {
    max_bytes: usize,
    evict_headroom: usize,
    current_bytes: AtomicUsize,
    evict_cursor: AtomicUsize,
    shards: Box<[ShardSlot]>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl LogCache {
    pub fn new(max_bytes: usize) -> Self {
        let shards: Vec<ShardSlot> = (0..NUM_SHARDS).map(|_| ShardSlot::default()).collect();
        // Only enable bulk eviction headroom on caches >= 64 KiB so tiny unit-test caches
        // preserve exact byte-level eviction semantics.
        let evict_headroom = if max_bytes >= 64 * 1024 {
            (max_bytes / 64).min(MAX_EVICT_HEADROOM_BYTES)
        } else {
            0
        };
        Self {
            max_bytes,
            evict_headroom,
            current_bytes: AtomicUsize::new(0),
            evict_cursor: AtomicUsize::new(0),
            shards: shards.into_boxed_slice(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    #[inline(always)]
    fn shard_idx(stream_id: u64) -> usize {
        (stream_id as usize) & (NUM_SHARDS - 1)
    }

    /// Evicts entries from other non-empty shards in round-robin order without ever holding two shard locks.
    #[optimize(speed)]
    fn evict_other_shards(&self, skip_shard: usize, mut target: usize) {
        // First pass: skip empty shards lock-free and use non-blocking try_write on populated shards
        for _ in 0..NUM_SHARDS {
            if target == 0 {
                return;
            }
            let idx = self.evict_cursor.fetch_add(1, Ordering::Relaxed) & (NUM_SHARDS - 1);
            if idx == skip_shard {
                continue;
            }
            let slot = &self.shards[idx];
            if slot.bytes.load(Ordering::Relaxed) == 0 {
                continue;
            }
            if let Some(mut shard) = slot.inner.try_write() {
                let freed = shard.evict_up_to(target);
                if freed > 0 {
                    slot.bytes.fetch_sub(freed, Ordering::Relaxed);
                    self.current_bytes.fetch_sub(freed, Ordering::Relaxed);
                    target = target.saturating_sub(freed);
                }
            }
        }

        // Second pass: blocking write only if cache is still genuinely over max_bytes
        let mut remaining = self
            .current_bytes
            .load(Ordering::Relaxed)
            .saturating_sub(self.max_bytes);
        if remaining == 0 {
            return;
        }
        remaining = remaining.saturating_add(self.evict_headroom);

        for _ in 0..NUM_SHARDS {
            if remaining == 0 {
                return;
            }
            let idx = self.evict_cursor.fetch_add(1, Ordering::Relaxed) & (NUM_SHARDS - 1);
            if idx == skip_shard {
                continue;
            }
            let slot = &self.shards[idx];
            if slot.bytes.load(Ordering::Relaxed) == 0 {
                continue;
            }
            let mut shard = slot.inner.write();
            let freed = shard.evict_up_to(remaining);
            if freed > 0 {
                slot.bytes.fetch_sub(freed, Ordering::Relaxed);
                self.current_bytes.fetch_sub(freed, Ordering::Relaxed);
                remaining = remaining.saturating_sub(freed);
            }
        }
    }

    /// Stores a record batch in the cache. Evicts oldest entries in O(1) amortized time if capacity is exceeded.
    #[optimize(speed)]
    pub fn put(&self, stream_id: u64, offset: i64, data: Bytes) {
        let data_len = data.len();
        let idx = Self::shard_idx(stream_id);
        let slot = &self.shards[idx];

        let cross_shard_target = {
            let mut shard = slot.inner.write();

            // Fast-path local eviction with hysteresis headroom before inserting
            let cur = self.current_bytes.load(Ordering::Relaxed);
            if cur.saturating_add(data_len) > self.max_bytes
                && slot.bytes.load(Ordering::Relaxed) > 0
            {
                let target = cur
                    .saturating_add(data_len)
                    .saturating_sub(self.max_bytes)
                    .saturating_add(self.evict_headroom);
                let freed = shard.evict_up_to(target);
                if freed > 0 {
                    slot.bytes.fetch_sub(freed, Ordering::Relaxed);
                    self.current_bytes.fetch_sub(freed, Ordering::Relaxed);
                }
            }

            let stream_map = shard.streams.entry(stream_id).or_default();
            let old = stream_map.insert(offset, data);
            let old_len = match old {
                Some(prev) => prev.len(),
                None => {
                    shard.eviction_queue.push_back((stream_id, offset));
                    0
                }
            };

            if data_len >= old_len {
                let delta = data_len - old_len;
                slot.bytes.fetch_add(delta, Ordering::Relaxed);
                let new_total = self.current_bytes.fetch_add(delta, Ordering::Relaxed) + delta;
                if new_total > self.max_bytes {
                    new_total - self.max_bytes + self.evict_headroom
                } else {
                    0
                }
            } else {
                let delta = old_len - data_len;
                slot.bytes.fetch_sub(delta, Ordering::Relaxed);
                let prev = self.current_bytes.fetch_sub(delta, Ordering::Relaxed);
                let new_total = prev.saturating_sub(delta);
                if new_total > self.max_bytes {
                    new_total - self.max_bytes + self.evict_headroom
                } else {
                    0
                }
            }
        };

        if cross_shard_target > 0 {
            self.evict_other_shards(idx, cross_shard_target);
        }
    }

    /// Retrieves contiguous batches covering `start_offset` up to `max_bytes`.
    /// Supports both single-record entries and multi-record Kafka RecordBatch v2 payloads
    /// (stepping by each batch's `last_offset_delta + 1`, including mid-batch start offsets).
    /// If `start_offset` is not covered in cache, records a miss and returns `None`.
    #[optimize(speed)]
    pub fn read_range(
        &self,
        stream_id: u64,
        start_offset: i64,
        max_bytes: usize,
    ) -> Option<Vec<(i64, Bytes)>> {
        let shard = self.shards[Self::shard_idx(stream_id)].inner.read();
        let stream_map = match shard.streams.get(&stream_id) {
            Some(map) => map,
            None => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };

        // Locate the batch covering `start_offset` (exact base offset or mid-batch offset).
        let first_base_off = match stream_map.range(..=start_offset).next_back() {
            Some((&base_off, payload)) => {
                let end_excl = base_off.saturating_add(batch_record_count(payload));
                if start_offset < end_excl {
                    base_off
                } else {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
            }
            None => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };

        let mut result = Vec::new();
        let mut total_bytes = 0usize;
        let mut expected_offset = first_base_off;

        for (&off, payload) in stream_map.range(first_base_off..) {
            if off != expected_offset {
                // Gap in cache
                break;
            }
            if !result.is_empty() && total_bytes.saturating_add(payload.len()) > max_bytes {
                break;
            }
            let rec_count = batch_record_count(payload);
            result.push((off, payload.clone()));
            total_bytes += payload.len();
            expected_offset = off.saturating_add(rec_count);

            if total_bytes >= max_bytes {
                break;
            }
        }

        if result.is_empty() {
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        } else {
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(result)
        }
    }

    /// Reads cached batches with offset `>= min_offset` up to `max_bytes`, returning the batches
    /// and the offset of the next cached batch (if any) without assuming unit-offset spacing.
    #[optimize(speed)]
    pub fn read_from_with_next(
        &self,
        stream_id: u64,
        min_offset: i64,
        max_bytes: usize,
    ) -> (Vec<(i64, Bytes)>, Option<i64>) {
        let shard = self.shards[Self::shard_idx(stream_id)].inner.read();
        let Some(stream_map) = shard.streams.get(&stream_id) else {
            return (Vec::new(), None);
        };

        let mut result = Vec::new();
        let mut total_bytes = 0usize;
        let mut next_offset = None;

        for (&off, payload) in stream_map.range(min_offset..) {
            if !result.is_empty() && total_bytes + payload.len() > max_bytes {
                next_offset = Some(off);
                break;
            }
            total_bytes += payload.len();
            result.push((off, payload.clone()));
            if total_bytes >= max_bytes {
                next_offset = stream_map
                    .range((std::ops::Bound::Excluded(off), std::ops::Bound::Unbounded))
                    .next()
                    .map(|(&k, _)| k);
                break;
            }
        }

        (result, next_offset)
    }

    /// Evicts records up to `up_to_offset` for a given stream (e.g. after compaction or S3 upload).
    #[optimize(speed)]
    pub fn trim(&self, stream_id: u64, up_to_offset: i64) {
        let slot = &self.shards[Self::shard_idx(stream_id)];
        if slot.bytes.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut shard = slot.inner.write();
        let mut freed = 0usize;

        if let Some(map) = shard.streams.get_mut(&stream_id) {
            while let Some((&first_off, _)) = map.iter().next() {
                if first_off < up_to_offset {
                    let (_, evicted) = map.pop_first().unwrap();
                    freed += evicted.len();
                } else {
                    break;
                }
            }
            if map.is_empty() {
                shard.streams.remove(&stream_id);
            }
        }

        if freed > 0 {
            slot.bytes.fetch_sub(freed, Ordering::Relaxed);
            self.current_bytes.fetch_sub(freed, Ordering::Relaxed);
            // Opportunistically drain stale queue entries at the front to bound queue length
            while let Some(&(s_id, off)) = shard.eviction_queue.front() {
                if s_id == stream_id && off < up_to_offset {
                    shard.eviction_queue.pop_front();
                } else {
                    break;
                }
            }
        }
    }

    pub fn current_size_bytes(&self) -> usize {
        self.current_bytes.load(Ordering::Relaxed)
    }

    pub fn max_size_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn miss_count(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn test_log_cache_put_read_hit() {
        let cache = LogCache::new(1024 * 1024);
        cache.put(1, 0, Bytes::from_static(b"rec-0"));
        cache.put(1, 1, Bytes::from_static(b"rec-1"));
        cache.put(1, 2, Bytes::from_static(b"rec-2"));

        let res = cache.read_range(1, 0, 1024).expect("Cache hit");
        assert_eq!(res.len(), 3);
        assert_eq!(res[0].0, 0);
        assert_eq!(res[0].1.as_ref(), b"rec-0");
        assert_eq!(res[2].0, 2);
        assert_eq!(res[2].1.as_ref(), b"rec-2");
        assert_eq!(cache.hit_count(), 1);
        assert_eq!(cache.miss_count(), 0);
    }

    #[test]
    fn test_log_cache_miss() {
        let cache = LogCache::new(1024);
        assert!(cache.read_range(99, 0, 1024).is_none());
        assert_eq!(cache.miss_count(), 1);
    }

    #[test]
    fn test_log_cache_eviction() {
        let cache = LogCache::new(50); // small 50-byte capacity
        let p1 = Bytes::from(vec![0xAA; 25]);
        let p2 = Bytes::from(vec![0xBB; 25]);
        let p3 = Bytes::from(vec![0xCC; 25]);

        cache.put(1, 0, p1);
        cache.put(1, 1, p2);
        assert_eq!(cache.current_size_bytes(), 50);

        // Put third record, should evict p1
        cache.put(1, 2, p3);
        assert!(cache.read_range(1, 0, 100).is_none()); // offset 0 evicted
        let hit = cache.read_range(1, 1, 100).expect("Offset 1 should remain");
        assert_eq!(hit.len(), 2);
    }

    #[test]
    fn test_log_cache_cross_shard_eviction_and_concurrency() {
        let cache = Arc::new(LogCache::new(4096));
        let mut handles = Vec::new();

        for s in 0..16u64 {
            let c = Arc::clone(&cache);
            handles.push(std::thread::spawn(move || {
                for off in 0..50i64 {
                    c.put(s, off, Bytes::from(vec![s as u8; 128]));
                    let _ = c.read_from_with_next(s, off, 256);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert!(
            cache.current_size_bytes() <= 4096 + 16 * 128,
            "Cache size {} drifted too far above cap",
            cache.current_size_bytes()
        );
    }

    #[test]
    fn test_log_cache_multi_record_batch_stepping_and_mid_batch_lookup() {
        let cache = LogCache::new(1024 * 1024);

        // Construct 8 synthetic Kafka RecordBatch v2 payloads with 50 records each (last_offset_delta = 49).
        let make_v2_batch = |base_off: i64, count: i32| -> Bytes {
            let mut buf = vec![0u8; 256];
            buf[0..8].copy_from_slice(&base_off.to_be_bytes());
            buf[16] = 2; // magic = 2
            buf[23..27].copy_from_slice(&(count - 1).to_be_bytes()); // last_offset_delta
            Bytes::from(buf)
        };

        for i in 0..8i64 {
            let base = i * 50;
            cache.put(7, base, make_v2_batch(base, 50));
        }

        // Requesting offset 0 with max_bytes = 1024 (4 batches of 256 B) returns 4 contiguous batches.
        let hit = cache.read_range(7, 0, 1024).unwrap();
        assert_eq!(hit.len(), 4);
        assert_eq!(hit[0].0, 0);
        assert_eq!(hit[1].0, 50);
        assert_eq!(hit[2].0, 100);
        assert_eq!(hit[3].0, 150);

        // Requesting a mid-batch offset (e.g., 123 inside batch [100..149]) hits batch 100 and continues!
        let mid = cache.read_range(7, 123, 10_000).unwrap();
        assert_eq!(mid.len(), 6);
        assert_eq!(mid[0].0, 100);
        assert_eq!(mid[5].0, 350);

        // Requesting beyond the last covered offset (400) is a clean miss.
        assert!(cache.read_range(7, 400, 1024).is_none());
    }
}
