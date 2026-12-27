use crate::format::S3DataBlock;
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

const NUM_SHARDS: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockKey {
    pub object_key: String,
    pub stream_id: u64,
    pub start_offset: i64,
}

impl BlockKey {
    pub fn new(object_key: impl Into<String>, stream_id: u64, start_offset: i64) -> Self {
        Self {
            object_key: object_key.into(),
            stream_id,
            start_offset,
        }
    }
}

#[derive(Debug, Clone)]
enum CachedEntry {
    Single(Bytes),
    /// Pre-verified, zero-copy sliced blocks from a compacted or multi-block S3 object,
    /// sorted by `start_offset` for O(log N) binary search with zero re-hashing or memcpy.
    Blocks {
        blocks: Arc<Vec<S3DataBlock>>,
        byte_len: usize,
    },
}

impl CachedEntry {
    #[inline]
    fn byte_len(&self) -> usize {
        match self {
            CachedEntry::Single(b) => b.len(),
            CachedEntry::Blocks { byte_len, .. } => *byte_len,
        }
    }
}

#[derive(Debug, Default)]
struct BlockShard {
    entries: HashMap<BlockKey, CachedEntry>,
    fifo_order: VecDeque<BlockKey>,
}

impl BlockShard {
    #[optimize(speed)]
    fn evict_up_to(&mut self, target_bytes: usize) -> usize {
        let mut freed = 0usize;
        while freed < target_bytes {
            let Some(old_key) = self.fifo_order.pop_front() else {
                break;
            };
            if let Some(old_entry) = self.entries.remove(&old_key) {
                freed += old_entry.byte_len();
            }
        }
        freed
    }
}

#[derive(Debug, Default)]
struct ShardSlot {
    inner: RwLock<BlockShard>,
    bytes: AtomicUsize,
}

/// Sharded Tier 2 high-performance cache storing verified, zero-copy S3 data blocks
/// and pre-indexed compacted S3 objects for historical readers.
/// Read hits take only a per-shard read lock (zero write-lock contention, O(1) lookup).
#[derive(Debug)]
pub struct BlockCache {
    max_bytes: usize,
    current_bytes: AtomicUsize,
    evict_cursor: AtomicUsize,
    shards: [ShardSlot; NUM_SHARDS],
    hits: AtomicU64,
    misses: AtomicU64,
}

impl BlockCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            current_bytes: AtomicUsize::new(0),
            evict_cursor: AtomicUsize::new(0),
            shards: std::array::from_fn(|_| ShardSlot::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    #[inline]
    fn shard_idx(key: &BlockKey) -> usize {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        key.stream_id.hash(&mut h);
        key.object_key.hash(&mut h);
        key.start_offset.hash(&mut h);
        (h.finish() as usize) & (NUM_SHARDS - 1)
    }

    /// Retrieves a raw single block from the cache with only a shard read lock.
    #[optimize(speed)]
    pub fn get(&self, key: &BlockKey) -> Option<Bytes> {
        let shard = self.shards[Self::shard_idx(key)].inner.read();
        if let Some(CachedEntry::Single(data)) = shard.entries.get(key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(data.clone())
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    /// Retrieves a pre-verified, zero-copy block table for an S3 object with only a shard read lock.
    #[optimize(speed)]
    pub fn get_blocks(&self, key: &BlockKey) -> Option<Arc<Vec<S3DataBlock>>> {
        let shard = self.shards[Self::shard_idx(key)].inner.read();
        if let Some(CachedEntry::Blocks { blocks, .. }) = shard.entries.get(key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(Arc::clone(blocks))
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    /// Checks whether a key is currently present without updating hit/miss counters.
    #[inline]
    pub fn contains(&self, key: &BlockKey) -> bool {
        let shard = self.shards[Self::shard_idx(key)].inner.read();
        shard.entries.contains_key(key)
    }

    /// Stores a single block in the cache, evicting oldest entries in O(1) amortized time if needed.
    #[optimize(speed)]
    pub fn put(&self, key: BlockKey, data: Bytes) {
        self.put_entry(key, CachedEntry::Single(data));
    }

    /// Stores a pre-verified, zero-copy decoded block list for a compacted or multi-block S3 object,
    /// strictly accounted against `max_bytes`.
    #[optimize(speed)]
    pub fn put_blocks(&self, key: BlockKey, blocks: Arc<Vec<S3DataBlock>>) {
        let byte_len: usize = blocks.iter().map(|b| b.data.len()).sum();
        self.put_entry(key, CachedEntry::Blocks { blocks, byte_len });
    }

    #[optimize(speed)]
    fn put_entry(&self, key: BlockKey, entry: CachedEntry) {
        let data_len = entry.byte_len();
        let idx = Self::shard_idx(&key);
        let slot = &self.shards[idx];

        let cross_shard_target = {
            let mut shard = slot.inner.write();

            // Local eviction before inserting if capacity would be exceeded
            let cur = self.current_bytes.load(Ordering::Relaxed);
            if cur.saturating_add(data_len) > self.max_bytes
                && slot.bytes.load(Ordering::Relaxed) > 0
            {
                let target = cur.saturating_add(data_len).saturating_sub(self.max_bytes);
                let freed = shard.evict_up_to(target);
                if freed > 0 {
                    slot.bytes.fetch_sub(freed, Ordering::Relaxed);
                    self.current_bytes.fetch_sub(freed, Ordering::Relaxed);
                }
            }

            let old = shard.entries.insert(key.clone(), entry);
            let old_len = match old {
                Some(prev) => prev.byte_len(),
                None => {
                    shard.fifo_order.push_back(key);
                    0
                }
            };

            if data_len >= old_len {
                let delta = data_len - old_len;
                slot.bytes.fetch_add(delta, Ordering::Relaxed);
                let new_total = self.current_bytes.fetch_add(delta, Ordering::Relaxed) + delta;
                new_total.saturating_sub(self.max_bytes)
            } else {
                let delta = old_len - data_len;
                slot.bytes.fetch_sub(delta, Ordering::Relaxed);
                let prev = self.current_bytes.fetch_sub(delta, Ordering::Relaxed);
                prev.saturating_sub(delta).saturating_sub(self.max_bytes)
            }
        };

        if cross_shard_target > 0 {
            self.evict_other_shards(idx, cross_shard_target);
        }
    }

    #[cold]
    fn evict_other_shards(&self, skip_shard: usize, mut remaining: usize) {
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

    pub fn current_size_bytes(&self) -> usize {
        self.current_bytes.load(Ordering::Relaxed)
    }

    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn miss_count(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    pub fn clear(&self) {
        for slot in &self.shards {
            let mut shard = slot.inner.write();
            shard.entries.clear();
            shard.fifo_order.clear();
            slot.bytes.store(0, Ordering::Relaxed);
        }
        self.current_bytes.store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_block_cache_lru() {
        let cache = BlockCache::new(50);
        let k1 = BlockKey::new("obj1", 1, 0);
        let k2 = BlockKey::new("obj1", 1, 10);
        let k3 = BlockKey::new("obj1", 1, 20);

        let d1 = Bytes::from(vec![1u8; 25]);
        let d2 = Bytes::from(vec![2u8; 25]);
        let d3 = Bytes::from(vec![3u8; 25]);

        cache.put(k1.clone(), d1.clone());
        cache.put(k2.clone(), d2.clone());
        assert_eq!(cache.get(&k1), Some(d1));

        // Adding k3 exceeds 50-byte budget and evicts oldest entry
        cache.put(k3.clone(), d3);
        assert!(cache.get(&k3).is_some());
        assert!(cache.hit_count() > 0);
        assert!(cache.current_size_bytes() <= 50);

        // Overwriting existing key
        cache.put(k3.clone(), Bytes::from(vec![9u8; 20]));
        assert_eq!(cache.get(&k3).unwrap().len(), 20);

        // Oversized entry evicts previous entries
        let huge = Bytes::from(vec![0u8; 100]);
        cache.put(BlockKey::new("huge", 1, 0), huge);
        assert!(cache.get(&BlockKey::new("huge", 1, 0)).is_some());
        assert_eq!(cache.get(&k3), None);

        // Clear cache
        cache.clear();
        assert_eq!(cache.current_size_bytes(), 0);
        assert_eq!(cache.get(&BlockKey::new("huge", 1, 0)), None);
        assert!(cache.miss_count() > 0);
    }

    #[test]
    fn test_block_cache_predecoded_blocks() {
        let cache = BlockCache::new(1024);
        let key = BlockKey::new("streams/1/0_100.compacted.data", 1, -1);
        let blocks = Arc::new(vec![
            S3DataBlock::new(1, 0, 49, 50, Bytes::from(vec![0xAAu8; 100])),
            S3DataBlock::new(1, 50, 99, 50, Bytes::from(vec![0xBBu8; 100])),
        ]);
        cache.put_blocks(key.clone(), Arc::clone(&blocks));
        assert_eq!(cache.current_size_bytes(), 200);
        let got = cache.get_blocks(&key).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[1].start_offset, 50);
    }
}
