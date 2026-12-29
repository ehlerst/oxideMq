use crate::format::S3DataBlock;
use bytes::Bytes;
use oxidemq_core::error::{OxideMqError, Result};
use parking_lot::{Condvar, Mutex, RwLock};
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

const NUM_SHARDS: usize = 16;
const DEFAULT_MAX_CONCURRENT_LOADS: usize = 4;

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
    fn evict_up_to(&mut self, target_bytes: usize, skip_key: Option<&BlockKey>) -> usize {
        let mut freed = 0usize;
        let max_steps = self.fifo_order.len();
        let mut steps = 0usize;
        while freed < target_bytes && steps < max_steps {
            steps += 1;
            let Some(old_key) = self.fifo_order.pop_front() else {
                break;
            };
            if skip_key == Some(&old_key) {
                self.fifo_order.push_back(old_key);
                continue;
            }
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

/// Bounded blocking semaphore limiting concurrent S3 `GetObject` downloads across the broker
/// so memory usage stays strictly bounded under multi-consumer cold reads.
#[derive(Debug)]
struct LoadSemaphore {
    active: Mutex<usize>,
    cvar: Condvar,
    max_permits: usize,
}

impl LoadSemaphore {
    fn new(max_permits: usize) -> Self {
        Self {
            active: Mutex::new(0),
            cvar: Condvar::new(),
            max_permits: max_permits.max(1),
        }
    }

    fn acquire(&self) -> LoadPermit<'_> {
        let mut guard = self.active.lock();
        while *guard >= self.max_permits {
            self.cvar.wait(&mut guard);
        }
        *guard += 1;
        LoadPermit { sem: self }
    }

    fn try_acquire(&self) -> Option<LoadPermit<'_>> {
        let mut guard = self.active.lock();
        if *guard >= self.max_permits {
            return None;
        }
        *guard += 1;
        Some(LoadPermit { sem: self })
    }
}

struct LoadPermit<'a> {
    sem: &'a LoadSemaphore,
}

impl Drop for LoadPermit<'_> {
    fn drop(&mut self) {
        let mut guard = self.sem.active.lock();
        *guard = guard.saturating_sub(1);
        self.sem.cvar.notify_one();
    }
}

type FlightOutcome = std::result::Result<Arc<Vec<S3DataBlock>>, String>;

#[derive(Debug)]
struct SingleFlightSlot {
    outcome: Mutex<Option<FlightOutcome>>,
    cvar: Condvar,
}

/// Sharded Tier 2 high-performance cache storing verified, zero-copy S3 data blocks
/// and pre-indexed compacted S3 objects for historical readers.
/// - Read hits take only a per-shard read lock (zero write-lock contention, O(1) lookup).
/// - Cold S3 misses are single-flight deduplicated and bounded by `max_concurrent_loads` so
///   concurrent consumers never trigger duplicate S3 downloads or OOM spikes.
#[derive(Debug)]
pub struct BlockCache {
    max_bytes: usize,
    current_bytes: AtomicUsize,
    evict_cursor: AtomicUsize,
    shards: [ShardSlot; NUM_SHARDS],
    in_flight: Mutex<HashMap<BlockKey, Arc<SingleFlightSlot>>>,
    load_sem: LoadSemaphore,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl BlockCache {
    pub fn new(max_bytes: usize) -> Self {
        let max_concurrent_loads = std::env::var("OXIDEMQ_S3_MAX_CONCURRENT_GETS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_MAX_CONCURRENT_LOADS)
            .max(1);
        Self {
            max_bytes,
            current_bytes: AtomicUsize::new(0),
            evict_cursor: AtomicUsize::new(0),
            shards: std::array::from_fn(|_| ShardSlot::default()),
            in_flight: Mutex::new(HashMap::new()),
            load_sem: LoadSemaphore::new(max_concurrent_loads),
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

    /// Checks whether a key is currently cached or already being downloaded.
    #[inline]
    pub fn contains_or_in_flight(&self, key: &BlockKey) -> bool {
        {
            let shard = self.shards[Self::shard_idx(key)].inner.read();
            if shard.entries.contains_key(key) {
                return true;
            }
        }
        self.in_flight.lock().contains_key(key)
    }

    /// Single-flight deduplicated, concurrency-bounded loader for pre-verified S3 object blocks.
    /// If another caller is already downloading `key`, joins that in-flight download and shares
    /// the resulting `Arc<Vec<S3DataBlock>>` without issuing a duplicate S3 `GetObject`.
    #[optimize(speed)]
    pub fn load_or_join_blocks<F>(&self, key: BlockKey, loader: F) -> Result<Arc<Vec<S3DataBlock>>>
    where
        F: FnOnce() -> Result<Vec<S3DataBlock>>,
    {
        if let Some(cached) = self.get_blocks(&key) {
            return Ok(cached);
        }

        let (slot, is_leader) = {
            let mut map = self.in_flight.lock();
            if let Some(cached) = self.get_blocks(&key) {
                return Ok(cached);
            }
            if let Some(existing) = map.get(&key) {
                (Arc::clone(existing), false)
            } else {
                let s = Arc::new(SingleFlightSlot {
                    outcome: Mutex::new(None),
                    cvar: Condvar::new(),
                });
                map.insert(key.clone(), Arc::clone(&s));
                (s, true)
            }
        };

        if !is_leader {
            let mut guard = slot.outcome.lock();
            while guard.is_none() {
                slot.cvar.wait(&mut guard);
            }
            return match guard.as_ref().unwrap() {
                Ok(blocks) => Ok(Arc::clone(blocks)),
                Err(msg) => Err(OxideMqError::Storage(msg.clone())),
            };
        }

        // Leader executes under bounded global concurrency permit.
        let _permit = self.load_sem.acquire();
        self.execute_leader_load(key, slot, loader)
    }

    /// Non-competing background prefetch: skips immediately if `key` is already cached/in-flight
    /// or if all S3 load permits are currently busy serving foreground consumers.
    pub fn try_prefetch_blocks<F>(&self, key: BlockKey, loader: F)
    where
        F: FnOnce() -> Result<Vec<S3DataBlock>>,
    {
        if self.contains_or_in_flight(&key) {
            return;
        }
        let Some(_permit) = self.load_sem.try_acquire() else {
            return;
        };

        let slot = {
            let mut map = self.in_flight.lock();
            if self.get_blocks(&key).is_some() || map.contains_key(&key) {
                return;
            }
            let s = Arc::new(SingleFlightSlot {
                outcome: Mutex::new(None),
                cvar: Condvar::new(),
            });
            map.insert(key.clone(), Arc::clone(&s));
            s
        };

        let _ = self.execute_leader_load(key, slot, loader);
    }

    fn execute_leader_load<F>(
        &self,
        key: BlockKey,
        slot: Arc<SingleFlightSlot>,
        loader: F,
    ) -> Result<Arc<Vec<S3DataBlock>>>
    where
        F: FnOnce() -> Result<Vec<S3DataBlock>>,
    {
        struct CleanupGuard<'a> {
            cache: &'a BlockCache,
            key: Option<BlockKey>,
            slot: Arc<SingleFlightSlot>,
            completed: bool,
        }
        impl Drop for CleanupGuard<'_> {
            fn drop(&mut self) {
                if !self.completed {
                    if let Some(k) = self.key.take() {
                        self.cache.in_flight.lock().remove(&k);
                    }
                    let mut guard = self.slot.outcome.lock();
                    if guard.is_none() {
                        *guard = Some(Err("S3 block loader aborted unexpectedly".into()));
                    }
                    self.slot.cvar.notify_all();
                }
            }
        }

        let mut cleanup = CleanupGuard {
            cache: self,
            key: Some(key.clone()),
            slot: Arc::clone(&slot),
            completed: false,
        };

        let result = loader();
        let outcome: FlightOutcome = match &result {
            Ok(blocks) => {
                let arc = Arc::new(blocks.clone());
                self.put_blocks(key.clone(), Arc::clone(&arc));
                Ok(arc)
            }
            Err(e) => Err(e.to_string()),
        };

        self.in_flight.lock().remove(&key);
        {
            let mut guard = slot.outcome.lock();
            *guard = Some(outcome.clone());
            slot.cvar.notify_all();
        }
        cleanup.completed = true;

        match result {
            Ok(_) => Ok(outcome.unwrap()),
            Err(e) => Err(e),
        }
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
                let freed = shard.evict_up_to(target, Some(&key));
                if freed > 0 {
                    slot.bytes.fetch_sub(freed, Ordering::Relaxed);
                    self.current_bytes.fetch_sub(freed, Ordering::Relaxed);
                }
            }

            let old = shard.entries.insert(key.clone(), entry);
            let old_len = match old {
                Some(prev) => prev.byte_len(),
                None => {
                    shard.fifo_order.push_back(key.clone());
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
            self.evict_across_shards(&key, cross_shard_target);
        }
    }

    #[cold]
    fn evict_across_shards(&self, keep_key: &BlockKey, mut remaining: usize) {
        for _ in 0..NUM_SHARDS {
            if remaining == 0 {
                return;
            }
            let idx = self.evict_cursor.fetch_add(1, Ordering::Relaxed) & (NUM_SHARDS - 1);
            let slot = &self.shards[idx];
            if slot.bytes.load(Ordering::Relaxed) == 0 {
                continue;
            }
            let mut shard = slot.inner.write();
            let freed = shard.evict_up_to(remaining, Some(keep_key));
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

    pub fn max_size_bytes(&self) -> usize {
        self.max_bytes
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
    use std::sync::atomic::AtomicUsize;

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

    #[test]
    fn test_block_cache_single_flight_deduplication() {
        let cache = Arc::new(BlockCache::new(1024 * 1024));
        let loads = Arc::new(AtomicUsize::new(0));
        let key = BlockKey::new("streams/1/0_99.compacted.data", 1, -1);

        let mut handles = Vec::new();
        for _ in 0..8 {
            let c = Arc::clone(&cache);
            let l = Arc::clone(&loads);
            let k = key.clone();
            handles.push(std::thread::spawn(move || {
                c.load_or_join_blocks(k, || {
                    l.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(25));
                    Ok(vec![S3DataBlock::new(
                        1,
                        0,
                        99,
                        100,
                        Bytes::from(vec![0x42u8; 512]),
                    )])
                })
                .unwrap()
            }));
        }

        for h in handles {
            let blocks = h.join().unwrap();
            assert_eq!(blocks.len(), 1);
            assert_eq!(blocks[0].data.len(), 512);
        }

        // All 8 concurrent callers shared a single S3 load!
        assert_eq!(loads.load(Ordering::SeqCst), 1);
    }
}
