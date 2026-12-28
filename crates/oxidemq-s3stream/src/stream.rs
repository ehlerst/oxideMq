use crate::block_cache::{BlockCache, BlockKey};
use crate::client::ObjectStorage;
use crate::format::{S3DataBlock, S3ObjectCodec};
use crate::log_cache::LogCache;
use crate::S3StreamStorage;
use bytes::Bytes;
use oxidemq_core::error::{OxideMqError, Result};
use oxidemq_wal::WalEngine;
use parking_lot::{Mutex, RwLock};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

#[inline]
pub(crate) fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// RAII guard tracking an active `Fetch` long-poll waiter on a stream.
/// Keeps `S3Stream::hw_waiters` accurate even if a connection future is dropped or cancelled.
pub struct StreamWaitGuard<'a> {
    stream: &'a S3Stream,
}

impl<'a> StreamWaitGuard<'a> {
    #[inline]
    pub fn notified(&self) -> tokio::sync::futures::Notified<'a> {
        self.stream.hw_notify.notified()
    }
}

impl Drop for StreamWaitGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.stream.hw_waiters.fetch_sub(1, Ordering::Release);
    }
}

/// Tracks metadata of an uploaded S3 object associated with a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ObjectMeta {
    pub key: String,
    pub start_offset: i64,
    pub end_offset: i64,
    pub record_count: u32,
    pub size_bytes: usize,
    pub created_at_ms: u64,
    pub is_compacted: bool,
}

/// A decoupled, cloud-native streaming storage stream backed by WAL and S3.
pub struct S3Stream {
    pub(crate) stream_id: u64,
    pub(crate) start_offset: AtomicI64,
    pub(crate) next_offset: AtomicI64,
    /// High watermark of records that have finished BOTH WAL commit and `LogCache` insertion.
    /// Prevents `flush_to_s3` from racing ahead of an in-flight WAL write.
    pub(crate) cached_hw: AtomicI64,
    pub(crate) uploaded_offset: AtomicI64,
    pub(crate) wal: Arc<dyn WalEngine>,
    pub(crate) storage: Arc<dyn ObjectStorage>,
    pub(crate) log_cache: Arc<LogCache>,
    pub(crate) block_cache: Arc<BlockCache>,
    pub(crate) s3_objects: Arc<RwLock<Vec<S3ObjectMeta>>>,
    upload_lock: Mutex<()>,
    pub(crate) compact_lock: Mutex<()>,
    hw_notify: Notify,
    hw_waiters: AtomicUsize,
}

impl S3Stream {
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    pub fn start_offset(&self) -> i64 {
        self.start_offset.load(Ordering::Relaxed)
    }

    pub fn next_offset(&self) -> i64 {
        self.next_offset.load(Ordering::Relaxed)
    }

    /// Advances the stream's start offset (low watermark), truncating records prior to `new_start_offset`.
    pub fn advance_start_offset(&self, new_start_offset: i64) -> i64 {
        let mut current = self.start_offset.load(Ordering::SeqCst);
        while new_start_offset > current {
            match self.start_offset.compare_exchange_weak(
                current,
                new_start_offset,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.log_cache.trim(self.stream_id, new_start_offset);
                    return new_start_offset;
                }
                Err(actual) => current = actual,
            }
        }
        current
    }
    pub fn new(
        stream_id: u64,
        start_offset: i64,
        wal: Arc<dyn WalEngine>,
        storage: Arc<dyn ObjectStorage>,
        log_cache: Arc<LogCache>,
        block_cache: Arc<BlockCache>,
    ) -> Self {
        Self {
            stream_id,
            start_offset: AtomicI64::new(start_offset),
            next_offset: AtomicI64::new(start_offset),
            cached_hw: AtomicI64::new(start_offset),
            uploaded_offset: AtomicI64::new(start_offset),
            wal,
            storage,
            log_cache,
            block_cache,
            s3_objects: Arc::new(RwLock::new(Vec::new())),
            upload_lock: Mutex::new(()),
            compact_lock: Mutex::new(()),
            hw_notify: Notify::new(),
            hw_waiters: AtomicUsize::new(0),
        }
    }

    /// Appends a payload to the stream, advancing the watermark by `record_count`.
    #[optimize(speed)]
    pub fn append_with_count(&self, payload: Bytes, record_count: i64) -> Result<i64> {
        let count = record_count.max(1);
        let offset = self.reserve_offset(count);

        // Durability: zero-copy write to WAL
        self.wal
            .append_bytes(self.stream_id, offset, payload.clone())?;

        // Caching: store in Tier 1 LogCache for zero-latency tailing reads
        self.cache_record_with_count(offset, payload, count);

        Ok(offset)
    }

    /// Atomically reserves a logical offset range of `record_count` records on this stream.
    #[inline]
    #[optimize(speed)]
    pub fn reserve_offset(&self, record_count: i64) -> i64 {
        let count = record_count.max(1);
        self.next_offset.fetch_add(count, Ordering::AcqRel)
    }

    /// Inserts a WAL-committed payload into Tier 1 `LogCache` for tailing reads and S3 offloading.
    #[inline]
    #[optimize(speed)]
    pub fn cache_record(&self, offset: i64, payload: Bytes) {
        let count = batch_record_count(&payload);
        self.cache_record_with_count(offset, payload, count);
    }

    /// Inserts a WAL-committed payload with an explicit record count into Tier 1 `LogCache`,
    /// advances `cached_hw`, and wakes any long-polling `Fetch` consumers waiting on this stream.
    #[inline]
    #[optimize(speed)]
    pub fn cache_record_with_count(&self, offset: i64, payload: Bytes, record_count: i64) {
        let end_next = offset.saturating_add(record_count.max(1));
        self.log_cache.put(self.stream_id, offset, payload);
        self.cached_hw.fetch_max(end_next, Ordering::SeqCst);
        if self.hw_waiters.load(Ordering::SeqCst) > 0 {
            self.hw_notify.notify_waiters();
        }
    }

    /// Returns the high watermark of records already visible in `LogCache` (or recovered from S3).
    #[inline]
    pub fn cached_high_watermark(&self) -> i64 {
        self.cached_hw.load(Ordering::SeqCst)
    }

    /// Registers a `Fetch` long-polling waiter on this stream. Call `guard.notified().enable()`
    /// before re-checking `cached_high_watermark()` to guarantee zero lost wakeups.
    #[inline]
    pub fn register_hw_waiter(&self) -> StreamWaitGuard<'_> {
        self.hw_waiters.fetch_add(1, Ordering::SeqCst);
        StreamWaitGuard { stream: self }
    }

    /// Appends a payload to the stream.
    /// Acknowledged as soon as it is committed to the WAL, and placed in the LogCache for instant tail reads.
    #[inline]
    #[optimize(speed)]
    pub fn append(&self, payload: Bytes) -> Result<i64> {
        self.append_with_count(payload, 1)
    }

    /// Fetches pre-verified, zero-copy blocks for an S3 object using single-flight deduplication
    /// and bounded global S3 concurrency inside `BlockCache`.
    #[optimize(speed)]
    fn fetch_object_blocks(&self, key: &str) -> Result<Arc<Vec<S3DataBlock>>> {
        let obj_cache_key = BlockKey::new(key, self.stream_id, -1);
        let stream_id = self.stream_id;
        let storage = &self.storage;
        self.block_cache.load_or_join_blocks(obj_cache_key, || {
            let raw_obj = storage.get_object(key)?;
            let decoded = S3ObjectCodec::decode_all_bytes(raw_obj)?;
            let stream_blocks: Vec<S3DataBlock> = decoded
                .into_iter()
                .filter(|b| b.stream_id == stream_id)
                .collect();
            if stream_blocks.is_empty() {
                return Err(OxideMqError::Storage(format!(
                    "Block not found in S3 object {}",
                    key
                )));
            }
            Ok(stream_blocks)
        })
    }

    /// Asynchronously prefetches the next sequential S3 object into Tier 2 `BlockCache`
    /// only when a load permit is immediately free (never competes with foreground consumers
    /// or duplicates in-flight downloads).
    fn maybe_prefetch_object(&self, key: String) {
        let obj_cache_key = BlockKey::new(&key, self.stream_id, -1);
        if self.block_cache.contains_or_in_flight(&obj_cache_key) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let storage = Arc::clone(&self.storage);
        let block_cache = Arc::clone(&self.block_cache);
        let stream_id = self.stream_id;

        handle.spawn_blocking(move || {
            block_cache.try_prefetch_blocks(obj_cache_key, || {
                let raw_obj = storage.get_object(&key)?;
                let decoded = S3ObjectCodec::decode_all_bytes(raw_obj)?;
                let stream_blocks: Vec<S3DataBlock> = decoded
                    .into_iter()
                    .filter(|b| b.stream_id == stream_id)
                    .collect();
                if stream_blocks.is_empty() {
                    return Err(OxideMqError::Storage(format!(
                        "Block not found in S3 object {}",
                        key
                    )));
                }
                Ok(stream_blocks)
            });
        });
    }

    /// Extracts zero-copy block slices matching `start_offset` up to `max_bytes` using O(log N)
    /// binary search over a pre-verified `S3DataBlock` table.
    #[inline]
    #[optimize(speed)]
    fn collect_matching_blocks(
        blocks: &[S3DataBlock],
        start_offset: i64,
        max_bytes: usize,
        results: &mut Vec<(i64, Bytes)>,
        total_bytes: &mut usize,
    ) -> bool {
        let first = blocks.partition_point(|b| b.end_offset < start_offset);
        for b in &blocks[first..] {
            if !results.is_empty() && total_bytes.saturating_add(b.data.len()) > max_bytes {
                return true;
            }
            *total_bytes += b.data.len();
            results.push((b.start_offset, b.data.clone()));
            if *total_bytes >= max_bytes {
                return true;
            }
        }
        false
    }

    /// Fast synchronous non-blocking fetch from Tier 1 `LogCache` or Tier 2 `BlockCache`.
    /// Returns `Some(records)` on a full cache hit (or empty range) and `None` if an S3 `GetObject`
    /// is required so async callers can fan out cold S3 downloads concurrently off Tokio workers.
    #[optimize(speed)]
    pub fn try_fetch_cached(
        &self,
        start_offset: i64,
        max_bytes: usize,
    ) -> Option<Vec<(i64, Bytes)>> {
        let current_start = self.start_offset.load(Ordering::Relaxed);
        let next_off = self.next_offset.load(Ordering::Relaxed);

        if start_offset < current_start || start_offset >= next_off {
            return Some(Vec::new());
        }

        // Fast path 1: Tier 1 LogCache
        if let Some(cached_records) =
            self.log_cache
                .read_range(self.stream_id, start_offset, max_bytes)
        {
            return Some(cached_records);
        }

        // Fast path 2: Tier 2 BlockCache (O(log M) object lookup + O(log N) block binary search)
        let s3_objs = self.s3_objects.read();
        let first_idx = s3_objs.partition_point(|m| m.end_offset < start_offset);
        if first_idx >= s3_objs.len() {
            return Some(Vec::new());
        }

        let mut results: Vec<(i64, Bytes)> = Vec::new();
        let mut total_bytes = 0usize;
        let mut last_idx_used = first_idx;

        for (rel_idx, meta) in s3_objs[first_idx..].iter().enumerate() {
            let abs_idx = first_idx + rel_idx;
            if meta.start_offset > start_offset && !results.is_empty() && total_bytes >= max_bytes {
                break;
            }
            let obj_cache_key = BlockKey::new(&meta.key, self.stream_id, -1);
            let blocks = self.block_cache.get_blocks(&obj_cache_key)?;
            last_idx_used = abs_idx;
            if Self::collect_matching_blocks(
                &blocks,
                start_offset,
                max_bytes,
                &mut results,
                &mut total_bytes,
            ) {
                break;
            }
        }

        let next_prefetch = s3_objs.get(last_idx_used + 1).map(|m| m.key.clone());
        drop(s3_objs);

        if let Some(next_key) = next_prefetch {
            self.maybe_prefetch_object(next_key);
        }

        Some(results)
    }

    /// Fetches records from the stream starting at `start_offset` up to `max_bytes`.
    /// 1. Tries Tier 1 LogCache (< 200 µs fast path).
    /// 2. If missed, tries Tier 2 BlockCache (O(log N) pre-verified zero-copy blocks).
    /// 3. If missed, fetches object from S3 / ObjectStorage, verifies CRC32C once, populates BlockCache,
    ///    and asynchronously prefetches the next sequential S3 object.
    #[optimize(speed)]
    pub fn fetch(&self, start_offset: i64, max_bytes: usize) -> Result<Vec<(i64, Bytes)>> {
        if let Some(cached) = self.try_fetch_cached(start_offset, max_bytes) {
            return Ok(cached);
        }

        let (matching_keys, next_after_all): (Vec<(i64, String)>, Option<String>) = {
            let s3_objs = self.s3_objects.read();
            let first_idx = s3_objs.partition_point(|m| m.end_offset < start_offset);
            let mut keys = Vec::new();
            let mut approx_bytes = 0usize;
            let mut last_idx = first_idx;
            for (rel_idx, m) in s3_objs[first_idx..].iter().enumerate() {
                last_idx = first_idx + rel_idx;
                keys.push((m.start_offset, m.key.clone()));
                approx_bytes = approx_bytes.saturating_add(m.size_bytes.max(1));
                if approx_bytes >= max_bytes && m.end_offset >= start_offset {
                    break;
                }
            }
            let next_key = s3_objs.get(last_idx + 1).map(|m| m.key.clone());
            (keys, next_key)
        };

        let mut results: Vec<(i64, Bytes)> = Vec::new();
        let mut total_bytes = 0usize;

        for (meta_start, key) in &matching_keys {
            if *meta_start > start_offset && !results.is_empty() && total_bytes >= max_bytes {
                break;
            }
            let blocks = self.fetch_object_blocks(key)?;
            if Self::collect_matching_blocks(
                &blocks,
                start_offset,
                max_bytes,
                &mut results,
                &mut total_bytes,
            ) {
                break;
            }
        }

        if let Some(next_key) = next_after_all {
            self.maybe_prefetch_object(next_key);
        }

        Ok(results)
    }

    /// Uploads an accumulated batch of stream records to S3, creating an immutable S3 Data Object.
    pub fn upload_batch(
        &self,
        start_offset: i64,
        end_offset: i64,
        records: Vec<Bytes>,
    ) -> Result<String> {
        if records.is_empty() {
            return Ok(String::new());
        }

        let record_count = records.len() as u32;
        let mut combined_payload = Vec::new();
        for r in records {
            combined_payload.extend_from_slice(&r);
        }

        let block = S3DataBlock::new(
            self.stream_id,
            start_offset,
            end_offset,
            record_count,
            Bytes::from(combined_payload),
        );

        let object_payload = S3ObjectCodec::encode(&[block]);
        let object_key = format!(
            "streams/{}/{:020}_{:020}.data",
            self.stream_id, start_offset, end_offset
        );

        let size_bytes = object_payload.len();
        self.storage.put_object(&object_key, object_payload)?;

        {
            let mut s3_objs = self.s3_objects.write();
            s3_objs.push(S3ObjectMeta {
                key: object_key.clone(),
                start_offset,
                end_offset,
                record_count,
                size_bytes,
                created_at_ms: now_millis(),
                is_compacted: false,
            });
        }

        // Durability confirmed in S3: Trim WAL up to start_offset
        let _ = self.wal.trim(self.stream_id, start_offset);

        Ok(object_key)
    }

    /// Returns the offset watermark that has been durably uploaded to S3.
    pub fn uploaded_offset(&self) -> i64 {
        self.uploaded_offset.load(Ordering::Acquire)
    }

    /// Flushes unflushed records from Tier 1 LogCache (falling back to durable WAL segments if
    /// `LogCache` evicted entries before upload) into an immutable S3 object and trims WAL.
    pub fn flush_to_s3(&self, max_bytes: usize) -> Result<Option<(String, usize)>> {
        let _guard = self.upload_lock.lock();
        let uploaded = self.uploaded_offset.load(Ordering::Acquire);
        let hw = self.cached_hw.load(Ordering::Acquire);
        if hw <= uploaded {
            return Ok(None);
        }

        let (mut entries, mut next_cached) =
            self.log_cache
                .read_from_with_next(self.stream_id, uploaded, max_bytes);

        // Durability fallback: if LogCache evicted records at `uploaded` before S3 upload
        // reached them, read the missing contiguous run straight from the durable WAL so
        // zero committed records are ever skipped.
        let mut from_wal = false;
        if entries.is_empty() || entries[0].0 > uploaded {
            let wal_records = self.wal.read_stream(
                self.stream_id,
                uploaded,
                max_bytes.saturating_add(64 * 1024),
            )?;
            let mut recovered = Vec::new();
            let mut next_after_wal = None;
            let mut acc_bytes = 0usize;
            for rec in wal_records {
                if rec.offset < uploaded || rec.offset >= hw {
                    continue;
                }
                if !recovered.is_empty() && acc_bytes + rec.payload.len() > max_bytes {
                    next_after_wal = Some(rec.offset);
                    break;
                }
                acc_bytes += rec.payload.len();
                recovered.push((rec.offset, rec.payload));
            }
            if recovered.is_empty() {
                return Ok(None);
            }
            entries = recovered;
            next_cached = next_after_wal;
            from_wal = true;
        }

        let start_off = entries[0].0;
        let next_uploaded = if let Some(nc) = next_cached {
            nc.max(start_off + 1)
        } else if from_wal {
            let (last_off, last_payload) = entries.last().unwrap();
            last_off
                .saturating_add(batch_record_count(last_payload))
                .min(hw)
                .max(start_off + 1)
        } else {
            hw.max(start_off + 1)
        };
        let end_off = (next_uploaded - 1).max(start_off);
        let mut total_bytes = 0usize;
        let mut records = Vec::with_capacity(entries.len());
        for (_, payload) in entries {
            total_bytes += payload.len();
            records.push(payload);
        }

        let key = self.upload_batch(start_off, end_off, records)?;
        let _ = self.wal.trim(self.stream_id, next_uploaded);
        self.uploaded_offset.store(next_uploaded, Ordering::Release);
        Ok(Some((key, total_bytes)))
    }

    /// Returns the number of immutable S3 objects registered for this stream.
    pub fn s3_object_count(&self) -> usize {
        self.s3_objects.read().len()
    }

    /// Replays a WAL-recovered record into Tier 1 `LogCache` and advances `next_offset`
    /// without re-writing the record to the WAL.
    pub fn replay_record(&self, offset: i64, payload: Bytes, record_count: i64) {
        let end_next = offset.saturating_add(record_count.max(1));
        self.log_cache.put(self.stream_id, offset, payload);
        self.next_offset.fetch_max(end_next, Ordering::AcqRel);
        self.cached_hw.fetch_max(end_next, Ordering::Release);
    }

    /// Discovers existing immutable S3 data objects for this stream via `list_objects`
    /// and reconstructs `s3_objects`, `uploaded_offset`, and `next_offset` without
    /// downloading object payloads during startup.
    pub fn recover_from_s3(&self) -> Result<usize> {
        let prefix = format!("streams/{}/", self.stream_id);
        let keys = self.storage.list_objects(&prefix)?;
        if keys.is_empty() {
            return Ok(0);
        }

        let mut parsed: Vec<(i64, i64, bool, String)> = Vec::new();
        for key in keys {
            if let Some((start_off, end_off, is_compacted)) = parse_s3_object_key(&key) {
                parsed.push((start_off, end_off, is_compacted, key));
            }
        }
        if parsed.is_empty() {
            return Ok(0);
        }

        // Prefer wider ranges and compacted objects first when deduplicating overlaps
        // (e.g. if a crash occurred between PutObject(compacted) and DeleteObjects(old)).
        parsed.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.2.cmp(&a.2))
        });

        let mut metas: Vec<S3ObjectMeta> = Vec::with_capacity(parsed.len());
        let mut covered_end: Option<i64> = None;
        let mut max_end: i64 = -1;

        for (start_off, end_off, is_compacted, key) in parsed {
            if let Some(cov) = covered_end {
                if end_off <= cov {
                    continue;
                }
            }
            covered_end = Some(covered_end.map_or(end_off, |c| c.max(end_off)));
            if end_off > max_end {
                max_end = end_off;
            }
            metas.push(S3ObjectMeta {
                key,
                start_offset: start_off,
                end_offset: end_off,
                record_count: (end_off - start_off + 1).max(1) as u32,
                size_bytes: 0,
                created_at_ms: now_millis(),
                is_compacted,
            });
        }

        let recovered_count = metas.len();
        {
            let mut s3_objs = self.s3_objects.write();
            *s3_objs = metas;
        }

        if max_end >= 0 {
            let next_off = max_end.saturating_add(1);
            self.uploaded_offset.fetch_max(next_off, Ordering::AcqRel);
            self.cached_hw.fetch_max(next_off, Ordering::AcqRel);
            self.next_offset.fetch_max(next_off, Ordering::AcqRel);
        }

        Ok(recovered_count)
    }

    /// Enforces time-based (`retention_ms`) and/or size-based (`retention_bytes`) retention over
    /// uploaded immutable S3 objects for this stream.
    ///
    /// Deletes expired oldest objects from S3, advances `start_offset` (`log_start_offset`),
    /// and trims Tier 1 `LogCache` + WAL metadata. Returns `(objects_deleted, bytes_deleted)`.
    pub fn enforce_retention(
        &self,
        retention_ms: Option<i64>,
        retention_bytes: Option<i64>,
    ) -> Result<(usize, u64)> {
        self.enforce_retention_at(now_millis(), retention_ms, retention_bytes)
    }

    /// Deterministic variant of `enforce_retention` accepting an explicit `now_ms` timestamp
    /// for unit and integration testing.
    pub fn enforce_retention_at(
        &self,
        now_ms: u64,
        retention_ms: Option<i64>,
        retention_bytes: Option<i64>,
    ) -> Result<(usize, u64)> {
        let max_age_ms = retention_ms.filter(|&v| v > 0).map(|v| v as u64);
        let max_bytes = retention_bytes.filter(|&v| v > 0).map(|v| v as u64);
        if max_age_ms.is_none() && max_bytes.is_none() {
            return Ok((0, 0));
        }

        // Coordinate with StreamCompactor so retention never deletes an object mid-compaction.
        let _compact_guard = self.compact_lock.lock();

        let (keys_to_delete, deleted_bytes, new_start_offset) = {
            let mut s3_objs = self.s3_objects.write();
            if s3_objs.is_empty() {
                return Ok((0, 0));
            }
            s3_objs.sort_by_key(|m| m.start_offset);

            let mut delete_count = 0usize;

            // 1. Time-based expiration: expire oldest contiguous prefix older than `max_age_ms`.
            if let Some(age_limit) = max_age_ms {
                while delete_count < s3_objs.len() {
                    let age = now_ms.saturating_sub(s3_objs[delete_count].created_at_ms);
                    if age >= age_limit {
                        delete_count += 1;
                    } else {
                        break;
                    }
                }
            }

            // 2. Size-based expiration: while remaining objects exceed `max_bytes`, expire oldest
            //    objects while keeping at least the newest 1 immutable object (Kafka active-segment rule).
            if let Some(byte_limit) = max_bytes {
                let mut remaining_bytes: u64 = s3_objs[delete_count..]
                    .iter()
                    .map(|m| m.size_bytes as u64)
                    .sum();
                while delete_count + 1 < s3_objs.len() && remaining_bytes > byte_limit {
                    remaining_bytes =
                        remaining_bytes.saturating_sub(s3_objs[delete_count].size_bytes as u64);
                    delete_count += 1;
                }
            }

            if delete_count == 0 {
                return Ok((0, 0));
            }

            let expired: Vec<S3ObjectMeta> = s3_objs.drain(..delete_count).collect();
            let mut keys = Vec::with_capacity(expired.len());
            let mut bytes: u64 = 0;
            let mut max_expired_end: i64 = -1;
            for m in expired {
                bytes = bytes.saturating_add(m.size_bytes as u64);
                max_expired_end = max_expired_end.max(m.end_offset);
                keys.push(m.key);
            }
            let next_start = if let Some(first_kept) = s3_objs.first() {
                first_kept
                    .start_offset
                    .max(max_expired_end.saturating_add(1))
            } else {
                max_expired_end.saturating_add(1)
            };
            (keys, bytes, next_start)
        };

        let deleted_count = keys_to_delete.len();

        // Advance log_start_offset and trim in-memory + WAL watermarks before deleting from S3
        // so concurrent readers never observe a missing object before start_offset advances.
        self.advance_start_offset(new_start_offset);
        let _ = self.wal.trim(self.stream_id, new_start_offset);
        self.storage.delete_objects(&keys_to_delete)?;

        Ok((deleted_count, deleted_bytes))
    }
}

/// Extracts the record count of a Kafka RecordBatch v2 payload (`last_offset_delta + 1`),
/// defaulting to 1 for raw/non-v2 payloads.
fn batch_record_count(payload: &[u8]) -> i64 {
    if payload.len() >= 27 && payload[16] == 2 {
        let delta = i32::from_be_bytes([payload[23], payload[24], payload[25], payload[26]]);
        (delta as i64).max(0) + 1
    } else {
        1
    }
}

/// Parses an S3Stream object key (`streams/{id}/{start:020}_{end:020}[.compacted].data`)
/// into `(start_offset, end_offset, is_compacted)`.
pub(crate) fn parse_s3_object_key(key: &str) -> Option<(i64, i64, bool)> {
    let filename = key.rsplit('/').next()?;
    let (stem, is_compacted) = if let Some(s) = filename.strip_suffix(".compacted.data") {
        (s, true)
    } else {
        let s = filename.strip_suffix(".data")?;
        (s, false)
    };
    let (start_str, end_str) = stem.split_once('_')?;
    let start_off = start_str.parse::<i64>().ok()?;
    let end_off = end_str.parse::<i64>().ok()?;
    if end_off < start_off {
        return None;
    }
    Some((start_off, end_off, is_compacted))
}

impl S3StreamStorage for S3Stream {
    fn stream_id(&self) -> u64 {
        self.stream_id
    }

    fn start_offset(&self) -> i64 {
        self.start_offset.load(Ordering::Relaxed)
    }

    fn next_offset(&self) -> i64 {
        self.next_offset.load(Ordering::Relaxed)
    }

    fn trim(&self, new_start_offset: i64) -> Result<()> {
        self.start_offset.store(new_start_offset, Ordering::SeqCst);
        self.log_cache.trim(self.stream_id, new_start_offset);
        self.wal.trim(self.stream_id, new_start_offset)?;

        // Prune obsolete S3 objects
        let mut s3_objs = self.s3_objects.write();
        let mut retained = Vec::new();
        let mut to_delete = Vec::new();

        for meta in s3_objs.drain(..) {
            if meta.end_offset < new_start_offset {
                to_delete.push(meta.key);
            } else {
                retained.push(meta);
            }
        }

        *s3_objs = retained;
        if !to_delete.is_empty() {
            self.storage.delete_objects(&to_delete)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::MemoryObjectStorage;
    use crate::S3StreamStorage;
    use oxidemq_wal::memory::MemoryWal;

    #[test]
    fn test_s3_stream_append_and_tail_fetch() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let stream = S3Stream::new(100, 0, wal, storage, log_cache, block_cache);

        let off0 = stream.append(Bytes::from_static(b"message-0")).unwrap();
        let off1 = stream.append(Bytes::from_static(b"message-1")).unwrap();

        assert_eq!(off0, 0);
        assert_eq!(off1, 1);
        assert_eq!(stream.next_offset(), 2);

        // Fetch from LogCache (tailing read)
        let fetched = stream.fetch(0, 1024).unwrap();
        assert_eq!(fetched.len(), 2);
        assert_eq!(fetched[0].1.as_ref(), b"message-0");
        assert_eq!(fetched[1].1.as_ref(), b"message-1");
    }

    #[test]
    fn test_s3_stream_upload_and_cold_fetch() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let stream = S3Stream::new(200, 0, wal, storage.clone(), log_cache.clone(), block_cache);

        // Upload batch to S3
        let records = vec![Bytes::from_static(b"cold-data-payload")];
        let obj_key = stream.upload_batch(0, 0, records).unwrap();
        assert!(!obj_key.is_empty());
        assert_eq!(storage.put_count(), 1);

        // Evict LogCache to force cold S3 read
        log_cache.trim(200, 100);

        // Fetch should now hit S3 and populate BlockCache
        stream.next_offset.store(1, Ordering::SeqCst);
        let fetched = stream.fetch(0, 1024).unwrap();
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].1.as_ref(), b"cold-data-payload");
        assert_eq!(storage.get_count(), 1);

        // Second fetch hits BlockCache without calling S3 get
        let fetched2 = stream.fetch(0, 1024).unwrap();
        assert_eq!(fetched2.len(), 1);
        assert_eq!(storage.get_count(), 1); // No new S3 get!

        // Test stream accessors
        assert_eq!(stream.stream_id(), 200);
        assert_eq!(stream.start_offset(), 0);

        // Fetch out of range (greater than next_offset)
        let empty_fetch = stream.fetch(999, 1024).unwrap();
        assert!(empty_fetch.is_empty());

        // Test empty upload_batch
        let empty_key = stream.upload_batch(10, 10, vec![]).unwrap();
        assert!(empty_key.is_empty());

        // Test trim
        stream.trim(1).unwrap();
        assert_eq!(stream.start_offset(), 1);
    }

    #[test]
    fn test_s3_stream_append_with_count() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let stream = S3Stream::new(300, 0, wal, storage, log_cache, block_cache);
        let off = stream
            .append_with_count(Bytes::from_static(b"batch-of-5"), 5)
            .unwrap();
        assert_eq!(off, 0);
        assert_eq!(stream.next_offset(), 5);
    }

    #[test]
    fn test_s3_stream_flush_to_s3_multi_record_batches() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let stream = S3Stream::new(
            400,
            0,
            wal,
            Arc::clone(&storage) as Arc<dyn ObjectStorage>,
            log_cache,
            block_cache,
        );

        assert_eq!(
            stream
                .append_with_count(Bytes::from_static(b"batch-a"), 50)
                .unwrap(),
            0
        );
        assert_eq!(
            stream
                .append_with_count(Bytes::from_static(b"batch-b"), 50)
                .unwrap(),
            50
        );
        assert_eq!(stream.uploaded_offset(), 0);

        let uploaded = stream.flush_to_s3(1024 * 1024).unwrap();
        assert!(uploaded.is_some());
        let (key, bytes) = uploaded.unwrap();
        assert_eq!(
            key,
            "streams/400/00000000000000000000_00000000000000000099.data"
        );
        assert_eq!(bytes, 14);
        assert_eq!(stream.uploaded_offset(), 100);
        assert_eq!(stream.s3_object_count(), 1);
        assert_eq!(storage.put_count(), 1);

        // Second flush with no new records is a no-op
        assert!(stream.flush_to_s3(1024 * 1024).unwrap().is_none());
        assert_eq!(storage.put_count(), 1);
    }

    #[test]
    fn test_s3_stream_compacted_fetch_and_recovery_dedup() {
        use crate::compactor::StreamCompactor;

        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let stream = S3Stream::new(
            500,
            0,
            Arc::clone(&wal) as Arc<dyn WalEngine>,
            Arc::clone(&storage) as Arc<dyn ObjectStorage>,
            log_cache,
            block_cache,
        );

        stream
            .upload_batch(0, 4, vec![Bytes::from_static(b"chunk-0-to-4")])
            .unwrap();
        stream
            .upload_batch(5, 9, vec![Bytes::from_static(b"chunk-5-to-9")])
            .unwrap();
        stream.next_offset.store(10, Ordering::Release);

        // Compact into single multi-block .compacted.data object
        let compactor =
            StreamCompactor::new(Arc::clone(&storage) as Arc<dyn ObjectStorage>, 64 * 1024);
        compactor.compact_stream(&stream).unwrap().unwrap();
        assert_eq!(stream.s3_object_count(), 1);

        // Fetch starting at offset 0 returns BOTH blocks in order
        let all = stream.fetch(0, 1024).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].0, 0);
        assert_eq!(all[0].1.as_ref(), b"chunk-0-to-4");
        assert_eq!(all[1].0, 5);
        assert_eq!(all[1].1.as_ref(), b"chunk-5-to-9");

        // Fetch starting at offset 5 returns only the second block (hitting BlockCache!)
        let gets_before = storage.get_count();
        let tail = stream.fetch(5, 1024).unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].0, 5);
        assert_eq!(tail[0].1.as_ref(), b"chunk-5-to-9");
        assert_eq!(storage.get_count(), gets_before);

        // Simulate crash leaving a stale uncompacted object alongside the compacted object
        let stale_key = "streams/500/00000000000000000000_00000000000000000004.data";
        storage
            .put_object(stale_key, Bytes::from_static(b"stale"))
            .unwrap();

        // Fresh stream recovers and deduplicates the superseded uncompacted range
        let recovered = S3Stream::new(
            500,
            0,
            wal,
            Arc::clone(&storage) as Arc<dyn ObjectStorage>,
            Arc::new(LogCache::new(1024 * 1024)),
            Arc::new(BlockCache::new(1024 * 1024)),
        );
        assert_eq!(recovered.recover_from_s3().unwrap(), 1);
        assert_eq!(recovered.uploaded_offset(), 10);
        assert_eq!(recovered.next_offset(), 10);
        let post_recovery = recovered.fetch(5, 1024).unwrap();
        assert_eq!(post_recovery.len(), 1);
        assert_eq!(post_recovery[0].1.as_ref(), b"chunk-5-to-9");
    }

    #[test]
    fn test_s3_stream_retention_ms_and_bytes_gc() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let stream = S3Stream::new(
            600,
            0,
            wal,
            Arc::clone(&storage) as Arc<dyn ObjectStorage>,
            log_cache,
            block_cache,
        );

        // Upload 4 objects of ~1 KiB each with distinct offsets and staggered timestamps.
        for i in 0..4i64 {
            let start = i * 10;
            let end = start + 9;
            stream
                .upload_batch(start, end, vec![Bytes::from(vec![i as u8; 1024])])
                .unwrap();
        }
        stream.next_offset.store(40, Ordering::Release);
        stream.uploaded_offset.store(40, Ordering::Release);

        // Stamp synthetic creation times: obj0=1000, obj1=2000, obj2=5000, obj3=9000
        {
            let mut objs = stream.s3_objects.write();
            objs[0].created_at_ms = 1_000;
            objs[1].created_at_ms = 2_000;
            objs[2].created_at_ms = 5_000;
            objs[3].created_at_ms = 9_000;
        }
        assert_eq!(stream.s3_object_count(), 4);

        // 1. Time-based retention: at now=10_000 with retention_ms=6_000, obj0 (age 9s) and
        //    obj1 (age 8s) expire; obj2 (age 5s) and obj3 (age 1s) remain.
        let (expired_objs, expired_bytes) = stream
            .enforce_retention_at(10_000, Some(6_000), None)
            .unwrap();
        assert_eq!(expired_objs, 2);
        assert!(expired_bytes >= 2048);
        assert_eq!(stream.s3_object_count(), 2);
        assert_eq!(stream.start_offset(), 20);
        assert_eq!(storage.list_objects("streams/600/").unwrap().len(), 2);

        // 2. Size-based retention: cap to 1500 bytes -> expires obj2, preserves newest obj3 (active tail).
        let (expired_objs2, expired_bytes2) = stream
            .enforce_retention_at(10_000, None, Some(1_500))
            .unwrap();
        assert_eq!(expired_objs2, 1);
        assert!(expired_bytes2 >= 1024);
        assert_eq!(stream.s3_object_count(), 1);
        assert_eq!(stream.start_offset(), 30);
        assert_eq!(storage.list_objects("streams/600/").unwrap().len(), 1);

        // Fetching trimmed offsets returns empty; fetching retained offset 30 returns obj3.
        assert!(stream.fetch(0, 4096).unwrap().is_empty());
        let live = stream.fetch(30, 4096).unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].0, 30);
        assert_eq!(live[0].1.len(), 1024);
    }
}
