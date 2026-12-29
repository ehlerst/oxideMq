use crate::client::ObjectStorage;
use crate::format::{S3DataBlock, S3ObjectCodec};
use crate::stream::{S3ObjectMeta, S3Stream};
use oxidemq_core::error::Result;
use std::sync::Arc;
use tracing::info;

/// Background compactor that merges small S3 data objects into larger, cost-optimized objects.
pub struct StreamCompactor {
    storage: Arc<dyn ObjectStorage>,
    target_object_size: usize,
}

impl StreamCompactor {
    pub fn new(storage: Arc<dyn ObjectStorage>, target_object_size: usize) -> Self {
        Self {
            storage,
            target_object_size,
        }
    }

    /// Compacts a contiguous run of small S3 objects for a stream (up to `target_object_size`)
    /// if there are 2 or more eligible objects.
    pub fn compact_stream(&self, stream: &S3Stream) -> Result<Option<S3ObjectMeta>> {
        let _compact_guard = stream.compact_lock.lock();

        let objects: Vec<S3ObjectMeta> = {
            let s3_objs = stream.s3_objects.read();
            let mut sorted: Vec<S3ObjectMeta> = s3_objs.iter().cloned().collect();
            sorted.sort_by_key(|m| m.start_offset);

            // Pick the first contiguous run of >= 2 small objects, bounded by target_object_size
            let mut run: Vec<S3ObjectMeta> = Vec::new();
            let mut run_bytes: usize = 0;

            for meta in sorted {
                if !meta.is_compacted && meta.size_bytes < self.target_object_size {
                    if !run.is_empty()
                        && run_bytes.saturating_add(meta.size_bytes) > self.target_object_size
                    {
                        if run.len() >= 2 {
                            break;
                        }
                        run.clear();
                        run_bytes = 0;
                    }
                    run_bytes = run_bytes.saturating_add(meta.size_bytes);
                    run.push(meta);
                } else if run.len() >= 2 {
                    break;
                } else {
                    run.clear();
                    run_bytes = 0;
                }
            }
            run
        };

        if objects.len() < 2 {
            return Ok(None);
        }

        let mut merged_blocks: Vec<S3DataBlock> = Vec::new();
        let mut keys_to_delete = Vec::new();
        let mut min_offset = i64::MAX;
        let mut max_offset = i64::MIN;
        let mut max_created_at_ms = 0u64;
        let mut total_records = 0;
        let mut accumulated_bytes: usize = 0;

        for meta in &objects {
            let raw_data = self.storage.get_object(&meta.key)?;
            let raw_len = raw_data.len();

            // Guard against recovered `.data` objects whose size_bytes was unknown (0):
            // never merge past `target_object_size` once we already have >= 2 objects.
            if keys_to_delete.len() >= 2
                && accumulated_bytes.saturating_add(raw_len) > self.target_object_size
            {
                break;
            }

            let blocks = S3ObjectCodec::decode_all_bytes(raw_data)?;

            for block in blocks {
                if block.start_offset < min_offset {
                    min_offset = block.start_offset;
                }
                if block.end_offset > max_offset {
                    max_offset = block.end_offset;
                }
                total_records += block.record_count;
                merged_blocks.push(block);
            }

            max_created_at_ms = max_created_at_ms.max(meta.created_at_ms);
            accumulated_bytes = accumulated_bytes.saturating_add(raw_len);
            keys_to_delete.push(meta.key.clone());

            if keys_to_delete.len() >= 2 && accumulated_bytes >= self.target_object_size {
                break;
            }
        }

        if keys_to_delete.len() < 2 || merged_blocks.is_empty() {
            return Ok(None);
        }

        // Encode merged object
        let merged_bytes = S3ObjectCodec::encode(&merged_blocks);
        let my_epoch = stream.leader_epoch();
        let compacted_key = if my_epoch > 0 {
            format!(
                "streams/{}/e{:08}_{:020}_{:020}.compacted.data",
                stream.stream_id(),
                my_epoch,
                min_offset,
                max_offset
            )
        } else {
            format!(
                "streams/{}/{:020}_{:020}.compacted.data",
                stream.stream_id(),
                min_offset,
                max_offset
            )
        };

        let size_bytes = merged_bytes.len();
        if my_epoch > 0 {
            // S3-side epoch fence before uploading compacted object or deleting old objects!
            stream.fence_or_advance_manifest(None, None)?;
            match self
                .storage
                .put_object_if_none_match(&compacted_key, merged_bytes)?
            {
                crate::client::CasPutResult::Written { .. } => {}
                crate::client::CasPutResult::PreconditionFailed => {
                    return Err(oxidemq_core::error::OxideMqError::Storage(format!(
                        "Refusing to overwrite existing compacted object '{}'",
                        compacted_key
                    )));
                }
            }
            // Re-verify epoch fence & confirm compacted object watermark at S3 BEFORE deleting any source objects!
            if let Err(e) = stream.fence_and_commit_manifest(
                None,
                Some(max_offset.saturating_add(1)),
                Some(max_offset),
            ) {
                let _ = self.storage.delete_object(&compacted_key);
                return Err(e);
            }
        } else {
            self.storage.put_object(&compacted_key, merged_bytes)?;
        }

        let compacted_meta = S3ObjectMeta {
            key: compacted_key,
            start_offset: min_offset,
            end_offset: max_offset,
            record_count: total_records,
            size_bytes,
            created_at_ms: if max_created_at_ms > 0 {
                max_created_at_ms
            } else {
                crate::stream::now_millis()
            },
            is_compacted: true,
        };

        // Update stream metadata: replace old small objects with compacted object
        {
            let mut s3_objs = stream.s3_objects.write();
            s3_objs.retain(|m| !keys_to_delete.contains(&m.key));
            s3_objs.push(compacted_meta.clone());
            s3_objs.sort_by_key(|k| k.start_offset);
        }

        // Delete obsolete small objects from S3
        self.storage.delete_objects(&keys_to_delete)?;

        info!(
            "Compacted {} small S3 objects into {:?} ({} bytes, {} records) for stream {}",
            objects.len(),
            compacted_meta.key,
            compacted_meta.size_bytes,
            compacted_meta.record_count,
            stream.stream_id()
        );

        Ok(Some(compacted_meta))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_cache::BlockCache;
    use crate::client::MemoryObjectStorage;
    use crate::log_cache::LogCache;
    use bytes::Bytes;
    use oxidemq_wal::memory::MemoryWal;

    #[test]
    fn test_stream_compactor() {
        let storage = Arc::new(MemoryObjectStorage::new());
        let wal = Arc::new(MemoryWal::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let stream = S3Stream::new(1, 0, wal, storage.clone(), log_cache, block_cache);

        // Upload two small batches
        stream
            .upload_batch(0, 4, vec![Bytes::from_static(b"data-0-4")])
            .unwrap();
        stream
            .upload_batch(5, 9, vec![Bytes::from_static(b"data-5-9")])
            .unwrap();

        assert_eq!(stream.s3_object_count(), 2);
        assert_eq!(storage.list_objects("streams/1").unwrap().len(), 2);

        let compactor = StreamCompactor::new(storage.clone(), 64 * 1024 * 1024);
        let compacted = compactor
            .compact_stream(&stream)
            .unwrap()
            .expect("Compacted");

        assert_eq!(compacted.start_offset, 0);
        assert_eq!(compacted.end_offset, 9);
        assert_eq!(stream.s3_object_count(), 1);

        // Old small objects deleted from S3, 1 compacted object remains
        let remaining_objects = storage.list_objects("streams/1").unwrap();
        assert_eq!(remaining_objects.len(), 1);
        assert!(remaining_objects[0].contains("compacted"));
    }
}
