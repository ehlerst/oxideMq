//! Integration & concurrency stress tests for S3Stream compaction, cold reads,
//! safe WAL segment pruning, and post-compaction crash recovery.
//!
//! Run directly with:
//! `cargo test -p oxidemq-s3stream --test compaction_stress -- --nocapture`

use bytes::Bytes;
use oxidemq_core::config::WalConfig;
use oxidemq_s3stream::block_cache::BlockCache;
use oxidemq_s3stream::client::{MemoryObjectStorage, ObjectStorage};
use oxidemq_s3stream::compactor::StreamCompactor;
use oxidemq_s3stream::log_cache::LogCache;
use oxidemq_s3stream::stream::S3Stream;
use oxidemq_wal::file::FileWal;
use oxidemq_wal::memory::MemoryWal;
use oxidemq_wal::WalEngine;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tempfile::tempdir;

fn make_payload(stream_id: u64, offset: i64, size: usize) -> Bytes {
    let header = format!("s{}-o{:06}-", stream_id, offset);
    let mut buf = Vec::with_capacity(size.max(header.len()));
    buf.extend_from_slice(header.as_bytes());
    while buf.len() < size {
        buf.push(b'A' + ((offset as usize + buf.len()) % 26) as u8);
    }
    Bytes::from(buf)
}

#[test]
fn test_compaction_respects_target_object_size_bound() {
    let storage = Arc::new(MemoryObjectStorage::new());
    let wal = Arc::new(MemoryWal::new());
    let log_cache = Arc::new(LogCache::new(1024 * 1024));
    let block_cache = Arc::new(BlockCache::new(1024 * 1024));

    let stream = S3Stream::new(
        10,
        0,
        wal,
        Arc::clone(&storage) as Arc<dyn ObjectStorage>,
        log_cache,
        block_cache,
    );

    // Upload 10 small 16 KiB batches (~160 KiB total)
    let mut expected: HashMap<i64, Bytes> = HashMap::new();
    for i in 0..10i64 {
        let payload = make_payload(10, i, 16 * 1024);
        expected.insert(i, payload.clone());
        stream.append(payload).unwrap();
        let flushed = stream.flush_to_s3(32 * 1024).unwrap();
        assert!(flushed.is_some());
    }
    assert_eq!(stream.s3_object_count(), 10);

    // Target 50 KiB -> each pass should compact at most 3 objects (~48 KiB), never all 160 KiB at once
    let target_bytes = 50 * 1024;
    let compactor =
        StreamCompactor::new(Arc::clone(&storage) as Arc<dyn ObjectStorage>, target_bytes);

    let pass1 = compactor
        .compact_stream(&stream)
        .unwrap()
        .expect("pass 1 should compact first bounded run");
    assert!(
        pass1.size_bytes <= target_bytes + 4096,
        "compacted object {} exceeded target {} by too much",
        pass1.size_bytes,
        target_bytes
    );
    assert!(
        pass1.end_offset < 9,
        "pass 1 should stop at target bound instead of merging all 10 objects"
    );

    // Keep compacting remaining small objects until no eligible runs remain
    let mut total_compactions = 1usize;
    while compactor.compact_stream(&stream).unwrap().is_some() {
        total_compactions += 1;
        assert!(total_compactions <= 10, "compactor must terminate");
    }
    assert!(
        total_compactions >= 3,
        "expected >=3 bounded compaction passes, got {}",
        total_compactions
    );
    assert!(
        stream.s3_object_count() <= 4,
        "expected <=4 compacted objects, got {}",
        stream.s3_object_count()
    );

    // Verify cold read of EVERY single offset from a fresh empty LogCache + BlockCache
    let cold_stream = S3Stream::new(
        10,
        0,
        Arc::new(MemoryWal::new()),
        Arc::clone(&storage) as Arc<dyn ObjectStorage>,
        Arc::new(LogCache::new(4096)),
        Arc::new(BlockCache::new(64 * 1024)),
    );
    let recovered = cold_stream.recover_from_s3().unwrap();
    assert_eq!(recovered, stream.s3_object_count());
    assert_eq!(cold_stream.next_offset(), 10);

    for off in 0..10i64 {
        let fetched = cold_stream.fetch(off, 256 * 1024).unwrap();
        let found = fetched
            .iter()
            .find(|(o, _)| *o == off)
            .unwrap_or_else(|| panic!("missing offset {} after bounded compaction", off));
        assert_eq!(found.1, expected[&off]);
    }
}

#[test]
fn test_compaction_stress_concurrent_produce_fetch_and_wal_purge() {
    let dir = tempdir().unwrap();
    let wal = Arc::new(
        FileWal::open(WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_size_bytes: 32 * 1024, // roll WAL segments frequently under stress
            group_commit_window_micros: 0,
            max_batch_records: 32,
            sync_to_disk: false,
            direct_io: false,
        })
        .unwrap(),
    );
    let storage = Arc::new(MemoryObjectStorage::new());
    // Intentionally small 64 KiB LogCache to force continuous cold S3 reads during compaction!
    let log_cache = Arc::new(LogCache::new(64 * 1024));
    let block_cache = Arc::new(BlockCache::new(256 * 1024));

    let num_streams = 4u64;
    let records_per_stream = 120i64;
    let payload_size = 2048usize;

    let streams: Vec<Arc<S3Stream>> = (0..num_streams)
        .map(|i| {
            Arc::new(S3Stream::new(
                100 + i,
                0,
                Arc::clone(&wal) as Arc<dyn WalEngine>,
                Arc::clone(&storage) as Arc<dyn ObjectStorage>,
                Arc::clone(&log_cache),
                Arc::clone(&block_cache),
            ))
        })
        .collect();

    let stop_flag = Arc::new(AtomicBool::new(false));
    let compactions_done = Arc::new(AtomicUsize::new(0));
    let wal_segments_purged = Arc::new(AtomicUsize::new(0));
    let cold_reads_verified = Arc::new(AtomicUsize::new(0));

    // Background uploader + WAL pruner thread
    let up_streams = streams.clone();
    let up_wal = Arc::clone(&wal);
    let up_stop = Arc::clone(&stop_flag);
    let up_purged = Arc::clone(&wal_segments_purged);
    let uploader = thread::spawn(move || {
        while !up_stop.load(Ordering::Acquire) {
            for s in &up_streams {
                // Flush small 8 KiB objects so compactor has plenty of small objects to merge
                let _ = s.flush_to_s3(8 * 1024).unwrap();
            }
            let uploaded: HashMap<u64, i64> = up_streams
                .iter()
                .map(|s| (s.stream_id(), s.uploaded_offset()))
                .collect();
            if let Ok(purged) = up_wal.purge_uploaded_segments(&uploaded) {
                up_purged.fetch_add(purged, Ordering::Relaxed);
            }
            thread::sleep(Duration::from_millis(2));
        }
        // Final drain after writers finish
        for s in &up_streams {
            while s.flush_to_s3(8 * 1024).unwrap().is_some() {}
        }
        let uploaded: HashMap<u64, i64> = up_streams
            .iter()
            .map(|s| (s.stream_id(), s.uploaded_offset()))
            .collect();
        if let Ok(purged) = up_wal.purge_uploaded_segments(&uploaded) {
            up_purged.fetch_add(purged, Ordering::Relaxed);
        }
    });

    // Background compactor thread merging small objects concurrently with uploads & reads
    let comp_streams = streams.clone();
    let comp_storage = Arc::clone(&storage);
    let comp_stop = Arc::clone(&stop_flag);
    let comp_counter = Arc::clone(&compactions_done);
    let compactor_thread = thread::spawn(move || {
        let compactor = StreamCompactor::new(comp_storage as Arc<dyn ObjectStorage>, 64 * 1024);
        while !comp_stop.load(Ordering::Acquire) {
            for s in &comp_streams {
                if let Ok(Some(_)) = compactor.compact_stream(s) {
                    comp_counter.fetch_add(1, Ordering::Relaxed);
                }
            }
            thread::sleep(Duration::from_millis(3));
        }
        // Final compaction pass
        for s in &comp_streams {
            while let Ok(Some(_)) = compactor.compact_stream(s) {
                comp_counter.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    // Concurrent reader thread reading historical offsets while compaction is actively mutating S3
    let read_streams = streams.clone();
    let read_stop = Arc::clone(&stop_flag);
    let read_counter = Arc::clone(&cold_reads_verified);
    let reader_thread = thread::spawn(move || {
        let mut cursor = 0i64;
        while !read_stop.load(Ordering::Acquire) {
            for s in &read_streams {
                let hw = s.next_offset();
                if hw > 0 {
                    let target = cursor % hw;
                    // Retry once if compaction deleted an object mid-read between snapshot & GetObject
                    let res = s
                        .fetch(target, 16 * 1024)
                        .or_else(|_| s.fetch(target, 16 * 1024));
                    if let Ok(batches) = res {
                        for (off, data) in batches {
                            assert_eq!(
                                data.len() % payload_size,
                                0,
                                "unexpected partial payload length {} on stream {} offset {}",
                                data.len(),
                                s.stream_id(),
                                off
                            );
                            for (idx, chunk) in data.chunks_exact(payload_size).enumerate() {
                                let rec_off = off + idx as i64;
                                let expected = make_payload(s.stream_id(), rec_off, payload_size);
                                assert_eq!(
                                    chunk,
                                    expected.as_ref(),
                                    "payload corruption on stream {} offset {}",
                                    s.stream_id(),
                                    rec_off
                                );
                                read_counter.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
            cursor = cursor.wrapping_add(7);
            thread::sleep(Duration::from_millis(1));
        }
    });

    // Parallel producer threads (one per stream)
    let mut producers = Vec::new();
    for s in &streams {
        let s = Arc::clone(s);
        producers.push(thread::spawn(move || {
            for off in 0..records_per_stream {
                let payload = make_payload(s.stream_id(), off, payload_size);
                let assigned = s.append(payload).unwrap();
                assert_eq!(assigned, off);
                if off % 10 == 0 {
                    thread::sleep(Duration::from_millis(2));
                }
            }
        }));
    }

    for p in producers {
        p.join().unwrap();
    }

    stop_flag.store(true, Ordering::Release);
    uploader.join().unwrap();
    compactor_thread.join().unwrap();
    reader_thread.join().unwrap();

    assert!(
        compactions_done.load(Ordering::Relaxed) >= 4,
        "expected >=4 compaction merges under stress, got {}",
        compactions_done.load(Ordering::Relaxed)
    );
    assert!(
        wal_segments_purged.load(Ordering::Relaxed) >= 1,
        "expected >=1 closed WAL segment purged under stress"
    );
    assert!(
        cold_reads_verified.load(Ordering::Relaxed) > 0,
        "expected concurrent reads to verify payloads during compaction"
    );

    // Final exhaustive byte-for-byte verification of EVERY record on EVERY stream from a cold restart!
    for s in &streams {
        let sid = s.stream_id();
        let cold = S3Stream::new(
            sid,
            0,
            Arc::new(MemoryWal::new()),
            Arc::clone(&storage) as Arc<dyn ObjectStorage>,
            Arc::new(LogCache::new(4096)),
            Arc::new(BlockCache::new(256 * 1024)),
        );
        let recovered_objs = cold.recover_from_s3().unwrap();
        assert!(recovered_objs >= 1);
        assert_eq!(cold.next_offset(), records_per_stream);

        let mut offset = 0i64;
        let mut seen = 0i64;
        while offset < records_per_stream {
            let batches = cold.fetch(offset, 64 * 1024).unwrap();
            assert!(
                !batches.is_empty(),
                "gap at stream {} offset {} after compaction + recovery",
                sid,
                offset
            );
            for (got_off, data) in batches {
                assert_eq!(data.len() % payload_size, 0);
                for (idx, chunk) in data.chunks_exact(payload_size).enumerate() {
                    let rec_off = got_off + idx as i64;
                    if rec_off < offset {
                        continue;
                    }
                    assert_eq!(
                        rec_off, offset,
                        "unexpected offset sequence on stream {}",
                        sid
                    );
                    assert_eq!(chunk, make_payload(sid, rec_off, payload_size).as_ref());
                    offset += 1;
                    seen += 1;
                }
            }
        }
        assert_eq!(seen, records_per_stream);
    }
}
