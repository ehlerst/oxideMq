use crate::frame::{WalRecord, HEADER_SIZE};
use crate::recovery::WalRecovery;
use crate::segment::{WalSegment, WAL_FILE_EXTENSION};
use crate::WalEngine;
use bytes::Bytes;
use crossbeam_channel::{bounded, unbounded, Receiver, Sender};
use oxidemq_core::config::WalConfig;
use oxidemq_core::error::{OxideMqError, Result};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fs;
use std::io::IoSlice;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tracing::{error, info};

/// Metadata summary of a closed (immutable) WAL segment used to determine when
/// all records in that segment have been safely uploaded to object storage.
#[derive(Debug, Clone)]
struct SealedSegmentMeta {
    base_seq: u64,
    path: PathBuf,
    /// Maximum logical record offset stored in this segment for each stream_id.
    max_stream_offsets: HashMap<u64, i64>,
}

enum WalMessage {
    Append {
        stream_id: u64,
        offset: i64,
        data: Bytes,
        resp: Sender<Result<u64>>,
    },
    AppendBatch {
        entries: Vec<(u64, i64, Bytes)>,
        resp: Sender<Result<u64>>,
    },
    Flush {
        resp: Sender<Result<()>>,
    },
    Trim {
        _stream_id: u64,
        _up_to_offset: i64,
        resp: Sender<Result<()>>,
    },
    Shutdown,
}

/// Persistent, file-backed Write-Ahead Log engine featuring high-throughput Group Commit.
pub struct FileWal {
    dir: PathBuf,
    next_seq: Arc<AtomicU64>,
    sealed_segments: Arc<Mutex<Vec<SealedSegmentMeta>>>,
    tx: Sender<WalMessage>,
    worker_handle: Option<thread::JoinHandle<()>>,
}

impl FileWal {
    /// Returns the current monotonic sequence watermark.
    pub fn next_seq(&self) -> u64 {
        self.next_seq.load(Ordering::SeqCst)
    }

    /// Returns the directory path storing WAL segment files.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Opens or initializes a `FileWal` in the specified directory using the given configuration.
    /// Performs crash-recovery before accepting append requests.
    pub fn open(config: WalConfig) -> Result<Self> {
        let dir = config.dir.clone();
        fs::create_dir_all(&dir)?;

        // Step 1: Run recovery on existing segments
        let report = WalRecovery::recover(&dir)?;
        let start_seq = report.highest_seq + 1;
        let next_seq = Arc::new(AtomicU64::new(start_seq));

        // Step 2: Open active segment & index any existing closed segments for safe pruning
        let (active_segment, existing_sealed, active_offsets) =
            Self::init_segments(&dir, start_seq)?;
        let sealed_segments = Arc::new(Mutex::new(existing_sealed));

        // Step 3: Launch Group Commit worker thread
        let (tx, rx) = unbounded();
        let worker_dir = dir.clone();
        let worker_next_seq = Arc::clone(&next_seq);
        let worker_sealed = Arc::clone(&sealed_segments);

        let handle = thread::Builder::new()
            .name("wal-group-commit".to_string())
            .spawn(move || {
                Self::run_group_commit_loop(
                    worker_dir,
                    config,
                    active_segment,
                    active_offsets,
                    worker_sealed,
                    worker_next_seq,
                    rx,
                );
            })
            .map_err(|e| OxideMqError::Storage(format!("Failed to spawn WAL worker: {}", e)))?;

        Ok(Self {
            dir,
            next_seq,
            sealed_segments,
            tx,
            worker_handle: Some(handle),
        })
    }

    fn init_segments(
        dir: &Path,
        start_seq: u64,
    ) -> Result<(WalSegment, Vec<SealedSegmentMeta>, HashMap<u64, i64>)> {
        let mut segment_paths: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                if let Some(filename) = path.file_name().and_then(|f| f.to_str()) {
                    if filename.ends_with(WAL_FILE_EXTENSION) {
                        if let Some(base_seq) = WalSegment::parse_base_seq_from_filename(filename) {
                            segment_paths.push((base_seq, path));
                        }
                    }
                }
            }
        }
        segment_paths.sort_by_key(|k| k.0);

        let Some((active_base_seq, active_path)) = segment_paths.pop() else {
            return Ok((
                WalSegment::create(dir, start_seq)?,
                Vec::new(),
                HashMap::new(),
            ));
        };

        let mut sealed = Vec::with_capacity(segment_paths.len());
        for (base_seq, path) in segment_paths {
            let max_stream_offsets = Self::scan_segment_max_offsets(&path, base_seq)?;
            sealed.push(SealedSegmentMeta {
                base_seq,
                path,
                max_stream_offsets,
            });
        }

        let active_offsets = Self::scan_segment_max_offsets(&active_path, active_base_seq)?;
        let active_segment = WalSegment::open_append(active_path, active_base_seq)?;
        Ok((active_segment, sealed, active_offsets))
    }

    fn scan_segment_max_offsets(path: &Path, base_seq: u64) -> Result<HashMap<u64, i64>> {
        let mut seg = WalSegment::open_append(path.to_path_buf(), base_seq)?;
        let raw_data = seg.read_all()?;
        let mut cursor = 0usize;
        let mut max_offsets: HashMap<u64, i64> = HashMap::new();
        while cursor < raw_data.len() {
            match WalRecord::decode(&raw_data[cursor..]) {
                Ok(Some((rec, consumed))) => {
                    cursor += consumed;
                    let entry = max_offsets.entry(rec.stream_id).or_insert(rec.offset);
                    if rec.offset > *entry {
                        *entry = rec.offset;
                    }
                }
                _ => break,
            }
        }
        Ok(max_offsets)
    }

    fn run_group_commit_loop(
        dir: PathBuf,
        config: WalConfig,
        mut segment: WalSegment,
        mut active_stream_offsets: HashMap<u64, i64>,
        sealed_segments: Arc<Mutex<Vec<SealedSegmentMeta>>>,
        next_seq: Arc<AtomicU64>,
        rx: Receiver<WalMessage>,
    ) {
        let max_segment_size = config.max_segment_size_bytes;
        let sync_to_disk = config.sync_to_disk;
        let max_batch_size = config.max_batch_records;
        let commit_window = Duration::from_micros(config.group_commit_window_micros);

        let mut headers: Vec<[u8; HEADER_SIZE]> = Vec::with_capacity(max_batch_size.min(1024));
        let mut payloads: Vec<Bytes> = Vec::with_capacity(max_batch_size.min(1024));
        let mut pending_responses: Vec<(Sender<Result<u64>>, u64)> =
            Vec::with_capacity(max_batch_size.min(1024));

        while let Ok(first_msg) = rx.recv() {
            match first_msg {
                WalMessage::Shutdown => break,
                WalMessage::Flush { resp } => {
                    let res = segment.sync();
                    let _ = resp.send(res);
                }
                WalMessage::Trim {
                    _stream_id: _,
                    _up_to_offset: _,
                    resp,
                } => {
                    // For now acknowledge trim. Segment deletion is managed by compactor.
                    let _ = resp.send(Ok(()));
                }
                first_write @ (WalMessage::Append { .. } | WalMessage::AppendBatch { .. }) => {
                    headers.clear();
                    payloads.clear();
                    pending_responses.clear();

                    let mut push_write = |msg: WalMessage,
                                          headers: &mut Vec<[u8; HEADER_SIZE]>,
                                          payloads: &mut Vec<Bytes>,
                                          pending_responses: &mut Vec<(
                        Sender<Result<u64>>,
                        u64,
                    )>,
                                          active_offsets: &mut HashMap<u64, i64>|
                     -> bool {
                        match msg {
                            WalMessage::Append {
                                stream_id,
                                offset,
                                data,
                                resp,
                            } => {
                                let seq = next_seq.fetch_add(1, Ordering::SeqCst);
                                let max_off = active_offsets.entry(stream_id).or_insert(offset);
                                if offset > *max_off {
                                    *max_off = offset;
                                }
                                headers
                                    .push(WalRecord::encode_header(seq, stream_id, offset, &data));
                                payloads.push(data);
                                pending_responses.push((resp, seq));
                                true
                            }
                            WalMessage::AppendBatch { entries, resp } => {
                                if entries.is_empty() {
                                    let seq = next_seq.load(Ordering::SeqCst).saturating_sub(1);
                                    let _ = resp.send(Ok(seq));
                                    return true;
                                }
                                let count = entries.len() as u64;
                                let first_seq = next_seq.fetch_add(count, Ordering::SeqCst);
                                let mut last_seq = first_seq;
                                for (idx, (stream_id, offset, data)) in
                                    entries.into_iter().enumerate()
                                {
                                    let seq = first_seq + idx as u64;
                                    last_seq = seq;
                                    let max_off = active_offsets.entry(stream_id).or_insert(offset);
                                    if offset > *max_off {
                                        *max_off = offset;
                                    }
                                    headers.push(WalRecord::encode_header(
                                        seq, stream_id, offset, &data,
                                    ));
                                    payloads.push(data);
                                }
                                pending_responses.push((resp, last_seq));
                                true
                            }
                            WalMessage::Flush { resp } => {
                                let _ = resp.send(segment.sync());
                                true
                            }
                            WalMessage::Trim { resp, .. } => {
                                let _ = resp.send(Ok(()));
                                true
                            }
                            WalMessage::Shutdown => false,
                        }
                    };

                    if !push_write(
                        first_write,
                        &mut headers,
                        &mut payloads,
                        &mut pending_responses,
                        &mut active_stream_offsets,
                    ) {
                        let _ = segment.sync();
                        return;
                    }

                    // Non-blocking drain up to max_batch_size records
                    while payloads.len() < max_batch_size {
                        match rx.try_recv() {
                            Ok(msg) => {
                                if !push_write(
                                    msg,
                                    &mut headers,
                                    &mut payloads,
                                    &mut pending_responses,
                                    &mut active_stream_offsets,
                                ) {
                                    let _ = segment.sync();
                                    return;
                                }
                            }
                            Err(_) => break,
                        }
                    }

                    // Optional short group commit window to amortize fsync when syncing to disk
                    if sync_to_disk && payloads.len() < 16 && !commit_window.is_zero() {
                        thread::sleep(commit_window);
                        while payloads.len() < max_batch_size {
                            match rx.try_recv() {
                                Ok(msg) => {
                                    if !push_write(
                                        msg,
                                        &mut headers,
                                        &mut payloads,
                                        &mut pending_responses,
                                        &mut active_stream_offsets,
                                    ) {
                                        let _ = segment.sync();
                                        return;
                                    }
                                }
                                Err(_) => break,
                            }
                        }
                    }

                    // Zero-copy vectored write (writev): alternating 36-byte stack headers & Bytes slices
                    let append_res = if payloads.is_empty() {
                        Ok(segment.size)
                    } else {
                        let mut io_slices: Vec<IoSlice<'_>> =
                            Vec::with_capacity(payloads.len() * 2);
                        for (hdr, payload) in headers.iter().zip(payloads.iter()) {
                            io_slices.push(IoSlice::new(hdr));
                            if !payload.is_empty() {
                                io_slices.push(IoSlice::new(payload.as_ref()));
                            }
                        }
                        segment.append_vectored(&mut io_slices)
                    };

                    let sync_res = if append_res.is_ok() && sync_to_disk {
                        segment.sync()
                    } else {
                        Ok(())
                    };

                    let final_err = append_res.err().or_else(|| sync_res.err());

                    match final_err {
                        None => {
                            for (resp, seq) in pending_responses.drain(..) {
                                let _ = resp.send(Ok(seq));
                            }
                        }
                        Some(e) => {
                            error!("WAL append failed during group commit: {}", e);
                            let err_msg = e.to_string();
                            for (resp, _) in pending_responses.drain(..) {
                                let _ = resp.send(Err(OxideMqError::Storage(err_msg.clone())));
                            }
                        }
                    }

                    // Check if segment rotation is required
                    if segment.size >= max_segment_size {
                        let new_base_seq = next_seq.load(Ordering::SeqCst);
                        match WalSegment::create(&dir, new_base_seq) {
                            Ok(new_segment) => {
                                let sealed = SealedSegmentMeta {
                                    base_seq: segment.base_seq,
                                    path: segment.path.clone(),
                                    max_stream_offsets: std::mem::take(&mut active_stream_offsets),
                                };
                                sealed_segments.lock().push(sealed);
                                info!(
                                    "Rolled WAL segment to new base sequence {:020}",
                                    new_base_seq
                                );
                                segment = new_segment;
                            }
                            Err(err) => {
                                error!("Failed to roll WAL segment: {}", err);
                            }
                        }
                    }
                }
            }
        }

        let _ = segment.sync();
    }

    /// Read records for a given stream starting from `start_offset` up to `max_bytes` from disk segments.
    pub fn read_stream(
        &self,
        stream_id: u64,
        start_offset: i64,
        max_bytes: usize,
    ) -> Result<Vec<WalRecord>> {
        let mut segment_paths: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                if let Some(filename) = path.file_name().and_then(|f| f.to_str()) {
                    if filename.ends_with(WAL_FILE_EXTENSION) {
                        if let Some(base_seq) = WalSegment::parse_base_seq_from_filename(filename) {
                            segment_paths.push((base_seq, path));
                        }
                    }
                }
            }
        }
        segment_paths.sort_by_key(|k| k.0);

        let mut matching_records = Vec::new();
        let mut total_bytes = 0;

        for (base_seq, path) in segment_paths {
            let mut segment = WalSegment::open_append(path, base_seq)?;
            let raw_data = segment.read_all()?;
            let mut cursor = 0;

            while cursor < raw_data.len() {
                if let Ok(Some((rec, consumed))) = WalRecord::decode(&raw_data[cursor..]) {
                    cursor += consumed;
                    if rec.stream_id == stream_id && rec.offset >= start_offset {
                        total_bytes += rec.payload.len();
                        matching_records.push(rec);
                        if total_bytes >= max_bytes {
                            return Ok(matching_records);
                        }
                    }
                } else {
                    break;
                }
            }
        }

        Ok(matching_records)
    }

    /// Truncate or purge segments older than `min_seq`.
    pub fn purge_segments_before(&self, min_seq: u64) -> Result<usize> {
        let mut purged = 0;
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                if let Some(filename) = path.file_name().and_then(|f| f.to_str()) {
                    if let Some(base_seq) = WalSegment::parse_base_seq_from_filename(filename) {
                        if base_seq < min_seq {
                            fs::remove_file(&path)?;
                            purged += 1;
                        }
                    }
                }
            }
        }
        self.sealed_segments
            .lock()
            .retain(|s| s.base_seq >= min_seq);
        Ok(purged)
    }

    /// Reads all valid WAL records across every segment in chronological order.
    pub fn read_all_records_from_disk(&self) -> Result<Vec<WalRecord>> {
        let mut segment_paths: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                if let Some(filename) = path.file_name().and_then(|f| f.to_str()) {
                    if filename.ends_with(WAL_FILE_EXTENSION) {
                        if let Some(base_seq) = WalSegment::parse_base_seq_from_filename(filename) {
                            segment_paths.push((base_seq, path));
                        }
                    }
                }
            }
        }
        segment_paths.sort_by_key(|k| k.0);

        let mut records = Vec::new();
        for (base_seq, path) in segment_paths {
            let mut segment = WalSegment::open_append(path, base_seq)?;
            let raw_data = segment.read_all()?;
            let mut cursor = 0usize;
            while cursor < raw_data.len() {
                match WalRecord::decode(&raw_data[cursor..]) {
                    Ok(Some((rec, consumed))) => {
                        cursor += consumed;
                        records.push(rec);
                    }
                    _ => break,
                }
            }
        }
        Ok(records)
    }

    /// Deletes closed (immutable) WAL segments where every contained stream record
    /// has been durably uploaded to S3 (`uploaded_offset > max_offset_in_segment`),
    /// or belongs to a stream no longer active in `stream_uploaded_offsets`.
    ///
    /// The currently active segment is never deleted.
    pub fn purge_uploaded_segments_inner(
        &self,
        stream_uploaded_offsets: &HashMap<u64, i64>,
    ) -> Result<usize> {
        let mut sealed = self.sealed_segments.lock();
        if sealed.is_empty() {
            return Ok(0);
        }

        let mut purged = 0usize;
        let mut retained = Vec::with_capacity(sealed.len());

        for seg in sealed.drain(..) {
            let all_uploaded = seg.max_stream_offsets.iter().all(|(sid, &max_off)| {
                match stream_uploaded_offsets.get(sid) {
                    Some(&uploaded_off) => uploaded_off > max_off,
                    // If stream_id is not present in active partitions (e.g. topic deleted
                    // or partition migrated off this broker in multi-broker mode), do not
                    // block purging obsolete closed segments even when active map is empty.
                    None => true,
                }
            });

            if all_uploaded {
                match fs::remove_file(&seg.path) {
                    Ok(()) => {
                        purged += 1;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        // Already deleted externally
                    }
                    Err(e) => {
                        error!(
                            "Failed to remove obsolete WAL segment {:?}: {}",
                            seg.path, e
                        );
                        retained.push(seg);
                    }
                }
            } else {
                retained.push(seg);
            }
        }

        *sealed = retained;
        Ok(purged)
    }
}

impl WalEngine for FileWal {
    #[optimize(speed)]
    fn append(&self, stream_id: u64, offset: i64, data: &[u8]) -> Result<u64> {
        self.append_bytes(stream_id, offset, Bytes::copy_from_slice(data))
    }

    #[optimize(speed)]
    fn append_bytes(&self, stream_id: u64, offset: i64, data: Bytes) -> Result<u64> {
        let (resp_tx, resp_rx) = bounded(1);
        self.tx
            .send(WalMessage::Append {
                stream_id,
                offset,
                data,
                resp: resp_tx,
            })
            .map_err(|_| OxideMqError::Storage("WAL worker channel disconnected".to_string()))?;

        resp_rx
            .recv()
            .map_err(|_| OxideMqError::Storage("WAL worker dropped response channel".to_string()))?
    }

    #[optimize(speed)]
    fn append_batch(&self, entries: Vec<(u64, i64, Bytes)>) -> Result<u64> {
        if entries.is_empty() {
            return Ok(self.next_seq.load(Ordering::SeqCst).saturating_sub(1));
        }
        let (resp_tx, resp_rx) = bounded(1);
        self.tx
            .send(WalMessage::AppendBatch {
                entries,
                resp: resp_tx,
            })
            .map_err(|_| OxideMqError::Storage("WAL worker channel disconnected".to_string()))?;

        resp_rx
            .recv()
            .map_err(|_| OxideMqError::Storage("WAL worker dropped response channel".to_string()))?
    }

    fn flush(&self) -> Result<()> {
        let (resp_tx, resp_rx) = bounded(1);
        self.tx
            .send(WalMessage::Flush { resp: resp_tx })
            .map_err(|_| OxideMqError::Storage("WAL worker channel disconnected".to_string()))?;

        resp_rx
            .recv()
            .map_err(|_| OxideMqError::Storage("WAL worker dropped response channel".to_string()))?
    }

    fn trim(&self, stream_id: u64, up_to_offset: i64) -> Result<()> {
        let (resp_tx, resp_rx) = bounded(1);
        self.tx
            .send(WalMessage::Trim {
                _stream_id: stream_id,
                _up_to_offset: up_to_offset,
                resp: resp_tx,
            })
            .map_err(|_| OxideMqError::Storage("WAL worker channel disconnected".to_string()))?;

        resp_rx
            .recv()
            .map_err(|_| OxideMqError::Storage("WAL worker dropped response channel".to_string()))?
    }

    fn read_all_records(&self) -> Result<Vec<WalRecord>> {
        self.read_all_records_from_disk()
    }

    fn read_stream(
        &self,
        stream_id: u64,
        start_offset: i64,
        max_bytes: usize,
    ) -> Result<Vec<WalRecord>> {
        FileWal::read_stream(self, stream_id, start_offset, max_bytes)
    }

    fn purge_uploaded_segments(
        &self,
        stream_uploaded_offsets: &HashMap<u64, i64>,
    ) -> Result<usize> {
        self.purge_uploaded_segments_inner(stream_uploaded_offsets)
    }
}

impl Drop for FileWal {
    fn drop(&mut self) {
        let _ = self.tx.send(WalMessage::Shutdown);
        if let Some(handle) = self.worker_handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_file_wal_append_and_recovery() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_size_bytes: 1024 * 1024,
            group_commit_window_micros: 0,
            max_batch_records: 100,
            sync_to_disk: true,
            direct_io: false,
        };

        // Write records
        {
            let wal = FileWal::open(config.clone()).unwrap();
            let s1 = wal.append(1, 0, b"message-0").unwrap();
            let s2 = wal.append(1, 1, b"message-1").unwrap();
            let s3 = wal.append(2, 0, b"other-stream-0").unwrap();

            assert_eq!(s1, 1);
            assert_eq!(s2, 2);
            assert_eq!(s3, 3);
            wal.flush().unwrap();

            let recs = wal.read_stream(1, 0, 1024).unwrap();
            assert_eq!(recs.len(), 2);
            assert_eq!(recs[0].payload.as_ref(), b"message-0");
            assert_eq!(recs[1].payload.as_ref(), b"message-1");
        }

        // Re-open WAL (crash / restart simulation)
        {
            let wal = FileWal::open(config).unwrap();
            let recs = wal.read_stream(1, 0, 1024).unwrap();
            assert_eq!(recs.len(), 2);

            let s4 = wal.append(1, 2, b"message-2").unwrap();
            assert_eq!(s4, 4);
            assert_eq!(wal.next_seq(), 5);

            wal.trim(1, 1).unwrap();
        }
    }

    #[test]
    fn test_file_wal_segment_rollover_and_purge() {
        let dir = tempdir().unwrap();
        // Tiny segment size to force segment rotation
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_size_bytes: 128,
            group_commit_window_micros: 100,
            max_batch_records: 5,
            sync_to_disk: true,
            direct_io: false,
        };

        let wal = FileWal::open(config).unwrap();
        for i in 0..10 {
            wal.append(1, i, format!("payload-data-line-{}", i).as_bytes())
                .unwrap();
        }
        wal.flush().unwrap();

        let recs = wal.read_stream(1, 0, 50).unwrap();
        assert!(!recs.is_empty());

        // Purge old segments
        let purged = wal.purge_segments_before(5).unwrap();
        assert!(purged > 0);
    }

    #[test]
    fn test_file_wal_append_batch_vectored_and_recovery() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_size_bytes: 1024 * 1024,
            group_commit_window_micros: 0,
            max_batch_records: 100,
            sync_to_disk: true,
            direct_io: false,
        };

        {
            let wal = FileWal::open(config.clone()).unwrap();
            let entries = vec![
                (10, 0, Bytes::from_static(b"batch-rec-0")),
                (11, 0, Bytes::from_static(b"batch-rec-1")),
                (10, 1, Bytes::from(vec![0xABu8; 4096])),
                (12, 0, Bytes::new()),
            ];
            let last_seq = wal.append_batch(entries).unwrap();
            assert_eq!(last_seq, 4);
            assert_eq!(wal.next_seq(), 5);
        }

        // Verify crash recovery validates CRC32C of every vectored frame
        let wal = FileWal::open(config).unwrap();
        assert_eq!(wal.next_seq(), 5);
        let s10 = wal.read_stream(10, 0, 16 * 1024).unwrap();
        assert_eq!(s10.len(), 2);
        assert_eq!(s10[0].payload.as_ref(), b"batch-rec-0");
        assert_eq!(s10[1].payload.len(), 4096);
        let s11 = wal.read_stream(11, 0, 1024).unwrap();
        assert_eq!(s11.len(), 1);
        assert_eq!(s11[0].payload.as_ref(), b"batch-rec-1");
        let s12 = wal.read_stream(12, 0, 1024).unwrap();
        assert_eq!(s12.len(), 1);
        assert!(s12[0].payload.is_empty());
    }

    #[test]
    fn test_file_wal_purge_uploaded_segments_safety() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_size_bytes: 120, // force frequent segment rollovers
            group_commit_window_micros: 0,
            max_batch_records: 1,
            sync_to_disk: false,
            direct_io: false,
        };

        let wal = FileWal::open(config).unwrap();
        for i in 0..8i64 {
            wal.append(100, i, b"segment-payload-0123456789abcdef")
                .unwrap();
        }
        wal.flush().unwrap();

        let count_wal_files = || {
            fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| {
                    e.file_name()
                        .to_str()
                        .is_some_and(|n| n.ends_with(WAL_FILE_EXTENSION))
                })
                .count()
        };

        let initial_files = count_wal_files();
        assert!(
            initial_files >= 3,
            "expected multiple rolled WAL segments, got {}",
            initial_files
        );

        // Nothing uploaded yet -> 0 segments purged
        let mut uploaded = HashMap::new();
        uploaded.insert(100u64, 0i64);
        assert_eq!(wal.purge_uploaded_segments(&uploaded).unwrap(), 0);
        assert_eq!(count_wal_files(), initial_files);

        // Advance uploaded_offset past all records -> closed segments purged, active segment preserved!
        uploaded.insert(100u64, 8i64);
        let purged = wal.purge_uploaded_segments(&uploaded).unwrap();
        assert!(purged >= 2, "expected closed segments to be purged");
        assert_eq!(
            count_wal_files(),
            1,
            "active WAL segment must never be deleted"
        );
    }
}
