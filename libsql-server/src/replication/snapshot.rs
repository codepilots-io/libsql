use std::collections::HashSet;
use std::io::{SeekFrom, Write as _};
use std::mem::size_of;
use std::os::unix::prelude::FileExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context};
use futures::TryStreamExt;
use libsql_replication::frame::{FrameHeader, FrameMut};
use libsql_replication::snapshot::{SnapshotFile, SnapshotFileHeader};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::ReusableBoxFuture;
use uuid::Uuid;
use zerocopy::{AsBytes, FromBytes};

use crate::namespace::NamespaceName;
use crate::replication::primary::logger::LogFileHeader;

use super::primary::logger::{FrameEncryptor, LogFile};
use super::script_backup_manager::ScriptBackupManager;
use super::FrameNo;

/// This is the ratio of the space required to store snapshot vs size of the actual database.
/// When this ratio is exceeded, compaction is triggered.
const SNAPHOT_SPACE_AMPLIFICATION_FACTOR: u64 = 2;
/// The maximum amount of snapshot allowed before a compaction is required
const MAX_SNAPSHOT_NUMBER: usize = 32;

/// returns (db_id, start_frame_no, end_frame_no) for the given snapshot name
fn parse_snapshot_name(name: &str) -> Option<(Uuid, u64, u64)> {
    let (db_id_str, remaining) = name.split_at(36);
    let mut split = remaining.split("-");
    split.next()?;
    let start_index: u64 = split.next()?.parse().ok()?;
    let end_index: u64 = split.next()?.trim_end_matches(".snap").parse().ok()?;

    Some((Uuid::from_str(db_id_str).ok()?, start_index, end_index))
}

fn snapshot_list(db_path: &Path) -> impl Stream<Item = anyhow::Result<String>> + '_ {
    async_stream::try_stream! {
        let mut entries = tokio::fs::read_dir(snapshot_dir_path(db_path)).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            let Some(name) = path.file_name() else {
                continue;
            };
            let Some(name_str) = name.to_str() else {
                continue;
            };

            yield name_str.to_string();
        }
    }
}

/// Return snapshot file containing "logically" frame_no
pub async fn find_snapshot_file(
    db_path: &Path,
    frame_no: FrameNo,
    encryptor: Option<FrameEncryptor>,
) -> anyhow::Result<Option<SnapshotFile>> {
    let snapshot_dir_path = snapshot_dir_path(db_path);
    let snapshots = snapshot_list(db_path);
    tokio::pin!(snapshots);
    while let Some(name) = snapshots.next().await.transpose()? {
        let Some((_, start_frame_no, end_frame_no)) = parse_snapshot_name(&name) else {
            continue;
        };
        // we're looking for the frame right after the last applied frame on the replica
        if (start_frame_no..=end_frame_no).contains(&frame_no) {
            let snapshot_path = snapshot_dir_path.join(&name);
            tracing::debug!("found snapshot for frame {frame_no} at {snapshot_path:?}");
            let snapshot_file = SnapshotFile::open(&snapshot_path, encryptor).await?;
            return Ok(Some(snapshot_file));
        }
    }

    Ok(None)
}

#[derive(Clone, Debug)]
pub struct LogCompactor {
    sender: mpsc::Sender<(LogFile, PathBuf)>,
}

async fn compact(
    db_path: &Path,
    to_compact_file: LogFile,
    log_id: Uuid,
    merger: &mut SnapshotMerger,
    to_compact_path: &Path,
    scripted_backup: Option<ScriptBackupManager>,
    namespace: NamespaceName,
) -> anyhow::Result<()> {
    let before = Instant::now();
    match perform_compaction(db_path, to_compact_file, log_id, namespace, scripted_backup).await {
        Ok((snapshot_name, snapshot_frame_count, size_after)) => {
            tracing::info!(
                "snapshot `{snapshot_name}` successfully created, in {:?}",
                before.elapsed()
            );

            if let Err(e) = merger
                .register_snapshot(snapshot_name, snapshot_frame_count, size_after)
                .await
            {
                bail!("failed to register snapshot with snapshot merger: {e}");
            }

            if let Err(e) = std::fs::remove_file(to_compact_path) {
                bail!("failed to remove old log file `{to_compact_path:?}`: {e}",);
            }
        }
        Err(e) => {
            bail!("fatal error creating snapshot: {e}");
        }
    }

    Ok(())
}

/// Returns a list of pending snapshots to compact by reading the `to_compact` directory. Those
/// snapshots should be processed before any other.
fn pending_snapshots_list(compact_queue_dir: &Path) -> anyhow::Result<Vec<(LogFile, PathBuf)>> {
    let dir = std::fs::read_dir(compact_queue_dir)?;
    let mut to_compact = Vec::new();
    for entry in dir {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            let to_compact_path = entry.path();
            let file = std::fs::File::open(&to_compact_path)?;
            let size = file.metadata()?.len();
            // ignore empty log files
            if size == size_of::<LogFileHeader>() as u64 {
                if let Err(e) = std::fs::remove_file(&to_compact_path) {
                    tracing::warn!("failed to remove empty pending log: {e}");
                }
                continue;
            }
            // max log duration and frame number don't  matter, we compact the file and discard it
            // immediately.
            let to_compact_file = LogFile::new(file, u64::MAX, None, None)?;
            to_compact.push((to_compact_file, to_compact_path));
        }
    }

    // sort the logs by start frame_no, so that they are registered with the merger in the right
    // order.
    to_compact.sort_unstable_by_key(|(log, _)| log.header().start_frame_no.get());

    Ok(to_compact)
}

impl LogCompactor {
    pub(crate) fn new(
        db_path: &Path,
        log_id: Uuid,
        scripted_backup: Option<ScriptBackupManager>,
        namespace: NamespaceName,
    ) -> anyhow::Result<Self> {
        tracing::debug!("creating new log compactor");
        // a directory containing logs that need compaction
        let compact_queue_dir = db_path.join("to_compact");
        std::fs::create_dir_all(&compact_queue_dir)?;

        // setup the tmp dir
        let tmp_path = db_path.join("tmp");
        if tmp_path.try_exists()? {
            std::fs::remove_dir_all(&tmp_path)?;
        }
        std::fs::create_dir_all(&tmp_path)?;

        let (sender, mut receiver) = mpsc::channel::<(LogFile, PathBuf)>(8);

        tracing::debug!("making snapshot merger");

        let mut merger =
            SnapshotMerger::new(db_path, log_id, scripted_backup.clone(), namespace.clone())?;
        let db_path = db_path.to_path_buf();

        tracing::debug!("gathering snapshots");

        // We gather pending snapshots here, so new snapshots don't interfere.
        let pending = pending_snapshots_list(&compact_queue_dir)?;
        // FIXME(marin): we somehow need to make this code more robust. How to deal with a
        // compaction error?
        tokio::task::spawn(async move {
            // process pending snapshots if any.
            for (to_compact_file, to_compact_path) in pending {
                if let Err(e) = compact(
                    &db_path,
                    to_compact_file,
                    log_id,
                    &mut merger,
                    &to_compact_path,
                    scripted_backup.clone(),
                    namespace.clone(),
                )
                .await
                {
                    tracing::error!("fatal error while compacting pending logs: {e}");
                    return;
                }
            }

            while let Some((to_compact_file, to_compact_path)) = receiver.recv().await {
                if let Err(e) = compact(
                    &db_path,
                    to_compact_file,
                    log_id,
                    &mut merger,
                    &to_compact_path,
                    scripted_backup.clone(),
                    namespace.clone(),
                )
                .await
                {
                    tracing::error!("fatal compactor error: {e}");
                    break;
                }
            }
        });

        tracing::debug!("completed log compactor creation");

        Ok(Self { sender })
    }

    /// Sends a compaction task to the background compaction thread. Blocks if a compaction task is
    /// already ongoing.
    pub fn compact(&self, file: LogFile, path: PathBuf) -> anyhow::Result<()> {
        self.sender
            .blocking_send((file, path))
            .context("failed to compact log: log compactor thread exited")?;

        Ok(())
    }
}

struct SnapshotMerger {
    /// Sending part of a channel of (snapshot_name, snapshot_frame_count, db_page_count) to the merger thread
    sender: mpsc::Sender<(String, u64, u32)>,
    handle: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}

impl SnapshotMerger {
    fn new(
        db_path: &Path,
        log_id: Uuid,
        scripted_backup: Option<ScriptBackupManager>,
        namespace: NamespaceName,
    ) -> anyhow::Result<Self> {
        let (sender, receiver) = mpsc::channel(1);

        let db_path = db_path.to_path_buf();
        let handle = tokio::task::spawn(async move {
            Self::run_snapshot_merger_loop(receiver, &db_path, log_id, scripted_backup, namespace)
                .await
        });

        Ok(Self {
            sender,
            handle: Some(handle),
        })
    }

    fn should_compact(snapshots: &[(String, u64)], db_page_count: u32) -> bool {
        let snapshots_size: u64 = snapshots.iter().map(|(_, s)| *s).sum();
        snapshots_size >= SNAPHOT_SPACE_AMPLIFICATION_FACTOR * db_page_count as u64
            || snapshots.len() > MAX_SNAPSHOT_NUMBER
    }

    async fn run_snapshot_merger_loop(
        mut receiver: mpsc::Receiver<(String, u64, u32)>,
        db_path: &Path,
        log_id: Uuid,
        scripted_backup: Option<ScriptBackupManager>,
        namespace: NamespaceName,
    ) -> anyhow::Result<()> {
        let mut snapshots = Self::init_snapshot_info_list(db_path).await?;
        let mut working = false;
        let mut job = ReusableBoxFuture::<anyhow::Result<_>>::new(std::future::pending());
        let db_path: Arc<Path> = db_path.to_path_buf().into();
        loop {
            tokio::select! {
                Some((name, size, db_page_count)) = receiver.recv() => {
                    snapshots.push((name, size));
                    if !working && Self::should_compact(&snapshots, db_page_count) {
                        let snapshots = std::mem::take(&mut snapshots);
                        let db_path = db_path.clone();
                        let handle = tokio::spawn({
                            let scripted_backup = scripted_backup.clone();
                            let namespace = namespace.clone();
                            async move {
                                let compacted_snapshot_info =
                                    Self::merge_snapshots(snapshots, db_path.as_ref(), log_id, scripted_backup, namespace).await?;
                                anyhow::Result::<_, anyhow::Error>::Ok(compacted_snapshot_info)
                            }
                        });
                        job.set(async move { Ok(handle.await?) });
                        working = true;
                    }
                }
                ret = &mut job, if working => {
                    working = false;
                    job.set(std::future::pending());
                    let ret = ret??;
                    // the new merged snapshot is prepended to the snapshot list
                    snapshots.insert(0, ret);
                }
                else => return Ok(())
            }
        }
    }

    /// Reads the snapshot dir and returns the list of snapshots along with their size, sorted in
    /// chronological order.
    ///
    /// TODO: if the process was kill in the midst of merging snapshot, then the compacted snapshot
    /// can exist alongside the snapshots it's supposed to have compacted. This is the place to
    /// perform the cleanup.
    async fn init_snapshot_info_list(db_path: &Path) -> anyhow::Result<Vec<(String, u64)>> {
        let snapshot_dir_path = snapshot_dir_path(db_path);
        if !snapshot_dir_path.exists() {
            return Ok(Vec::new());
        }

        let mut temp = Vec::new();

        let snapshots = snapshot_list(db_path);
        tokio::pin!(snapshots);
        while let Some(snapshot_name) = snapshots.next().await.transpose()? {
            let snapshot_path = snapshot_dir_path.join(&snapshot_name);
            // NOTICE: no encryptor needed for reading unencrypted headers
            let snapshot = SnapshotFile::open(&snapshot_path, None).await?;
            temp.push((
                snapshot_name,
                snapshot.header().frame_count,
                snapshot.header().start_frame_no,
            ))
        }

        temp.sort_by_key(|(_, _, id)| id.get());

        Ok(temp
            .into_iter()
            .map(|(name, count, _)| (name, count.get()))
            .collect())
    }

    async fn merge_snapshots(
        snapshots: Vec<(String, u64)>,
        db_path: &Path,
        log_id: Uuid,
        scripted_backup: Option<ScriptBackupManager>,
        namespace: NamespaceName,
    ) -> anyhow::Result<(String, u64)> {
        let mut builder = SnapshotBuilder::new(db_path, log_id, scripted_backup, namespace).await?;
        let snapshot_dir_path = snapshot_dir_path(db_path);
        let mut size_after = None;
        tracing::debug!("merging {} snashots for {log_id}", snapshots.len());
        for (name, _) in snapshots.iter().rev() {
            // NOTICE: no encryptor passed in order to read frames as is, still encrypted
            let snapshot = SnapshotFile::open(&snapshot_dir_path.join(name), None).await?;
            // The size after the merged snapshot is the size after the first snapshot to be merged
            if size_after.is_none() {
                size_after.replace(snapshot.header().size_after);
            }
            builder
                .append_frames(snapshot.into_stream_mut().map_err(|e| anyhow::anyhow!(e)))
                .await?;
        }

        let (_, start_frame_no, _) = parse_snapshot_name(&snapshots[0].0).unwrap();
        let (_, _, end_frame_no) = parse_snapshot_name(&snapshots.last().unwrap().0).unwrap();

        tracing::debug!(
            "created merged snapshot for {log_id} from frame {start_frame_no} to {end_frame_no}"
        );

        builder.header.start_frame_no = start_frame_no.into();
        builder.header.end_frame_no = end_frame_no.into();
        builder.header.size_after = size_after.unwrap();

        let meta = builder.finish().await?;

        for (name, _) in snapshots.iter() {
            tokio::fs::remove_file(&snapshot_dir_path.join(name)).await?;
        }

        Ok((meta.0, meta.1))
    }

    async fn register_snapshot(
        &mut self,
        snapshot_name: String,
        snapshot_frame_count: u64,
        db_page_count: u32,
    ) -> anyhow::Result<()> {
        if self
            .sender
            .send((snapshot_name, snapshot_frame_count, db_page_count))
            .await
            .is_err()
        {
            if let Some(handle) = self.handle.take() {
                handle.await??;
            }

            anyhow::bail!("failed to register snapshot with log merger: thread exited");
        }

        Ok(())
    }
}

/// Validates descending `frame_no`, updates snapshot header bounds, zeroes the frame's
/// `size_after`, and returns `true` if `page_no` has not yet been written to the snapshot.
fn record_snapshot_frame(
    header: &mut SnapshotFileHeader,
    seen_pages: &mut HashSet<u32>,
    last_seen_frame_no: &mut u64,
    frame_hdr: &mut FrameHeader,
) -> bool {
    let frame_no = frame_hdr.frame_no.get();
    assert!(frame_no < *last_seen_frame_no);
    *last_seen_frame_no = frame_no;

    if frame_no < header.start_frame_no.get() {
        header.start_frame_no = frame_hdr.frame_no;
    }
    if frame_no >= header.end_frame_no.get() {
        header.end_frame_no = frame_hdr.frame_no;
        header.size_after = frame_hdr.size_after;
    }

    // Set all frames as non-commit frames in a snapshot, and let the client decide when to
    // commit. This is ok because the client will stream frames backward until caught up,
    // and then commit.
    frame_hdr.size_after = 0.into();

    if seen_pages.insert(frame_hdr.page_no.get()) {
        header.frame_count = (header.frame_count.get() + 1).into();
        true
    } else {
        false
    }
}

/// An utility to build a snapshots from log frames
struct SnapshotBuilder {
    seen_pages: HashSet<u32>,
    header: SnapshotFileHeader,
    snapshot_file: tokio::io::BufWriter<async_tempfile::TempFile>,
    db_path: PathBuf,
    last_seen_frame_no: u64,
    scripted_backup: Option<ScriptBackupManager>,
    namespace: NamespaceName,
}

fn snapshot_dir_path(db_path: &Path) -> PathBuf {
    db_path.join("snapshots")
}

impl SnapshotBuilder {
    async fn new(
        db_path: &Path,
        log_id: Uuid,
        scripted_backup: Option<ScriptBackupManager>,
        namespace: NamespaceName,
    ) -> anyhow::Result<Self> {
        let snapshot_dir_path = snapshot_dir_path(db_path);
        std::fs::create_dir_all(&snapshot_dir_path)?;
        let mut f = tokio::io::BufWriter::with_capacity(
            256 * 1024,
            async_tempfile::TempFile::new_in(db_path.join("tmp")).await?,
        );
        // reserve header space
        f.write_all(&[0; size_of::<SnapshotFileHeader>()]).await?;

        Ok(Self {
            seen_pages: HashSet::new(),
            header: SnapshotFileHeader {
                log_id: log_id.as_u128().into(),
                start_frame_no: u64::MAX.into(),
                end_frame_no: u64::MIN.into(),
                frame_count: 0.into(),
                size_after: 0.into(),
                _pad: Default::default(),
            },
            snapshot_file: f,
            db_path: db_path.to_path_buf(),
            last_seen_frame_no: u64::MAX,
            scripted_backup,
            namespace,
        })
    }

    /// append frames to the snapshot. Frames must be in decreasing frame_no order.
    async fn append_frames(
        &mut self,
        frames: impl Stream<Item = anyhow::Result<FrameMut>>,
    ) -> anyhow::Result<()> {
        // We iterate on the frames starting from the end of the log and working our way backward. We
        // make sure that only the most recent version of each file is present in the resulting
        // snapshot.
        //
        // The snapshot file contains the most recent version of each page, in descending frame
        // number order. That last part is important for when we read it later on.
        tokio::pin!(frames);
        while let Some(frame) = frames.next().await {
            let mut frame = frame?;
            if record_snapshot_frame(
                &mut self.header,
                &mut self.seen_pages,
                &mut self.last_seen_frame_no,
                frame.header_mut(),
            ) {
                let data = frame.as_bytes();
                self.snapshot_file.write_all(data).await?;
            }
        }

        Ok(())
    }

    /// Persist the snapshot, and returns the name and size is frame on the snapshot.
    async fn finish(mut self) -> anyhow::Result<(String, u64, u32)> {
        self.snapshot_file.flush().await?;
        let mut file = self.snapshot_file.into_inner();
        file.seek(SeekFrom::Start(0)).await?;
        file.write_all(self.header.as_bytes()).await?;
        let snapshot_name = format!(
            "{}-{}-{}.snap",
            Uuid::from_u128(self.header.log_id.get()),
            self.header.start_frame_no,
            self.header.end_frame_no,
        );

        file.sync_all().await?;

        if let Some(manager) = self.scripted_backup {
            manager
                .register(
                    self.namespace,
                    self.header.start_frame_no.into(),
                    self.header.end_frame_no.into(),
                    file.file_path(),
                    Uuid::from_u128(self.header.log_id.get()),
                )
                .await?;
        }
        tokio::fs::rename(
            file.file_path(),
            snapshot_dir_path(&self.db_path).join(&snapshot_name),
        )
        .await?;

        Ok((
            snapshot_name,
            self.header.frame_count.get(),
            self.header.size_after.get(),
        ))
    }
}

const COMPACTION_CHUNK_FRAMES: usize = 256;
const COMPACTION_WRITE_BUF_SIZE: usize = 1024 * 1024;

#[cfg(test)]
static COMPACTION_RUNTIME_BY_LOG_ID: once_cell::sync::Lazy<
    parking_lot::Mutex<std::collections::HashMap<Uuid, tokio::runtime::Id>>,
> = once_cell::sync::Lazy::new(Default::default);

async fn perform_compaction(
    db_path: &Path,
    file_to_compact: LogFile,
    log_id: Uuid,
    namespace: NamespaceName,
    scripted_backup: Option<ScriptBackupManager>,
) -> anyhow::Result<(String, u64, u32)> {
    let header = file_to_compact.header();
    tracing::info!(
        "attempting to compact {} frame from logfile {}, starting at frame no {}",
        header.frame_count,
        Uuid::from_u128(header.log_id.get()),
        header.start_frame_no,
    );

    let snapshot_dir = snapshot_dir_path(db_path);
    tokio::fs::create_dir_all(&snapshot_dir).await?;
    let temp_file = async_tempfile::TempFile::new_in(db_path.join("tmp")).await?;

    // Dispatch on Tokio's general blocking pool (NOT `BLOCKING_RT`) so compaction can always
    // make progress even if `BLOCKING_RT` query workers are blocked in `compactor.compact(...)`.
    let (temp_file, snap_header) = tokio::task::spawn_blocking(
        move || -> anyhow::Result<(async_tempfile::TempFile, SnapshotFileHeader)> {
            #[cfg(test)]
            {
                COMPACTION_RUNTIME_BY_LOG_ID
                    .lock()
                    .insert(log_id, tokio::runtime::Handle::current().id());
            }
            let out_file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(temp_file.file_path())?;
            let mut writer =
                std::io::BufWriter::with_capacity(COMPACTION_WRITE_BUF_SIZE, out_file);
            // reserve header space
            writer.write_all(&[0u8; size_of::<SnapshotFileHeader>()])?;

            let mut snap_header = SnapshotFileHeader {
                log_id: log_id.as_u128().into(),
                start_frame_no: u64::MAX.into(),
                end_frame_no: u64::MIN.into(),
                frame_count: 0.into(),
                size_after: 0.into(),
                _pad: Default::default(),
            };
            let mut seen_pages = HashSet::new();
            let mut last_seen_frame_no = u64::MAX;
            let mut chunk_buf = Vec::new();
            let mut remaining = file_to_compact.header().frame_count.get();

            while remaining > 0 {
                let batch = (remaining as usize).min(COMPACTION_CHUNK_FRAMES);
                let start_idx = remaining - batch as u64;
                file_to_compact.read_not_decrypted_frames_chunk_into(
                    start_idx,
                    batch,
                    &mut chunk_buf,
                )?;

                for frame_bytes in chunk_buf.chunks_exact_mut(LogFile::FRAME_SIZE).rev() {
                    let mut frame_hdr =
                        FrameHeader::read_from(&frame_bytes[..size_of::<FrameHeader>()])
                            .ok_or_else(|| anyhow::anyhow!("invalid frame header in log file"))?;
                    if record_snapshot_frame(
                        &mut snap_header,
                        &mut seen_pages,
                        &mut last_seen_frame_no,
                        &mut frame_hdr,
                    ) {
                        frame_bytes[..size_of::<FrameHeader>()]
                            .copy_from_slice(frame_hdr.as_bytes());
                        writer.write_all(frame_bytes)?;
                    }
                }

                remaining = start_idx;
            }

            writer.flush()?;
            let out_file = writer.into_inner().map_err(|e| e.into_error())?;
            out_file.write_all_at(snap_header.as_bytes(), 0)?;
            out_file.sync_all()?;

            Ok((temp_file, snap_header))
        },
    )
    .await??;

    let snapshot_name = format!(
        "{}-{}-{}.snap",
        Uuid::from_u128(snap_header.log_id.get()),
        snap_header.start_frame_no,
        snap_header.end_frame_no,
    );

    if let Some(manager) = scripted_backup {
        manager
            .register(
                namespace,
                snap_header.start_frame_no.into(),
                snap_header.end_frame_no.into(),
                temp_file.file_path(),
                Uuid::from_u128(snap_header.log_id.get()),
            )
            .await?;
    }

    tokio::fs::rename(temp_file.file_path(), snapshot_dir.join(&snapshot_name)).await?;

    Ok((
        snapshot_name,
        snap_header.frame_count.get(),
        snap_header.size_after.get(),
    ))
}

#[cfg(test)]
mod test {
    use std::fs::read;
    use std::time::Duration;

    use bytes::Bytes;
    use libsql_replication::frame::Frame;
    use tempfile::tempdir;
    use zerocopy::FromBytes;

    use crate::replication::primary::logger::WalPage;
    use crate::replication::snapshot::SnapshotFile;
    use crate::LIBSQL_PAGE_SIZE;

    use super::*;

    async fn dir_is_empty(p: &Path) -> bool {
        // there is nothing left in the to_compact directory
        if p.try_exists().unwrap() {
            let mut dir = tokio::fs::read_dir(p).await.unwrap();
            let mut count = 0;
            while let Some(entry) = dir.next_entry().await.unwrap() {
                if entry.file_type().await.unwrap().is_file() {
                    count += 1;
                }
            }

            count == 0
        } else {
            true
        }
    }

    /// On startup, there may be uncompacted log leftover in the `to_compact` directory.
    /// These should be processed before any other logs.
    #[tokio::test]
    async fn process_pending_logs_on_startup() {
        let tmp = tempdir().unwrap();
        let log_id = Uuid::now_v7();
        let to_compact_path = tmp.path().join("to_compact");
        tokio::fs::create_dir_all(&to_compact_path).await.unwrap();
        let mut current_fno = 0;
        let mut make_logfile = {
            let to_compact_path = to_compact_path.clone();
            move || {
                let logfile_path = to_compact_path.join(Uuid::new_v4().to_string());
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .read(true)
                    .open(&logfile_path)
                    .unwrap();
                let mut logfile = LogFile::new(file, u64::MAX, None, None).unwrap();
                let header = LogFileHeader {
                    log_id: log_id.as_u128().into(),
                    start_frame_no: current_fno.into(),
                    ..*logfile.header()
                };

                logfile.header = header;
                logfile.write_header().unwrap();

                logfile
                    .push_page(&WalPage {
                        page_no: 0,
                        size_after: 1,
                        data: Bytes::from_static(&[0; LIBSQL_PAGE_SIZE as _]),
                    })
                    .unwrap();
                logfile.commit().unwrap();
                current_fno =
                    logfile.header().start_frame_no.get() + logfile.header().frame_count.get();
                (logfile, logfile_path)
            }
        };
        // write a couple of pages to the pending compact list.
        for _ in 0..3 {
            make_logfile();
        }

        // nothing has been compacted yet
        assert!(!tmp.path().join("snapshots").exists());

        // we make a last logfile that we'll send through to the compactor. This one should be
        // processed after the pending one. We can't guarantee that it will be received _before_ we
        // start processing pending logs, but a correct implementation should always processs the
        // log _after_ the pending logs have been processed. A failure to do so will trigger
        // assertions in the merger code.
        let compactor = LogCompactor::new(tmp.path(), log_id, None, "test".into()).unwrap();
        let compactor_clone = compactor.clone();
        tokio::task::spawn_blocking(move || {
            let (logfile, logfile_path) = make_logfile();
            compactor_clone.compact(logfile, logfile_path).unwrap();
        })
        .await
        .unwrap();

        // wait a bit for snapshot to be compated
        tokio::time::sleep(Duration::from_millis(1500)).await;

        // no error occured: the loop is still running.
        assert!(!compactor.sender.is_closed());
        assert!(tmp.path().join("snapshots").exists());
        let mut dir = tokio::fs::read_dir(tmp.path().join("snapshots"))
            .await
            .unwrap();
        let mut start_idx = u64::MAX;
        let mut end_idx = u64::MIN;
        while let Some(entry) = dir.next_entry().await.unwrap() {
            if entry.file_type().await.unwrap().is_file() {
                let (_, start, end) =
                    parse_snapshot_name(entry.file_name().to_str().unwrap()).unwrap();
                start_idx = start_idx.min(start);
                end_idx = end_idx.max(end);
            }
        }

        // assert that all indexes are covered
        assert_eq!((start_idx, end_idx), (0, 3));
        assert!(dir_is_empty(&to_compact_path).await);
    }

    /// Simulate an empty pending snapshot left by the logger if the logswapping operation was
    /// interupted after the new log was created, but before it was swapped with the old log.
    #[tokio::test]
    async fn empty_pending_log_is_ignored() {
        let tmp = tempdir().unwrap();
        let to_compact_path = tmp.path().join("to_compact");
        tokio::fs::create_dir_all(&to_compact_path).await.unwrap();
        let logfile_path = to_compact_path.join(Uuid::new_v4().to_string());
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(&logfile_path)
            .unwrap();
        let mut logfile = LogFile::new(file, u64::MAX, None, None).unwrap();
        logfile.write_header().unwrap();

        let _compactor =
            LogCompactor::new(tmp.path(), Uuid::new_v4(), None, "test".into()).unwrap();
        tokio::time::sleep(Duration::from_millis(1000)).await;

        // emtpy snapshot was discarded
        assert!(dir_is_empty(&tmp.path().join("to_compact")).await);
        assert!(dir_is_empty(&tmp.path().join("snapshots")).await);
    }

    /// In this test, we send a bunch of snapshot to the compactor, and see if it handles it
    /// correctly.
    ///
    /// This test is similar to process_pending_logs_on_startup, except that all the logs are sent
    /// over the compactor channel.
    #[tokio::test]
    async fn compact_many() {
        let tmp = tempdir().unwrap();
        let log_id = Uuid::now_v7();
        let to_compact_path = tmp.path().join("to_compact");
        tokio::fs::create_dir_all(&to_compact_path).await.unwrap();
        let mut current_fno = 0;
        let mut make_logfile = {
            let to_compact_path = to_compact_path.clone();
            move || {
                let logfile_path = to_compact_path.join(Uuid::new_v4().to_string());
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .read(true)
                    .open(&logfile_path)
                    .unwrap();
                let mut logfile = LogFile::new(file, u64::MAX, None, None).unwrap();
                let header = LogFileHeader {
                    log_id: log_id.as_u128().into(),
                    start_frame_no: current_fno.into(),
                    ..*logfile.header()
                };

                logfile.header = header;
                logfile.write_header().unwrap();

                logfile
                    .push_page(&WalPage {
                        page_no: 0,
                        size_after: 1,
                        data: Bytes::from_static(&[0; LIBSQL_PAGE_SIZE as _]),
                    })
                    .unwrap();
                logfile.commit().unwrap();
                current_fno =
                    logfile.header().start_frame_no.get() + logfile.header().frame_count.get();
                (logfile, logfile_path)
            }
        };

        // nothing has been compacted yet
        assert!(!tmp.path().join("snapshots").exists());

        // we make a last logfile that we'll send through to the compactor. This one should be
        // processed after the pending one. We can't guarantee that it will be received _before_ we
        // start processing pending logs, but a correct implementation should always processs the
        // log _after_ the pending logs have been processed. A failure to do so will trigger
        // assertions in the merger code.
        let compactor = LogCompactor::new(tmp.path(), log_id, None, "test".into()).unwrap();
        let compactor_clone = compactor.clone();
        tokio::task::spawn_blocking(move || {
            for _ in 0..10 {
                let (logfile, logfile_path) = make_logfile();
                compactor_clone.compact(logfile, logfile_path).unwrap();
            }
        })
        .await
        .unwrap();

        // no error occured: the loop is still running.
        assert!(!compactor.sender.is_closed());
        assert!(tmp.path().join("snapshots").exists());
        let mut start_idx = u64::MAX;
        let mut end_idx = u64::MIN;
        while end_idx != 9 {
            let mut dir = tokio::fs::read_dir(tmp.path().join("snapshots"))
                .await
                .unwrap();
            while let Some(entry) = dir.next_entry().await.unwrap() {
                if entry.file_type().await.unwrap().is_file() {
                    let name = entry.file_name();
                    let name = name.to_str().unwrap();
                    let (_, start, end) = parse_snapshot_name(name).unwrap();
                    start_idx = start_idx.min(start);
                    end_idx = end_idx.max(end);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // assert that all indexes are covered
        assert_eq!(start_idx, 0);

        while !dir_is_empty(&to_compact_path).await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    #[tokio::test]
    async fn compact_file_create_snapshot() {
        let temp = tempfile::NamedTempFile::new().unwrap();
        let mut log_file =
            LogFile::new(temp.as_file().try_clone().unwrap(), 0, None, None).unwrap();
        let log_id = Uuid::new_v4();
        log_file.header.log_id = log_id.as_u128().into();
        log_file.write_header().unwrap();

        // add 50 pages, each one in two versions
        for _ in 0..2 {
            for i in 0..25 {
                let data = std::iter::repeat(0).take(4096).collect::<Bytes>();
                let page = WalPage {
                    page_no: i,
                    size_after: i + 1,
                    data,
                };
                log_file.push_page(&page).unwrap();
            }
        }

        log_file.commit().unwrap();

        let dump_dir = tempdir().unwrap();
        let compactor = LogCompactor::new(dump_dir.path(), log_id, None, "test".into()).unwrap();
        tokio::task::spawn_blocking({
            let compactor = compactor.clone();
            move || {
                compactor
                    .compact(log_file, temp.path().to_path_buf())
                    .unwrap()
            }
        })
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_secs(1)).await;

        let snapshot_path =
            snapshot_dir_path(dump_dir.path()).join(format!("{}-{}-{}.snap", log_id, 0, 49));
        let snapshot = read(&snapshot_path).unwrap();
        let header = SnapshotFileHeader::read_from_prefix(
            &snapshot[..std::mem::size_of::<SnapshotFileHeader>()],
        )
        .unwrap();

        assert_eq!(header.start_frame_no.get(), 0);
        assert_eq!(header.end_frame_no.get(), 49);
        assert_eq!(header.frame_count.get(), 25);
        assert_eq!(header.log_id.get(), log_id.as_u128());
        assert_eq!(header.size_after.get(), 25);

        let mut seen_frames = HashSet::new();
        let mut seen_page_no = HashSet::new();
        let data = &snapshot[std::mem::size_of::<SnapshotFileHeader>()..];
        data.chunks(LogFile::FRAME_SIZE).for_each(|f| {
            let frame = Frame::try_from(f).unwrap();
            assert!(!seen_frames.contains(&frame.header().frame_no));
            assert!(!seen_page_no.contains(&frame.header().page_no));
            seen_page_no.insert(frame.header().page_no);
            seen_frames.insert(frame.header().frame_no);
            assert!(frame.header().frame_no.get() >= 25);
        });

        assert_eq!(seen_frames.len(), 25);
        assert_eq!(seen_page_no.len(), 25);

        let snapshot_file = SnapshotFile::open(&snapshot_path, None).await.unwrap();

        let frames = snapshot_file.into_stream_mut_from(0);
        tokio::pin!(frames);
        let mut expected_frame_no = 49;
        while let Some(frame) = frames.next().await {
            let frame = frame.unwrap();
            assert_eq!(frame.header().frame_no.get(), expected_frame_no);
            expected_frame_no -= 1;
        }

        assert_eq!(expected_frame_no, 24);
    }

    #[tokio::test]
    async fn perform_compaction_multi_chunk_matches_snapshot_builder_unencrypted_and_encrypted() {
        use libsql_replication::frame::FrameBorrowed;
        use libsql_sys::{Cipher, EncryptionConfig};
        use zerocopy::FromZeroes;

        for encrypted in [false, true] {
            let encryptor = if encrypted {
                Some(FrameEncryptor::new(EncryptionConfig::new(
                    Cipher::Aes256Cbc,
                    Bytes::from_static(b"0123456789abcdef0123456789abcdef"),
                )))
            } else {
                None
            };

            let log_id = Uuid::new_v4();
            let log_dir = tempdir().unwrap();
            let log_path = log_dir.path().join("wallog");
            // 300 unique pages (> COMPACTION_CHUNK_FRAMES = 256 and > 1 MiB BufWriter capacity)
            // written across 650 frames (3 input chunks) so emitted newest versions span multiple
            // input chunks AND overflow the 1 MiB snapshot write buffer.
            let unique_pages: u32 = 300;
            let total_frames: u32 = 650;

            // Populate log with distinct payloads per frame so we can verify the newest version wins.
            {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .open(&log_path)
                    .unwrap();
                let mut log_file = LogFile::new(file, u64::MAX, None, encryptor.clone()).unwrap();
                log_file.header.log_id = log_id.as_u128().into();
                log_file.write_header().unwrap();

                for f in 0..total_frames {
                    let page_no = (f % unique_pages) + 1;
                    let version = (f / unique_pages) as u8;
                    let mut payload = vec![version; LIBSQL_PAGE_SIZE as usize];
                    payload[0..4].copy_from_slice(&f.to_le_bytes());
                    log_file
                        .push_page(&WalPage {
                            page_no,
                            size_after: if f + 1 == total_frames { unique_pages } else { 0 },
                            data: Bytes::from(payload),
                        })
                        .unwrap();
                }
                log_file.commit().unwrap();
            }

            // 1) Compact using the optimized chunked `perform_compaction`.
            let out_compact = tempdir().unwrap();
            std::fs::create_dir_all(out_compact.path().join("tmp")).unwrap();
            let file_a = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&log_path)
                .unwrap();
            let log_a = LogFile::new(file_a, u64::MAX, None, encryptor.clone()).unwrap();
            let (name_a, count_a, size_after_a) =
                perform_compaction(out_compact.path(), log_a, log_id, "test".into(), None)
                    .await
                    .unwrap();
            assert_eq!(count_a, unique_pages as u64);
            assert_eq!(size_after_a, unique_pages);

            // 2) Build reference snapshot using `SnapshotBuilder` over raw undecrypted frames in reverse.
            let out_builder = tempdir().unwrap();
            std::fs::create_dir_all(out_builder.path().join("tmp")).unwrap();
            let file_b = std::fs::OpenOptions::new()
                .read(true)
                .open(&log_path)
                .unwrap();
            let mut raw_frames = Vec::with_capacity(total_frames as usize);
            let header_len = std::mem::size_of::<LogFileHeader>() as u64;
            for idx in (0..total_frames as u64).rev() {
                let mut fb = FrameBorrowed::new_zeroed();
                file_b
                    .read_exact_at(fb.as_bytes_mut(), header_len + idx * LogFile::FRAME_SIZE as u64)
                    .unwrap();
                raw_frames.push(Ok(FrameMut::from(fb)));
            }
            let mut builder = SnapshotBuilder::new(out_builder.path(), log_id, None, "test".into())
                .await
                .unwrap();
            builder
                .append_frames(futures::stream::iter(raw_frames))
                .await
                .unwrap();
            let (name_b, count_b, size_after_b) = builder.finish().await.unwrap();

            assert_eq!(name_a, name_b);
            assert_eq!(count_a, count_b);
            assert_eq!(size_after_a, size_after_b);

            let bytes_a = read(snapshot_dir_path(out_compact.path()).join(&name_a)).unwrap();
            let bytes_b = read(snapshot_dir_path(out_builder.path()).join(&name_b)).unwrap();
            assert_eq!(
                bytes_a, bytes_b,
                "chunked perform_compaction output must match SnapshotBuilder byte for byte (encrypted={encrypted})"
            );

            // Verify header fields and stream back via buffered SnapshotFile::into_stream_mut.
            let snap_path = snapshot_dir_path(out_compact.path()).join(&name_a);
            let snap = SnapshotFile::open(&snap_path, encryptor.clone()).await.unwrap();
            assert_eq!(snap.header().start_frame_no.get(), 0);
            assert_eq!(snap.header().end_frame_no.get(), (total_frames - 1) as u64);
            assert_eq!(snap.header().frame_count.get(), unique_pages as u64);
            assert_eq!(snap.header().size_after.get(), unique_pages);

            let mut stream = std::pin::pin!(snap.into_stream_mut());
            let mut expected_fno = (total_frames - 1) as u64;
            let mut streamed = 0u32;
            while let Some(frame) = stream.next().await {
                let frame = frame.unwrap();
                assert_eq!(frame.header().frame_no.get(), expected_fno);
                assert_eq!(frame.header().size_after.get(), 0);
                // Newest version of every page came from the final `unique_pages` frames.
                let expected_page_no = ((expected_fno as u32) % unique_pages) + 1;
                let expected_version = ((expected_fno as u32) / unique_pages) as u8;
                assert_eq!(frame.header().page_no.get(), expected_page_no);
                assert_eq!(&frame.page()[0..4], &(expected_fno as u32).to_le_bytes());
                assert_eq!(frame.page()[4], expected_version);
                expected_fno = expected_fno.saturating_sub(1);
                streamed += 1;
            }
            assert_eq!(streamed, unique_pages);
        }
    }

    #[test]
    fn compaction_drains_full_queue_off_blocking_rt() {
        // Run the compactor on a dedicated 1-blocking-thread runtime and saturate a separate
        // 1-blocking-thread producer runtime with > channel capacity (8) queued logs, verifying
        // both queue drainage and that compaction executes on the compactor runtime (never BLOCKING_RT).
        let compactor_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let producer_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        let compactor_rt_id = compactor_rt.handle().id();
        let blocking_rt_id = crate::BLOCKING_RT.handle().id();
        assert_ne!(compactor_rt_id, blocking_rt_id);

        let tmp = tempdir().unwrap();
        let log_id = Uuid::now_v7();
        let to_compact_path = tmp.path().join("to_compact");
        std::fs::create_dir_all(&to_compact_path).unwrap();

        let compactor = compactor_rt.block_on(async {
            LogCompactor::new(tmp.path(), log_id, None, "test".into()).unwrap()
        });

        // Queue 16 logs (> mpsc channel capacity 8) from the single blocking worker of producer_rt.
        let total_logs = 16u64;
        let to_compact_clone = to_compact_path.clone();
        let compactor_clone = compactor.clone();
        let producer = producer_rt.spawn_blocking(move || {
            for fno in 0..total_logs {
                let logfile_path = to_compact_clone.join(Uuid::new_v4().to_string());
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .read(true)
                    .open(&logfile_path)
                    .unwrap();
                let mut logfile = LogFile::new(file, u64::MAX, None, None).unwrap();
                logfile.header = LogFileHeader {
                    log_id: log_id.as_u128().into(),
                    start_frame_no: fno.into(),
                    ..*logfile.header()
                };
                logfile.write_header().unwrap();
                logfile
                    .push_page(&WalPage {
                        page_no: 1,
                        size_after: 1,
                        data: Bytes::from_static(&[0x11; LIBSQL_PAGE_SIZE as usize]),
                    })
                    .unwrap();
                logfile.commit().unwrap();
                compactor_clone.compact(logfile, logfile_path).unwrap();
            }
        });

        compactor_rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(15), producer)
                .await
                .expect("compaction producer timed out")
                .unwrap();

            tokio::time::timeout(Duration::from_secs(15), async {
                while !dir_is_empty(&to_compact_path).await {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("timed out waiting for queued compactions to drain");
        });

        let observed_id = COMPACTION_RUNTIME_BY_LOG_ID
            .lock()
            .remove(&log_id)
            .expect("compaction should have executed for this log_id");
        assert_eq!(
            observed_id, compactor_rt_id,
            "perform_compaction must run on the caller Tokio runtime, not BLOCKING_RT"
        );
        assert_ne!(observed_id, blocking_rt_id);
    }
}
