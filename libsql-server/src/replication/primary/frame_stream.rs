use std::collections::VecDeque;
use std::sync::Arc;
use std::task::{ready, Poll};
use std::{pin::Pin, task::Context};

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::{FutureExt, Stream};
use libsql_replication::frame::{Frame, FrameNo};

use crate::replication::{LogReadError, ReplicationLogger};
use crate::stats::Stats;
use crate::BLOCKING_RT;

/// Maximum number of frames fetched per blocking batch read (~264 KiB).
/// Kept independent from `max_frames` (which is a soft transaction-boundary cap).
const FRAME_STREAM_BATCH_SIZE: usize = 64;

/// Streams frames from the replication log starting at `current_frame_no`.
/// Only stops if the current frame is not in the log anymore.
pub struct FrameStream {
    pub(crate) current_frame_no: FrameNo,
    pub(crate) max_available_frame_no: Option<FrameNo>,
    logger: Arc<ReplicationLogger>,
    state: FrameStreamState,
    wait_for_more: bool,
    // number of frames produced in this stream
    produced_frames: usize,
    // max number of frames to produce before ending the stream
    max_frames: Option<usize>,
    /// a future that resolves when the logger was closed.
    logger_closed_fut: BoxFuture<'static, ()>,
    /// whether a stream is in-between transactions (last frame ended a transaction)
    transaction_boundary: bool,
    stats: Option<Arc<Stats>>,
    /// valid frames prefetched from the latest batch read
    buffered: VecDeque<Frame>,
    /// trailing error encountered after valid frames in the latest batch read
    pending_error: Option<LogReadError>,
}

impl FrameStream {
    pub fn new(
        logger: Arc<ReplicationLogger>,
        current_frameno: FrameNo,
        wait_for_more: bool,
        max_frames: Option<usize>,
        stats: Option<Arc<Stats>>,
    ) -> crate::Result<Self> {
        let max_available_frame_no = *logger.new_frame_notifier.subscribe().borrow();
        let mut sub = logger.closed_signal.subscribe();
        let logger_closed_fut = Box::pin(async move {
            let _ = sub.wait_for(|x| *x).await;
        });

        Ok(Self {
            current_frame_no: current_frameno,
            max_available_frame_no,
            logger,
            state: FrameStreamState::Init,
            wait_for_more,
            produced_frames: 0,
            max_frames,
            logger_closed_fut,
            transaction_boundary: false,
            stats,
            buffered: VecDeque::new(),
            pending_error: None,
        })
    }

    fn should_close_at_soft_limit(&self) -> bool {
        if let Some(max_frames) = self.max_frames {
            if self.produced_frames >= max_frames {
                tracing::trace!(
                    "Max number of frames reached ({} >= {max_frames})",
                    self.produced_frames
                );
                if self.transaction_boundary {
                    tracing::debug!("Closing stream");
                    return true;
                }
            }
        }
        false
    }

    fn transition_state_next_batch(&mut self) {
        if matches!(self.state, FrameStreamState::Closed) {
            return;
        }
        if self.should_close_at_soft_limit() {
            self.buffered.clear();
            self.pending_error = None;
            self.state = FrameStreamState::Closed;
            return;
        }

        if !self.buffered.is_empty() || self.pending_error.is_some() {
            self.state = FrameStreamState::Init;
            return;
        }

        let next_frameno = self.current_frame_no;
        let logger = self.logger.clone();
        let fut = async move {
            let res = BLOCKING_RT
                .spawn_blocking(move || {
                    logger.get_frames_batch(next_frameno, FRAME_STREAM_BATCH_SIZE)
                })
                .await;
            match res {
                Ok(Ok(batch)) => Ok(batch),
                Ok(Err(e)) => Err(e),
                Err(e) => Err(LogReadError::Error(e.into())),
            }
        };

        self.state = FrameStreamState::WaitingFrames(Box::pin(fut));
    }

    fn yield_frame(&mut self, frame: Frame) -> (Frame, Option<DateTime<Utc>>) {
        self.current_frame_no += 1;
        self.produced_frames += 1;
        self.transaction_boundary = frame.header().size_after.get() != 0;
        tracing::trace!("sending frame_no {}", frame.header().frame_no);
        let timestamp = if frame.is_commit() {
            self.logger
                .commit_timestamp_cache
                .get(&frame.header().frame_no.get())
        } else {
            None
        };

        if let Some(stats) = &self.stats {
            stats.inc_embedded_replica_frames_replicated();
        }

        if self.should_close_at_soft_limit() {
            self.buffered.clear();
            self.pending_error = None;
            self.state = FrameStreamState::Closed;
        }

        (frame, timestamp)
    }
}

enum FrameStreamState {
    Init,
    /// waiting for new frames to replicate
    WaitingFrameNo(BoxFuture<'static, anyhow::Result<Option<FrameNo>>>),
    WaitingFrames(BoxFuture<'static, Result<(Vec<Frame>, Option<LogReadError>), LogReadError>>),
    Closed,
}

impl Stream for FrameStream {
    type Item = Result<(Frame, Option<DateTime<Utc>>), LogReadError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if matches!(self.state, FrameStreamState::Closed) {
            return Poll::Ready(None);
        }

        if self.logger_closed_fut.poll_unpin(cx).is_ready() {
            self.buffered.clear();
            self.pending_error = None;
            self.state = FrameStreamState::Closed;
            return Poll::Ready(Some(Err(LogReadError::Error(anyhow::anyhow!(
                "logger closed"
            )))));
        }

        match self.state {
            FrameStreamState::Init => {
                if self.should_close_at_soft_limit() {
                    self.buffered.clear();
                    self.pending_error = None;
                    self.state = FrameStreamState::Closed;
                    return Poll::Ready(None);
                }
                if let Some(frame) = self.buffered.pop_front() {
                    let item = self.yield_frame(frame);
                    return Poll::Ready(Some(Ok(item)));
                }
                if let Some(err) = self.pending_error.take() {
                    self.state = FrameStreamState::Closed;
                    return Poll::Ready(Some(Err(err)));
                }
                self.transition_state_next_batch();
                self.poll_next(cx)
            }
            FrameStreamState::WaitingFrameNo(ref mut fut) => {
                self.max_available_frame_no = match ready!(fut.as_mut().poll(cx)) {
                    Ok(frame_no) => frame_no,
                    Err(e) => {
                        self.state = FrameStreamState::Closed;
                        return Poll::Ready(Some(Err(LogReadError::Error(e))));
                    }
                };
                self.transition_state_next_batch();
                self.poll_next(cx)
            }
            FrameStreamState::WaitingFrames(ref mut fut) => match ready!(fut.as_mut().poll(cx)) {
                Ok((frames, trailing_err)) => {
                    self.buffered.extend(frames);
                    self.pending_error = trailing_err;
                    self.state = FrameStreamState::Init;
                    self.poll_next(cx)
                }

                Err(LogReadError::Ahead) => {
                    // If we don't wait to wait for more then lets end this stream
                    // without subscribing for more frames
                    if !self.wait_for_more {
                        self.state = FrameStreamState::Closed;
                        return Poll::Ready(None);
                    }

                    let mut notifier = self.logger.new_frame_notifier.subscribe();
                    let max_available_frame_no = *notifier.borrow();
                    // check in case value has already changed, otherwise we'll be notified later
                    if max_available_frame_no > self.max_available_frame_no {
                        self.max_available_frame_no = max_available_frame_no;
                        self.transition_state_next_batch();
                        self.poll_next(cx)
                    } else {
                        let fut = async move {
                            notifier.changed().await?;
                            Ok(*notifier.borrow())
                        };
                        self.state = FrameStreamState::WaitingFrameNo(Box::pin(fut));
                        self.poll_next(cx)
                    }
                }
                Err(e) => {
                    self.state = FrameStreamState::Closed;
                    Poll::Ready(Some(Err(e)))
                }
            },
            FrameStreamState::Closed => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::StreamExt;

    use super::*;
    use crate::replication::primary::logger::WalPage;
    use crate::{DEFAULT_AUTO_CHECKPOINT, LIBSQL_PAGE_SIZE};

    #[tokio::test]
    async fn frame_stream_respects_soft_max_frames_at_tx_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let logger = Arc::new(
            ReplicationLogger::open(
                dir.path(),
                1024 * 1024,
                None,
                false,
                DEFAULT_AUTO_CHECKPOINT,
                None,
                "test".into(),
                None,
            )
            .unwrap(),
        );

        // Write 3 transactions of 10 frames each (30 total, all within a single 64-frame batch).
        for tx in 0..3u32 {
            let pages: Vec<WalPage> = (0..10u32)
                .map(|i| WalPage {
                    page_no: i + 1,
                    size_after: if i == 9 { 10 } else { 0 },
                    data: Bytes::from(vec![(tx * 10 + i) as u8; LIBSQL_PAGE_SIZE as usize]),
                })
                .collect();
            logger.write_pages(&pages).unwrap();
            let fno = logger.commit().unwrap();
            logger.new_frame_notifier.send_replace(fno);
        }

        // max_frames = 5 falls mid-transaction, so the stream must deliver the complete
        // 10-frame transaction and then close cleanly even though 20 more frames were prefetched.
        let mut stream = FrameStream::new(logger.clone(), 0, false, Some(5), None).unwrap();
        let mut received = Vec::new();
        while let Some(item) = stream.next().await {
            received.push(item.unwrap().0);
        }
        assert_eq!(received.len(), 10);
        assert_eq!(received.last().unwrap().header().frame_no.get(), 9);
        assert_eq!(received.last().unwrap().header().size_after.get(), 10);
    }

    #[tokio::test]
    async fn frame_stream_delivers_valid_prefix_before_mid_batch_read_error() {
        let dir = tempfile::tempdir().unwrap();
        let logger = Arc::new(
            ReplicationLogger::open(
                dir.path(),
                1024 * 1024,
                None,
                false,
                DEFAULT_AUTO_CHECKPOINT,
                None,
                "test".into(),
                None,
            )
            .unwrap(),
        );

        // Commit 5 valid frames in one commit.
        let pages: Vec<WalPage> = (0..5u32)
            .map(|i| WalPage {
                page_no: i + 1,
                size_after: if i == 4 { 5 } else { 0 },
                data: Bytes::from(vec![(i + 1) as u8; LIBSQL_PAGE_SIZE as usize]),
            })
            .collect();
        logger.write_pages(&pages).unwrap();
        let fno = logger.commit().unwrap();
        logger.new_frame_notifier.send_replace(fno);

        // Truncate wallog midway through frame 3 so frames 0..=2 are valid and frame 3 hits EOF.
        {
            let wallog = std::fs::OpenOptions::new()
                .write(true)
                .open(dir.path().join("wallog"))
                .unwrap();
            let header_len =
                std::mem::size_of::<crate::replication::primary::logger::LogFileHeader>() as u64;
            let frame_size = crate::replication::primary::logger::LogFile::FRAME_SIZE as u64;
            wallog.set_len(header_len + 3 * frame_size + 128).unwrap();
        }

        let mut stream = FrameStream::new(logger.clone(), 0, false, None, None).unwrap();
        // Frames 0, 1, 2 must all be delivered in order BEFORE the read error on frame 3.
        for expected in 0..3u64 {
            let f = stream.next().await.unwrap().unwrap().0;
            assert_eq!(f.header().frame_no.get(), expected);
        }
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(err, LogReadError::Error(_)));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn frame_stream_stops_immediately_when_logger_closed() {
        let dir = tempfile::tempdir().unwrap();
        let logger = Arc::new(
            ReplicationLogger::open(
                dir.path(),
                1024 * 1024,
                None,
                false,
                DEFAULT_AUTO_CHECKPOINT,
                None,
                "test".into(),
                None,
            )
            .unwrap(),
        );
        let pages: Vec<WalPage> = (0..10u32)
            .map(|i| WalPage {
                page_no: i + 1,
                size_after: if i == 9 { 10 } else { 0 },
                data: Bytes::from(vec![i as u8; LIBSQL_PAGE_SIZE as usize]),
            })
            .collect();
        logger.write_pages(&pages).unwrap();
        let fno = logger.commit().unwrap();
        logger.new_frame_notifier.send_replace(fno);

        let mut stream = FrameStream::new(logger.clone(), 0, false, None, None).unwrap();
        // Pull frame 0 (fills batch buffer with frames 1..=9).
        assert_eq!(stream.next().await.unwrap().unwrap().0.header().frame_no.get(), 0);
        // Close logger while buffered frames remain; next poll must immediately return error,
        // drop buffered frames, and subsequent polls must terminate cleanly without panicking.
        logger.closed_signal.send_replace(true);
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(err.to_string().contains("logger closed"));
        assert!(stream.buffered.is_empty());
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn frame_stream_compaction_midstream_drains_buffered_then_snapshot_required() {
        let dir = tempfile::tempdir().unwrap();
        let logger = Arc::new(
            ReplicationLogger::open(
                dir.path(),
                0, // allow immediate compaction on maybe_compact()
                None,
                false,
                DEFAULT_AUTO_CHECKPOINT,
                None,
                "test".into(),
                None,
            )
            .unwrap(),
        );
        // Commit 100 frames (> FRAME_STREAM_BATCH_SIZE = 64) so first batch buffers frames 0..64.
        let pages: Vec<WalPage> = (0..100u32)
            .map(|i| WalPage {
                page_no: (i % 50) + 1,
                size_after: if i == 99 { 50 } else { 0 },
                data: Bytes::from(vec![(i & 0xff) as u8; LIBSQL_PAGE_SIZE as usize]),
            })
            .collect();
        logger.write_pages(&pages).unwrap();
        let fno = logger.commit().unwrap();
        logger.new_frame_notifier.send_replace(fno);

        let mut stream = FrameStream::new(logger.clone(), 0, false, None, None).unwrap();
        // Read frame 0 (buffers frames 1..64).
        assert_eq!(stream.next().await.unwrap().unwrap().0.header().frame_no.get(), 0);
        // Compact log while frames 1..64 are buffered.
        let logger_compact = logger.clone();
        assert!(tokio::task::spawn_blocking(move || logger_compact.maybe_compact())
            .await
            .unwrap()
            .unwrap());

        // Already-buffered committed frames 1..64 drain in order.
        for expected in 1..FRAME_STREAM_BATCH_SIZE as u64 {
            let f = stream.next().await.unwrap().unwrap().0;
            assert_eq!(f.header().frame_no.get(), expected);
        }
        // Next unbuffered frame (64) must return SnapshotRequired.
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(err, LogReadError::SnapshotRequired));
    }
}
