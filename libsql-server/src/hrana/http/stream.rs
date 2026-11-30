use anyhow::{anyhow, Context, Result};
use base64::prelude::{Engine as _, BASE64_STANDARD_NO_PAD};
use hmac::Mac as _;
use priority_queue::PriorityQueue;
use std::cmp::Reverse;
use std::collections::{HashMap, VecDeque};
use std::future::Future as _;
use std::pin::Pin;
use std::sync::Arc;
use std::{future, mem, task};
use tokio::time::{Duration, Instant};

use crate::connection::MakeConnection;
use crate::database::Connection;
use crate::metrics::STREAM_HANDLES_COUNT;

use super::super::ProtocolError;
use super::Server;

/// Mutable state related to streams, owned by [`Server`] and protected with a mutex.
pub struct ServerStreamState {
    /// Map from stream ids to stream handles. The stream ids are random integers.
    handles: HashMap<u64, Handle>,
    /// Queue of streams ordered by the instant when they should expire. All these stream ids
    /// should refer to handles in the [`Handle::Available`] variant.
    expire_queue: PriorityQueue<u64, Reverse<Instant>>,
    /// Queue of expired streams that are still stored as [`Handle::Expired`], together with the
    /// instant when we should remove them completely.
    cleanup_queue: VecDeque<(u64, Instant)>,
    /// The timer that we use to wait for the next item in `expire_queue`.
    expire_sleep: Pin<Box<tokio::time::Sleep>>,
    /// A waker to wake up the task that expires streams from the `expire_queue`.
    expire_waker: Option<task::Waker>,
    /// See [`roundup_instant()`].
    expire_round_base: Instant,
}

/// Handle to a stream, owned by the [`ServerStreamState`].
#[derive(Debug)]
pub(crate) enum Handle {
    /// A stream that is open and ready to be used by requests. [`Stream::db`] should always be
    /// `Some`.
    Available(Box<Stream>),
    /// A stream that has been acquired by a request that hasn't finished processing. This will be
    /// replaced with `Available` when the request completes and releases the stream.
    Acquired,
    /// A stream that has been expired. This stream behaves as closed, but we keep this around for
    /// some time to provide a nicer error messages (i.e., if the stream is expired, we return a
    /// "stream expired" error rather than "invalid baton" error).
    Expired,
}

/// State of a Hrana-over-HTTP stream.
///
/// The stream is either owned by [`Handle::Available`] (when it's not in use) or by [`Guard`]
/// (when it's being used by a request).
#[derive(Debug)]
pub(crate) struct Stream {
    /// The database connection that corresponds to this stream. This is `None` after the `"close"`
    /// request was executed.
    pub(crate) db: Option<Arc<Connection>>,
    /// The cache of SQL texts stored on the server with `"store_sql"` requests.
    sqls: HashMap<i32, String>,
    /// Stream id of this stream. The id is generated randomly (it should be unguessable).
    stream_id: u64,
    /// Sequence number that is expected in the next baton. To make sure that clients issue stream
    /// requests sequentially, the baton returned from each HTTP request includes this sequence
    /// number, and the following HTTP request must show a baton with the same sequence number.
    baton_seq: u64,
}

/// Guard object that is used to access a stream from the outside. The guard makes sure that the
/// stream's entry in [`ServerStreamState::handles`] is either removed or replaced with
/// [`Handle::Available`] after the guard goes out of scope.
pub struct Guard<'srv> {
    server: &'srv Server,
    /// The guarded stream. This is only set to `None` in the destructor.
    stream: Option<Box<Stream>>,
    /// If set to `true`, the destructor will release the stream for further use (saving it as
    /// [`Handle::Available`] in [`ServerStreamState::handles`]. If false, the stream is removed on
    /// drop.
    release: bool,
}

/// An unrecoverable error that should close the stream. The difference from [`ProtocolError`] is
/// that a correct client may trigger this error, it does not mean that the protocol has been
/// violated.
#[derive(thiserror::Error, Debug)]
pub enum StreamError {
    #[error("The stream has expired due to inactivity")]
    StreamExpired,
}

impl ServerStreamState {
    pub fn new() -> Self {
        Self {
            handles: HashMap::new(),
            expire_queue: PriorityQueue::new(),
            cleanup_queue: VecDeque::new(),
            expire_sleep: Box::pin(tokio::time::sleep(Duration::ZERO)),
            expire_waker: None,
            expire_round_base: Instant::now(),
        }
    }

    pub(crate) fn handles(&self) -> &HashMap<u64, Handle> {
        &self.handles
    }
}

/// Acquire a guard to a new or existing stream. If baton is `Some`, we try to look up the stream,
/// otherwise we create a new stream.
pub async fn acquire<'srv>(
    server: &'srv Server,
    connection_maker: Arc<dyn MakeConnection<Connection = Connection>>,
    baton: Option<&str>,
) -> Result<Guard<'srv>> {
    let stream = match baton {
        Some(baton) => {
            let (stream_id, baton_seq) = decode_baton(server, baton)?;

            let mut state = server.stream_state.lock();
            let handle = state.handles.get_mut(&stream_id);

            match handle {
                None => {
                    return Err(ProtocolError::BatonInvalid)
                        .context(format!("Stream handle for {stream_id} was not found"));
                }
                Some(Handle::Acquired) => {
                    return Err(ProtocolError::BatonReused)
                        .context(format!("Stream handle for {stream_id} is acquired"));
                }
                Some(Handle::Expired) => {
                    return Err(StreamError::StreamExpired)
                        .context(format!("Stream handle for {stream_id} is expired"));
                }
                Some(Handle::Available(stream)) => {
                    if stream.baton_seq != baton_seq {
                        return Err(ProtocolError::BatonReused).context(format!(
                            "Expected baton seq {}, received {baton_seq}",
                            stream.baton_seq
                        ));
                    }
                }
            };

            let Handle::Available(mut stream) = mem::replace(handle.unwrap(), Handle::Acquired)
            else {
                unreachable!()
            };

            tracing::debug!("Stream {stream_id} was acquired with baton seq {baton_seq}");
            // incrementing the sequence number forces the next HTTP request to use a different
            // baton
            stream.baton_seq = stream.baton_seq.wrapping_add(1);
            unmark_expire(&mut state, stream.stream_id);
            stream
        }
        None => {
            let db = connection_maker.create().await?;

            let mut state = server.stream_state.lock();
            let stream = Box::new(Stream {
                db: Some(Arc::new(db)),
                sqls: HashMap::new(),
                stream_id: gen_stream_id(&mut state),
                // initializing the sequence number randomly makes it much harder to exploit
                // collisions in batons
                baton_seq: rand::random(),
            });
            state.handles.insert(stream.stream_id, Handle::Acquired);
            STREAM_HANDLES_COUNT.increment(1.0);

            tracing::debug!(
                "Stream {} was created with baton seq {}",
                stream.stream_id,
                stream.baton_seq
            );
            stream
        }
    };
    Ok(Guard {
        server,
        stream: Some(stream),
        release: false,
    })
}

impl<'srv> Guard<'srv> {
    pub fn get_db(&self) -> Result<&Connection, ProtocolError> {
        let stream = self.stream.as_ref().unwrap();
        stream.db.as_deref().ok_or(ProtocolError::BatonStreamClosed)
    }

    pub fn get_db_owned(&self) -> Result<Arc<Connection>, ProtocolError> {
        let stream = self.stream.as_ref().unwrap();
        stream.db.clone().ok_or(ProtocolError::BatonStreamClosed)
    }

    /// Closes the database connection. The next call to [`Guard::release()`] will then remove the
    /// stream.
    pub fn close_db(&mut self) {
        let stream = self.stream.as_mut().unwrap();
        stream.db = None;
    }

    pub fn sqls(&self) -> &HashMap<i32, String> {
        &self.stream.as_ref().unwrap().sqls
    }

    pub fn sqls_mut(&mut self) -> &mut HashMap<i32, String> {
        &mut self.stream.as_mut().unwrap().sqls
    }

    /// Releases the guard and returns the baton that can be used to access this stream in the next
    /// HTTP request. Returns `None` if the stream has been closed (and thus cannot be accessed
    /// again).
    pub fn release(mut self) -> Option<String> {
        let stream = self.stream.as_ref().unwrap();
        if stream.db.is_some() {
            self.release = true; // tell destructor to make the stream available again
            Some(encode_baton(
                self.server,
                stream.stream_id,
                stream.baton_seq,
            ))
        } else {
            None
        }
    }
}

impl<'srv> Drop for Guard<'srv> {
    fn drop(&mut self) {
        let stream = self.stream.take().unwrap();
        let stream_id = stream.stream_id;

        let mut state = self.server.stream_state.lock();
        let Some(handle) = state.handles.remove(&stream_id) else {
            panic!(
                "Dropped a Guard for stream {stream_id}, \
                but Server does not contain a handle to it"
            );
        };
        if !matches!(handle, Handle::Acquired) {
            panic!(
                "Dropped a Guard for stream {stream_id}, \
                but Server contained handle that is not acquired"
            );
        }

        if self.release {
            state.handles.insert(stream_id, Handle::Available(stream));
            mark_expire(&mut state, stream_id);
            tracing::debug!("Stream {stream_id} was released for further use");
        } else {
            tracing::debug!("Stream {stream_id} was closed");
            STREAM_HANDLES_COUNT.decrement(1.0);
        }
    }
}

fn gen_stream_id(state: &mut ServerStreamState) -> u64 {
    for _ in 0..10 {
        let stream_id = rand::random();
        if !state.handles.contains_key(&stream_id) {
            return stream_id;
        }
    }
    panic!("Failed to generate a free stream id with rejection sampling")
}

/// Encodes the baton.
///
/// The baton is base64-encoded byte string that is composed from:
///
/// - payload (16 bytes):
///     - `stream_id` (8 bytes, big endian)
///     - `baton_seq` (8 bytes, big endian)
/// - MAC (32 bytes): an authentication code generated with HMAC-SHA256
///
/// The MAC is used to cryptographically verify that the baton was generated by this server. It is
/// unlikely that we ever issue the same baton twice, because there are 2^128 possible combinations
/// for payload (note that both `stream_id` and the initial `baton_seq` are generated randomly).
fn encode_baton(server: &Server, stream_id: u64, baton_seq: u64) -> String {
    let mut payload = [0; 16];
    payload[0..8].copy_from_slice(&stream_id.to_be_bytes());
    payload[8..16].copy_from_slice(&baton_seq.to_be_bytes());

    let mut hmac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&server.baton_key).unwrap();
    hmac.update(&payload);
    let mac = hmac.finalize().into_bytes();

    let mut baton_data = [0; 48];
    baton_data[0..16].copy_from_slice(&payload);
    baton_data[16..48].copy_from_slice(&mac);
    BASE64_STANDARD_NO_PAD.encode(baton_data)
}

/// Decodes a baton encoded with `encode_baton()` and returns `(stream_id, baton_seq)`. Always
/// returns a [`ProtocolError::BatonInvalid`] if the baton is invalid, but it attaches an anyhow
/// context that describes the precise cause.
fn decode_baton(server: &Server, baton_str: &str) -> Result<(u64, u64)> {
    let baton_data = BASE64_STANDARD_NO_PAD.decode(baton_str).map_err(|err| {
        anyhow!(ProtocolError::BatonInvalid)
            .context(format!("Could not base64-decode baton: {err}"))
    })?;

    if baton_data.len() != 48 {
        return Err(ProtocolError::BatonInvalid).context(format!(
            "Baton has invalid size of {} bytes",
            baton_data.len()
        ));
    }

    let payload = &baton_data[0..16];
    let received_mac = &baton_data[16..48];

    let mut hmac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&server.baton_key).unwrap();
    hmac.update(payload);
    hmac.verify_slice(received_mac)
        .map_err(|_| anyhow!(ProtocolError::BatonInvalid).context("Invalid MAC on baton"))?;

    let stream_id = u64::from_be_bytes(payload[0..8].try_into().unwrap());
    let baton_seq = u64::from_be_bytes(payload[8..16].try_into().unwrap());
    Ok((stream_id, baton_seq))
}

/// How long do we keep a stream in [`Handle::Available`] state before expiration. Note that every
/// HTTP request resets the timer to beginning, so the client can keep a stream alive for a long
/// time, as long as it pings regularly.
const EXPIRATION: Duration = Duration::from_secs(10);

/// How long do we keep an expired stream in [`Handle::Expired`] state before removing it for good.
const CLEANUP: Duration = Duration::from_secs(300);

fn mark_expire(state: &mut ServerStreamState, stream_id: u64) {
    let expire_at = roundup_instant(state, Instant::now() + EXPIRATION);
    if state.expire_sleep.deadline() > expire_at {
        if let Some(waker) = state.expire_waker.take() {
            waker.wake();
        }
    }
    state.expire_queue.push(stream_id, Reverse(expire_at));
}

fn unmark_expire(state: &mut ServerStreamState, stream_id: u64) {
    state.expire_queue.remove(&stream_id);
}

#[cfg(test)]
static LAST_EXPIRE_DROP_RUNTIME_ID: parking_lot::Mutex<Option<tokio::runtime::Id>> =
    parking_lot::Mutex::new(None);

/// Handles stream expiration (and cleanup). The returned future is never resolved.
pub async fn run_expire(server: &Server) {
    future::poll_fn(|cx| {
        let expired_streams = {
            let mut state = server.stream_state.lock();
            pump_expire(&mut state, cx)
        };
        if !expired_streams.is_empty() {
            // Use Tokio's general blocking pool rather than BLOCKING_RT so expired
            // connections and their semaphore permits are still released promptly even
            // when query workers on BLOCKING_RT are saturated.
            tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                {
                    *LAST_EXPIRE_DROP_RUNTIME_ID.lock() =
                        Some(tokio::runtime::Handle::current().id());
                }
                drop(expired_streams);
            });
        }
        task::Poll::Pending
    })
    .await
}

fn pump_expire(state: &mut ServerStreamState, cx: &mut task::Context) -> Vec<Box<Stream>> {
    let now = Instant::now();
    let mut expired_streams = Vec::new();

    // expire all streams in the `expire_queue` that have passed their expiration time
    let wakeup_at = loop {
        let stream_id = match state.expire_queue.peek() {
            Some((&stream_id, &Reverse(expire_at))) => {
                if expire_at <= now {
                    stream_id
                } else {
                    break expire_at;
                }
            }
            None => break now + Duration::from_secs(60),
        };
        state.expire_queue.pop();

        match state.handles.get_mut(&stream_id) {
            Some(handle @ Handle::Available(_)) => {
                STREAM_HANDLES_COUNT.decrement(1.0);
                if let Handle::Available(stream) = mem::replace(handle, Handle::Expired) {
                    expired_streams.push(stream);
                }
            }
            _ => continue,
        }
        tracing::debug!("Stream {stream_id} was expired");

        let cleanup_at = roundup_instant(state, now + CLEANUP);
        state.cleanup_queue.push_back((stream_id, cleanup_at));
    };

    // completely remove streams that are due in `cleanup_queue`
    loop {
        let stream_id = match state.cleanup_queue.front() {
            Some(&(stream_id, cleanup_at)) if cleanup_at <= now => stream_id,
            _ => break,
        };
        state.cleanup_queue.pop_front();

        let handle = state.handles.remove(&stream_id);
        assert!(matches!(handle, Some(Handle::Expired)));
        tracing::debug!("Stream {stream_id} was cleaned up after expiration");
    }

    // make sure that this function is called again no later than at time `wakeup_at`
    state.expire_sleep.as_mut().reset(wakeup_at);
    state.expire_waker = Some(cx.waker().clone());
    let _: task::Poll<()> = state.expire_sleep.as_mut().poll(cx);

    expired_streams
}

/// Rounds the `instant` to the next second. This is used to ensure that streams that expire close
/// together are expired at exactly the same instant, thus reducing the number of times that
/// [`pump_expire()`] is called during periods of high load.
fn roundup_instant(state: &ServerStreamState, instant: Instant) -> Instant {
    let duration_s = (instant - state.expire_round_base).as_secs();
    state.expire_round_base + Duration::from_secs(duration_s + 1)
}

impl StreamError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::StreamExpired => "STREAM_EXPIRED",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pump_expire_returns_expired_streams_for_deferred_drop() {
        let mut state = ServerStreamState::new();
        let past = Instant::now() - Duration::from_secs(5);
        let future_deadline = Instant::now() + Duration::from_secs(60);

        state.handles.insert(
            1,
            Handle::Available(Box::new(Stream {
                db: None,
                sqls: HashMap::new(),
                stream_id: 1,
                baton_seq: 0,
            })),
        );
        state.expire_queue.push(1, Reverse(past));

        state.handles.insert(
            2,
            Handle::Available(Box::new(Stream {
                db: None,
                sqls: HashMap::new(),
                stream_id: 2,
                baton_seq: 0,
            })),
        );
        state.expire_queue.push(2, Reverse(future_deadline));

        let expired = future::poll_fn(|cx| task::Poll::Ready(pump_expire(&mut state, cx))).await;

        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].stream_id, 1);
        assert!(matches!(state.handles.get(&1), Some(Handle::Expired)));
        assert!(matches!(state.handles.get(&2), Some(Handle::Available(_))));
    }

    #[tokio::test]
    async fn run_expire_releases_tracked_connection_permit() {
        use crate::connection::legacy::MakeLegacyConnection;
        use crate::connection::MakeConnection as _;
        use crate::namespace::meta_store::MetaStoreHandle;
        use crate::namespace::replication_wal::make_replication_wal_wrapper;
        use crate::replication::ReplicationLogger;
        use crate::DEFAULT_AUTO_CHECKPOINT;
        use libsql_sys::wal::Sqlite3WalManager;
        use tokio::sync::Semaphore;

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
        let wal = make_replication_wal_wrapper(None, logger);
        let maker = MakeLegacyConnection::new(
            dir.path().to_owned(),
            wal,
            Default::default(),
            Default::default(),
            MetaStoreHandle::new_test(),
            Arc::new([]),
            1024 * 1024,
            1024 * 1024,
            DEFAULT_AUTO_CHECKPOINT,
            Arc::new(|| None),
            None,
            Default::default(),
            Arc::new(|_| unreachable!()),
            Arc::new(Sqlite3WalManager::default),
        )
        .await
        .unwrap();

        let semaphore = Arc::new(Semaphore::new(1));
        let throttled = maker.throttled(
            semaphore.clone(),
            Some(Duration::from_secs(5)),
            1024 * 1024,
            4,
            true,
        );

        let conn = throttled.create().await.unwrap();
        assert_eq!(semaphore.available_permits(), 0);

        let server = Arc::new(Server::new(None));
        {
            let mut state = server.stream_state.lock();
            let past = Instant::now() - Duration::from_secs(5);
            state.handles.insert(
                42,
                Handle::Available(Box::new(Stream {
                    db: Some(Arc::new(Connection::Primary(conn))),
                    sqls: HashMap::new(),
                    stream_id: 42,
                    baton_seq: 0,
                })),
            );
            state.expire_queue.push(42, Reverse(past));
        }

        let server_task = server.clone();
        let expire_task = tokio::spawn(async move {
            run_expire(&server_task).await;
        });

        // Expiring stream 42 must drop its TrackedConnection and release the single permit so
        // creating a new throttled connection succeeds promptly.
        let new_conn = tokio::time::timeout(Duration::from_secs(5), throttled.create())
            .await
            .expect("timed out waiting for expired stream to release connection permit")
            .unwrap();
        drop(new_conn);
        expire_task.abort();

        assert!(matches!(
            server.stream_state.lock().handles.get(&42),
            Some(Handle::Expired)
        ));
        let drop_rt_id = LAST_EXPIRE_DROP_RUNTIME_ID
            .lock()
            .expect("expired stream drop should have run");
        assert_eq!(
            drop_rt_id,
            tokio::runtime::Handle::current().id(),
            "expired stream drop must run on the caller Tokio runtime, not BLOCKING_RT"
        );
        assert_ne!(drop_rt_id, crate::BLOCKING_RT.handle().id());
    }
}
