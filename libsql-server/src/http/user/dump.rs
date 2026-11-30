use std::future::Future;
use std::io::Write as _;
use std::pin::Pin;
use std::task;

use axum::extract::{Query, State as AxumState};
use futures::StreamExt;
use hyper::HeaderMap;
use pin_project_lite::pin_project;
use serde::Deserialize;

use crate::auth::Authenticated;
use crate::connection::dump::exporter::export_dump;
use crate::error::Error;
use crate::BLOCKING_RT;

use super::db_factory::namespace_from_headers;
use super::AppState;

pin_project! {
    struct DumpStream<S> {
        join_handle: Option<tokio::task::JoinHandle<Result<(), Error>>>,
        #[pin]
        stream: S,
    }
}

impl<S> futures::Stream for DumpStream<S>
where
    S: futures::stream::TryStream + futures::stream::FusedStream,
    S::Error: Into<Error>,
{
    type Item = Result<S::Ok, Error>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
    ) -> task::Poll<Option<Self::Item>> {
        let this = self.as_mut().project();

        if !this.stream.is_terminated() {
            match futures::ready!(this.stream.try_poll_next(cx)) {
                Some(item) => task::Poll::Ready(Some(item.map_err(Into::into))),
                None => {
                    // poll join_handle
                    self.poll_next(cx)
                }
            }
        } else {
            // The stream was closed but we need to check if the dump task failed and forward the
            // error
            this.join_handle
                .take()
                .map_or(task::Poll::Ready(None), |mut join_handle| {
                    match Pin::new(&mut join_handle).poll(cx) {
                        task::Poll::Pending => {
                            *this.join_handle = Some(join_handle);
                            task::Poll::Pending
                        }
                        task::Poll::Ready(Ok(Err(err))) => {
                            tracing::error!("error creating dump: {err}");
                            task::Poll::Ready(Some(Err(err)))
                        }
                        task::Poll::Ready(Err(err)) => {
                            task::Poll::Ready(Some(Err(anyhow::anyhow!(err)
                                .context("Dump task crashed")
                                .into())))
                        }
                        task::Poll::Ready(Ok(Ok(_))) => task::Poll::Ready(None),
                    }
                })
        }
    }
}

#[derive(Deserialize)]
pub struct DumpQuery {
    preserve_row_ids: Option<bool>,
}

fn spawn_dump(
    conn: impl crate::connection::Connection + 'static,
    preserve_row_ids: bool,
) -> (
    tokio::io::DuplexStream,
    tokio::task::JoinHandle<Result<(), Error>>,
) {
    let (reader, writer) = tokio::io::duplex(64 * 1024);

    let join_handle = BLOCKING_RT.spawn_blocking(move || {
        let mut writer = std::io::BufWriter::with_capacity(
            64 * 1024,
            tokio_util::io::SyncIoBridge::new(writer),
        );
        conn.with_raw(|conn| {
            export_dump(conn, &mut writer, preserve_row_ids).map_err(Error::from)?;
            writer.flush().map_err(Error::from)
        })
    });

    (reader, join_handle)
}

pub(super) async fn handle_dump(
    auth: Authenticated,
    AxumState(state): AxumState<AppState>,
    headers: HeaderMap,
    query: Query<DumpQuery>,
) -> crate::Result<axum::body::StreamBody<impl futures::Stream<Item = Result<bytes::Bytes, Error>>>>
{
    let namespace = namespace_from_headers(
        &headers,
        state.disable_default_namespace,
        state.disable_namespaces,
    )?;

    if !auth.is_namespace_authorized(&namespace) {
        return Err(Error::NamespaceDoesntExist(namespace.to_string()));
    }

    let conn_maker = state
        .namespaces
        .with(namespace, |ns| {
            if !ns.db.is_primary() {
                return Err(Error::NotAPrimary);
            }

            Ok::<_, crate::Error>(ns.db.connection_maker())
        })
        .await??;

    let conn = conn_maker.create().await?;

    let (reader, join_handle) = spawn_dump(conn, query.preserve_row_ids.unwrap_or(false));

    let stream = tokio_util::io::ReaderStream::with_capacity(reader, 64 * 1024);

    let stream = DumpStream {
        stream: stream.fuse(),
        join_handle: Some(join_handle),
    };

    let stream = axum::body::StreamBody::new(stream);

    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::legacy::LegacyConnection;
    use crate::connection::Connection as _;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn buffered_dump_matches_direct_export_and_flushes() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = LegacyConnection::new_test(tmp.path()).await;
        conn.with_raw(|raw| {
            raw.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB, s TEXT)", ())
                .unwrap();
            let big_blob: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
            raw.execute(
                "INSERT INTO t (id, b, s) VALUES (1, ?1, 'hello\nworld')",
                rusqlite::params![big_blob],
            )
            .unwrap();
        });

        for preserve_rowids in [false, true] {
            let mut expected = Vec::new();
            conn.with_raw(|raw| {
                export_dump(raw, &mut expected, preserve_rowids).unwrap();
            });

            let (mut reader, join_handle) = spawn_dump(conn.clone(), preserve_rowids);

            let mut actual = Vec::new();
            reader.read_to_end(&mut actual).await.unwrap();
            join_handle.await.unwrap().unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn buffered_dump_disconnect_propagates_flush_error() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = LegacyConnection::new_test(tmp.path()).await;
        conn.with_raw(|raw| {
            raw.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)", ())
                .unwrap();
            raw.execute("INSERT INTO t (id, s) VALUES (1, 'small')", ())
                .unwrap();
        });

        // Hold the connection mutex on a background thread until after `reader` is dropped so
        // `export_dump` and `writer.flush()` deterministically observe the closed duplex pipe.
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let conn_lock = conn.clone();
        let holder = std::thread::spawn(move || {
            conn_lock.with_raw(|_| {
                let _ = locked_tx.send(());
                let _ = release_rx.recv();
            });
        });
        locked_rx.await.unwrap();

        let (reader, join_handle) = spawn_dump(conn, false);
        drop(reader);
        release_tx.send(()).unwrap();
        holder.join().unwrap();

        let res = join_handle.await.unwrap();
        assert!(
            res.is_err(),
            "expected flush error when client disconnects before flush"
        );
    }
}
