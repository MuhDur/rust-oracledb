//! Owning, row-by-row query stream (K10).
//!
//! [`OwnedRowStream`] is an [`futures_core::Stream`] of owned query rows that
//! takes the [`Connection`] **by value** and hands it back when the stream is
//! drained or explicitly recovered with [`OwnedRowStream::into_connection`].
//!
//! Unlike [`Rows`](crate::Rows) — which borrows `&mut Connection` for the
//! lifetime of the row facade — an `OwnedRowStream` never holds a connection
//! borrow across a yielded row. Buffered rows are served straight from an
//! in-memory page; when the buffer empties and the server has more rows, the
//! stream moves the owned connection into a single in-flight fetch future and
//! moves it back out when the page arrives. That move-out / move-back pattern
//! keeps every `&mut Connection` borrow inside one async fetch and needs no
//! self-referential future, so the whole path stays `#![forbid(unsafe_code)]`.
//!
//! The duplicate-column continuation seed (the last row of the most recent
//! non-empty page) and all define-fetch / LOB-prefetch decode behavior match
//! the eager [`Connection::query`] path exactly: a fully streamed result is
//! byte-identical to [`Connection::query_all`].
//!
//! ```no_run
//! use std::future::poll_fn;
//! use std::pin::Pin;
//!
//! use futures_core::Stream;
//! use oraclemcp_driver_cx::protocol::thin::QueryValue;
//! use oraclemcp_driver_cx::{ConnectOptions, Connection};
//!
//! # async fn demo(cx: &asupersync::Cx, options: ConnectOptions) -> oraclemcp_driver_cx::Result<()> {
//! let conn = Connection::connect(cx, options).await?;
//! let mut stream = conn
//!     .into_query_stream(cx, "select level from dual connect by level <= 5", ())
//!     .await?;
//!
//! // `OwnedRowStream` is `Unpin`, so `Pin::new(&mut stream)` needs no `unsafe`.
//! // `StreamExt::next` from `futures-util` would do the same; pulling by hand
//! // keeps this example free of an extra dependency and gives a real waker.
//! let mut collected: Vec<Vec<Option<QueryValue>>> = Vec::new();
//! while let Some(row) = poll_fn(|task_cx| Pin::new(&mut stream).poll_next(task_cx)).await {
//!     collected.push(row?);
//! }
//!
//! // The stream is drained; take the connection back for reuse.
//! let conn = stream.into_connection().await?;
//! conn.close(cx).await?;
//! # Ok(())
//! # }
//! ```

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use asupersync::Cx;
use futures_core::Stream;
use oracledb_protocol::thin::{ColumnMetadata, ExecuteOptions, QueryResult, QueryValue};

use crate::request::{DeadlineExpiry, QueryDeadline};
use crate::rows::first_cursor_from_result;
use crate::{
    columns_require_define, CancelHandle, Connection, Cursor, Error, Params, Query, Result,
};

/// One owned query row: a value (or SQL `NULL`) per column, in column order.
type OwnedRow = Vec<Option<QueryValue>>;

/// The connection plus the outcome of one continuation fetch. The connection is
/// always returned (whether the fetch succeeded or failed) so the stream can put
/// it back. [`OwnedRowStream::into_connection`] cancels and awaits an in-flight
/// future before reclaiming that connection.
type FetchOutcome = (Connection, Result<QueryResult>);

/// Boxed, `'static` in-flight fetch future. `'static` because it owns
/// everything it touches (the connection, a cloned `Cx`, the columns `Arc`, and
/// the duplicate-column seed), so it holds no borrow of the stream.
///
/// Poll-scoped tracing keeps the fetch future Send, so the owning stream can
/// move between executor threads while its continuation is suspended.
type FetchFuture = Pin<Box<dyn Future<Output = FetchOutcome> + Send>>;

/// Internal poll state of an [`OwnedRowStream`].
enum OwnedRowStreamState {
    /// Rows ready to yield from the current page (may be empty when a further
    /// fetch is required).
    Buffered(VecDeque<OwnedRow>),
    /// A continuation fetch owns the connection until its page arrives. The
    /// paired handle can issue BREAK while the future is pending, allowing
    /// [`OwnedRowStream::into_connection`] to recover the session instead of
    /// dropping the socket.
    Fetching {
        future: FetchFuture,
        cancel_handle: CancelHandle,
    },
    /// The cursor is fully drained (or a fetch failed); the connection, if any,
    /// is back in [`OwnedRowStream::connection`].
    Done,
    /// A fetch was requested with no connection in hand. This is unreachable
    /// from the public constructor and retained only for offline test coverage.
    Poisoned,
}

/// A [`Stream`] of owned query rows that owns its [`Connection`] and returns it
/// when drained. Constructed with [`Connection::into_row_stream`] /
/// [`Connection::into_query_stream`].
///
/// See the module-level documentation above for the owning-connection design
/// and a usage example.
#[must_use = "an OwnedRowStream holds the connection until drained or recovered with into_connection().await"]
pub struct OwnedRowStream {
    /// `Some` whenever a fetch future does not currently own the connection.
    /// `None` only while a fetch is in flight ([`OwnedRowStreamState::Fetching`])
    /// or in the offline-only [`OwnedRowStreamState::Poisoned`] guard state.
    connection: Option<Connection>,
    /// The `Cx` captured at construction, cloned into each continuation fetch.
    /// Its budget / deadline governs the whole stream, mirroring how one
    /// [`Connection::query`] shares a single `Cx` across its paging fetches.
    cx: Cx,
    /// Column metadata for the open cursor. Refreshed if a mid-paging DESCRIBE
    /// re-shapes the cursor (the type-change refetch path).
    columns: Arc<[ColumnMetadata]>,
    /// First REF CURSOR seen in the result set, if any (parity with
    /// [`Rows::cursor`](crate::Rows::cursor)).
    cursor: Option<Cursor>,
    /// Open server cursor id; `0` once released.
    cursor_id: u32,
    /// Rows-per-fetch for continuation pages.
    arraysize: u32,
    /// One absolute deadline for the whole logical query, shared by the first
    /// execute and every continuation page.
    deadline: QueryDeadline,
    /// Whether the server has more rows beyond the current page.
    more_rows: bool,
    /// Duplicate-column continuation seed: the last row of the most recent
    /// non-empty page. The server compresses a page's first row against the
    /// previous page's last row (bit-vector duplicate columns), so this must
    /// survive independently of the buffer — draining the buffer must not lose
    /// the seed, and an empty page must keep the previous one.
    previous_row: Option<OwnedRow>,
    state: OwnedRowStreamState,
}

impl OwnedRowStream {
    /// Seed the stream from the first page (the EXECUTE + first fetch result),
    /// exactly as [`Rows::from_result`](crate::Rows) does for the borrowing
    /// facade. `connection` is `Some` for real streams and `None` only in
    /// offline unit tests that never drive a continuation fetch.
    fn from_first_page(
        connection: Option<Connection>,
        cx: Cx,
        arraysize: u32,
        deadline: QueryDeadline,
        result: QueryResult,
    ) -> Self {
        let cursor_id = result.cursor_id;
        let more_rows = result.more_rows;
        let cursor = first_cursor_from_result(&result);
        let columns: Arc<[ColumnMetadata]> = Arc::from(result.columns.into_boxed_slice());
        let batch: VecDeque<OwnedRow> = result.rows.into_iter().collect();
        let previous_row = batch.back().cloned();
        Self {
            connection,
            cx,
            columns,
            cursor,
            cursor_id,
            arraysize,
            deadline,
            more_rows,
            previous_row,
            state: OwnedRowStreamState::Buffered(batch),
        }
    }

    /// Column metadata of the streamed result set.
    pub fn columns(&self) -> &[ColumnMetadata] {
        &self.columns
    }

    /// The first REF CURSOR carried by the result set, if any — parity with
    /// [`Rows::cursor`](crate::Rows::cursor).
    pub fn cursor(&self) -> Option<&Cursor> {
        self.cursor.as_ref()
    }

    /// Asynchronously recover the owned [`Connection`], releasing the server
    /// cursor first.
    ///
    /// Works after a full drain and after an early stop while rows are still
    /// buffered. If a continuation is pending, it sends one BREAK through the
    /// retained [`CancelHandle`], awaits the fetch until it returns ownership,
    /// and drains the complete cancel response before handing the clean
    /// connection back. This is the cancellation-safe alternative to dropping
    /// an in-flight stream, whose synchronous [`Drop`] implementation cannot
    /// await the required wire drain.
    pub async fn into_connection(mut self) -> Result<Connection> {
        let state = std::mem::replace(&mut self.state, OwnedRowStreamState::Done);
        let mut connection = match state {
            OwnedRowStreamState::Buffered(_) | OwnedRowStreamState::Done => {
                self.connection.take().ok_or_else(|| {
                    Error::ConnectionClosed(
                        "owned row stream has no connection to recover".to_string(),
                    )
                })?
            }
            OwnedRowStreamState::Fetching {
                future,
                mut cancel_handle,
            } => {
                // The continuation future owns the connection, so first ask the
                // server to stop it. The future then returns the connection after
                // consuming its current response; the remaining BREAK/RESET
                // exchange is drained below before reuse.
                // This path can be entered because the query's captured Cx
                // has already been cancelled. The BREAK itself must not
                // inherit that cancellation: it is recovery work needed to
                // return a clean connection, not another query operation.
                cancel_handle.cancel_for_recovery()?;
                let (mut connection, _) = future.await;
                connection.drain_cancel_response().await?;
                connection
            }
            OwnedRowStreamState::Poisoned => {
                return Err(Error::ConnectionClosed(
                    "owned row stream has no connection to recover".to_string(),
                ));
            }
        };
        if self.cursor_id != 0 {
            connection.release_cursor(self.cursor_id);
            self.cursor_id = 0;
        }
        self.more_rows = false;
        Ok(connection)
    }

    /// Release the open server cursor if the connection is in hand. A no-op once
    /// the cursor is closed or while a fetch owns the connection.
    fn release_cursor_if_open(&mut self) {
        if self.cursor_id != 0 {
            if let Some(connection) = &mut self.connection {
                connection.release_cursor(self.cursor_id);
            }
            self.cursor_id = 0;
            self.more_rows = false;
        }
    }

    /// Fold a fetched continuation page into the stream state, mirroring
    /// [`Rows::apply_result`](crate::Rows): adopt a re-described cursor
    /// id/columns, refresh `more_rows`, keep the first REF CURSOR, and carry the
    /// duplicate-column seed forward (an empty page keeps the previous seed).
    fn apply_page(&mut self, result: QueryResult) {
        if self.cursor.is_none() {
            if let Some(cursor) = first_cursor_from_result(&result) {
                self.cursor = Some(cursor);
            }
        }
        if result.cursor_id != 0 {
            self.cursor_id = result.cursor_id;
        }
        self.more_rows = result.more_rows;
        let columns = result.columns;
        if !columns.is_empty() {
            self.columns = Arc::from(columns.into_boxed_slice());
        }
        let batch: VecDeque<OwnedRow> = result.rows.into_iter().collect();
        if let Some(last) = batch.back() {
            self.previous_row = Some(last.clone());
        }
        self.state = OwnedRowStreamState::Buffered(batch);
    }
}

/// Build the `'static` in-flight fetch future that owns the connection for one
/// continuation page and returns it (plus the page or the error) when done.
///
/// The query's one absolute [`QueryDeadline`] is reused for every page; a
/// timed-out fetch drains the wire with the same
/// `recover_from_call_timeout` machinery [`Rows::next_batch`](crate::Rows) uses,
/// so the returned connection is left clean (or marked dead) rather than desynced.
fn build_fetch_future(
    mut connection: Connection,
    cx: Cx,
    cursor_id: u32,
    arraysize: u32,
    deadline: QueryDeadline,
    columns: Arc<[ColumnMetadata]>,
    previous_row: Option<OwnedRow>,
) -> FetchFuture {
    Box::pin(async move {
        let outcome = match deadline
            .run(connection.fetch_rows_with_columns(
                &cx,
                cursor_id,
                arraysize,
                &columns,
                previous_row.as_deref(),
            ))
            .await
        {
            Ok(result) => connection.close_cursor_on_error(cursor_id, result),
            Err(DeadlineExpiry::BeforeStart) => {
                connection.release_cursor(cursor_id);
                connection.reject_before_operation_start(&cx, deadline.timeout_ms())
            }
            Err(DeadlineExpiry::InFlight) => {
                let recovered = connection
                    .recover_from_call_timeout(&cx, deadline.timeout_ms())
                    .await;
                connection.close_cursor_on_error(cursor_id, recovered)
            }
        };
        (connection, outcome)
    })
}

impl Stream for OwnedRowStream {
    type Item = Result<OwnedRow>;

    fn poll_next(self: Pin<&mut Self>, task_cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Every field is `Unpin` (the in-flight future is boxed), so the stream
        // is `Unpin` and we can drive it through a plain `&mut Self` — no pin
        // projection, no self-reference.
        let this = self.get_mut();
        loop {
            // Take the state out behind a `Poisoned` placeholder so the arms can
            // freely move the buffer / future and reassign without borrow-check
            // gymnastics; every arm restores a real state before returning.
            match std::mem::replace(&mut this.state, OwnedRowStreamState::Poisoned) {
                OwnedRowStreamState::Buffered(mut batch) => {
                    if let Some(row) = batch.pop_front() {
                        this.state = OwnedRowStreamState::Buffered(batch);
                        return Poll::Ready(Some(Ok(row)));
                    }
                    // Buffer drained: end of stream, or fetch the next page.
                    if !this.more_rows || this.cursor_id == 0 {
                        this.release_cursor_if_open();
                        this.state = OwnedRowStreamState::Done;
                        return Poll::Ready(None);
                    }
                    let Some(connection) = this.connection.take() else {
                        // A page is needed but no connection is in hand: the
                        // stream is unusable. (Not reachable through the public
                        // API; guards the offline test constructor.)
                        this.state = OwnedRowStreamState::Poisoned;
                        return Poll::Ready(Some(Err(Error::ConnectionClosed(
                            "owned row stream needs another page but holds no connection"
                                .to_string(),
                        ))));
                    };
                    let cancel_handle = match connection.cancel_handle() {
                        Ok(handle) => handle,
                        Err(err) => {
                            this.connection = Some(connection);
                            this.state = OwnedRowStreamState::Done;
                            return Poll::Ready(Some(Err(err)));
                        }
                    };
                    let future = build_fetch_future(
                        connection,
                        this.cx.clone(),
                        this.cursor_id,
                        this.arraysize,
                        this.deadline,
                        Arc::clone(&this.columns),
                        this.previous_row.clone(),
                    );
                    this.state = OwnedRowStreamState::Fetching {
                        future,
                        cancel_handle,
                    };
                    // Loop to poll the freshly-armed fetch future.
                }
                OwnedRowStreamState::Fetching {
                    mut future,
                    cancel_handle,
                } => {
                    match future.as_mut().poll(task_cx) {
                        Poll::Pending => {
                            this.state = OwnedRowStreamState::Fetching {
                                future,
                                cancel_handle,
                            };
                            return Poll::Pending;
                        }
                        Poll::Ready((connection, outcome)) => {
                            this.connection = Some(connection);
                            match outcome {
                                Ok(result) => {
                                    // Buffer the page and carry the seed; loop to
                                    // yield it (an empty page with more rows just
                                    // fetches again — no bogus empty row escapes).
                                    this.apply_page(result);
                                }
                                Err(err) => {
                                    // The connection is back but the cursor may be
                                    // invalid; stop cleanly and surface the error.
                                    this.cursor_id = 0;
                                    this.more_rows = false;
                                    this.state = OwnedRowStreamState::Done;
                                    return Poll::Ready(Some(Err(err)));
                                }
                            }
                        }
                    }
                }
                OwnedRowStreamState::Done => {
                    this.state = OwnedRowStreamState::Done;
                    return Poll::Ready(None);
                }
                OwnedRowStreamState::Poisoned => {
                    this.state = OwnedRowStreamState::Poisoned;
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl Drop for OwnedRowStream {
    fn drop(&mut self) {
        // Idle drop: release the server cursor if we still hold the connection.
        // A synchronous destructor cannot await BREAK + drain for Fetching;
        // callers that need the session back must use `into_connection().await`
        // before dropping the stream.
        self.release_cursor_if_open();
    }
}

impl std::fmt::Debug for OwnedRowStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            OwnedRowStreamState::Buffered(batch) => {
                return f
                    .debug_struct("OwnedRowStream")
                    .field("has_connection", &self.connection.is_some())
                    .field("cursor_id", &self.cursor_id)
                    .field("more_rows", &self.more_rows)
                    .field("buffered_rows", &batch.len())
                    .field("columns", &self.columns.len())
                    .finish();
            }
            OwnedRowStreamState::Fetching { .. } => "Fetching",
            OwnedRowStreamState::Done => "Done",
            OwnedRowStreamState::Poisoned => "Poisoned",
        };
        f.debug_struct("OwnedRowStream")
            .field("has_connection", &self.connection.is_some())
            .field("cursor_id", &self.cursor_id)
            .field("more_rows", &self.more_rows)
            .field("state", &state)
            .field("columns", &self.columns.len())
            .finish()
    }
}

/// Why [`Connection::try_into_row_stream`] could not start a stream, with the
/// connection it was given.
#[derive(thiserror::Error)]
#[error("{error}")]
pub struct RowStreamStartError {
    connection: Box<Connection>,
    #[source]
    error: Box<Error>,
}

impl RowStreamStartError {
    /// The error that stopped the start.
    pub fn error(&self) -> &Error {
        &self.error
    }

    /// Take the connection back, with the error.
    pub fn into_parts(self) -> (Connection, Error) {
        (*self.connection, *self.error)
    }
}

impl std::fmt::Debug for RowStreamStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowStreamStartError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

/// Drops the connection.
impl From<RowStreamStartError> for Error {
    fn from(err: RowStreamStartError) -> Self {
        *err.error
    }
}

impl Connection {
    /// Consume this connection and start an [`OwnedRowStream`] over `query`,
    /// yielding owned rows one at a time and returning the connection when the
    /// stream is drained (or via [`OwnedRowStream::into_connection`]).
    ///
    /// The first page (EXECUTE + first fetch) runs before the stream is
    /// returned, so metadata ([`columns`](OwnedRowStream::columns)) is available
    /// immediately and the streamed rows are byte-identical to
    /// [`Connection::query_all`]. The [`Query`]'s `scrollable` flag is ignored —
    /// the stream is forward-only.
    ///
    /// The connection is consumed by value: if constructing the stream fails
    /// (e.g. a parse error), the connection is dropped with the returned error.
    /// [`try_into_row_stream`](Self::try_into_row_stream) gives it back.
    pub async fn into_row_stream<'q>(self, cx: &Cx, query: Query<'q>) -> Result<OwnedRowStream> {
        self.try_into_row_stream(cx, query)
            .await
            .map_err(Error::from)
    }

    /// Like [`into_row_stream`](Self::into_row_stream), but if the stream
    /// cannot be started, the error carries the connection. After an error of
    /// the statement itself the session is as usable as after a failed
    /// [`Connection::query`]; [`Connection::is_dead`] tells whether it is lost.
    pub async fn try_into_row_stream<'q>(
        mut self,
        cx: &Cx,
        query: Query<'q>,
    ) -> std::result::Result<OwnedRowStream, RowStreamStartError> {
        match self.start_row_stream(cx, query).await {
            Ok((arraysize, deadline, result)) => Ok(OwnedRowStream::from_first_page(
                Some(self),
                cx.clone(),
                arraysize,
                deadline,
                result,
            )),
            Err(error) => Err(RowStreamStartError {
                connection: Box::new(self),
                error: Box::new(error),
            }),
        }
    }

    async fn start_row_stream<'q>(
        &mut self,
        cx: &Cx,
        query: Query<'q>,
    ) -> Result<(u32, QueryDeadline, QueryResult)> {
        let Query {
            sql,
            params,
            arraysize,
            prefetch,
            prefetch_set: _,
            materialize_lobs,
            // Forward-only stream: scrolling is not supported.
            scrollable: _,
            timeout,
        } = query;
        let sql_owned = sql.into_owned();
        let binds = crate::sql_convert::resolve_params(&sql_owned, params)?;
        let bind_rows = if binds.is_empty() {
            Vec::new()
        } else {
            vec![binds]
        };
        let deadline = QueryDeadline::new(cx, timeout);
        let mut result = match deadline
            .run(self.execute_query_with_bind_rows_and_options_core(
                cx,
                &sql_owned,
                prefetch,
                &bind_rows,
                ExecuteOptions::default(),
            ))
            .await
        {
            Ok(result) => result?,
            Err(DeadlineExpiry::BeforeStart) => {
                return self.reject_before_operation_start(cx, deadline.timeout_ms());
            }
            Err(DeadlineExpiry::InFlight) => {
                return self
                    .recover_from_call_timeout(cx, deadline.timeout_ms())
                    .await
            }
        };
        // Same LOB/JSON/VECTOR define-fetch bootstrap as `query_with`: when the
        // first execute returns no rows because the columns need a client-side
        // define, run one define-and-fetch before the stream starts paging.
        if materialize_lobs
            && columns_require_define(&result.columns)
            && result.cursor_id != 0
            && result.rows.is_empty()
        {
            let cursor_id = result.cursor_id;
            let columns = result.columns.clone();
            let fetched = match deadline
                .run(self.define_and_fetch_rows_with_columns(
                    cx,
                    cursor_id,
                    prefetch.max(1),
                    &columns,
                    None,
                ))
                .await
            {
                Ok(result) => self.close_cursor_on_error(cursor_id, result)?,
                Err(DeadlineExpiry::BeforeStart) => {
                    self.release_cursor(cursor_id);
                    return self.reject_before_operation_start(cx, deadline.timeout_ms());
                }
                Err(DeadlineExpiry::InFlight) => {
                    let recovered = self
                        .recover_from_call_timeout(cx, deadline.timeout_ms())
                        .await;
                    self.close_cursor(cursor_id);
                    return recovered;
                }
            };
            result.rows = fetched.rows;
            result.more_rows = fetched.more_rows;
            if !fetched.columns.is_empty() {
                result.columns = fetched.columns;
            }
            if result.cursor_id == 0 {
                result.cursor_id = cursor_id;
            }
        }
        Ok((arraysize.get(), deadline, result))
    }

    /// Consume this connection and start an [`OwnedRowStream`] over `sql` with
    /// `params`. Convenience wrapper over [`into_row_stream`](Self::into_row_stream)
    /// with the default [`Query`] settings.
    pub async fn into_query_stream<'p>(
        self,
        cx: &Cx,
        sql: &str,
        params: impl Into<Params<'p>>,
    ) -> Result<OwnedRowStream> {
        self.into_row_stream(cx, Query::owned_sql(sql.to_string()).bind(params))
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::io::{Read, Write};
    use std::pin::{pin, Pin};
    use std::task::{Context, Poll, Waker};
    use std::thread;
    use std::time::Duration;

    use asupersync::net::TcpStream;
    use asupersync::{CancelKind, Cx};
    use oracledb_protocol::thin::{
        ColumnMetadata, QueryResult, QueryValue, TNS_DATA_FLAGS_END_OF_RESPONSE,
        TNS_PACKET_TYPE_DATA,
    };
    use oracledb_protocol::wire::{encode_packet, PacketLengthWidth};

    use super::*;

    #[test]
    fn owned_row_stream_is_send_including_pending_fetches() {
        fn assert_send<T: Send>() {}
        assert_send::<OwnedRowStream>();
        assert_send::<FetchFuture>();
    }

    fn cols(names: &[&str]) -> Vec<ColumnMetadata> {
        names.iter().map(|n| ColumnMetadata::new(*n, 0)).collect()
    }

    fn text_row(values: &[&str]) -> OwnedRow {
        values
            .iter()
            .map(|v| Some(QueryValue::Text((*v).to_string())))
            .collect()
    }

    /// Build a `Cx` off the driver's I/O runtime. The offline tests never fetch,
    /// so no socket is opened; only the ambient `Cx` is needed to seed a stream.
    fn with_cx<R>(body: impl FnOnce(Cx) -> R) -> R {
        let runtime = crate::build_io_runtime().expect("io runtime builds");
        runtime.block_on(async {
            let cx = Cx::current().expect("block_on installs an ambient Cx");
            body(cx)
        })
    }

    /// Poll a `!more_rows` (single-page) stream to exhaustion with a noop waker.
    /// Valid only when no continuation fetch is required (connection may be None).
    fn drain_buffered(stream: &mut OwnedRowStream) -> Vec<Result<OwnedRow>> {
        let mut out = Vec::new();
        let mut stream = pin!(stream);
        let mut task_cx = Context::from_waker(Waker::noop());
        loop {
            match stream.as_mut().poll_next(&mut task_cx) {
                Poll::Ready(Some(item)) => out.push(item),
                Poll::Ready(None) => break,
                Poll::Pending => panic!("buffered-only stream must never park"),
            }
        }
        out
    }

    fn offline_stream(cx: Cx, result: QueryResult) -> OwnedRowStream {
        let deadline = QueryDeadline::new(&cx, None);
        OwnedRowStream::from_first_page(None, cx, 100, deadline, result)
    }

    fn read_packet(socket: &mut std::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
        let mut header = [0u8; 8];
        socket.read_exact(&mut header)?;
        let declared = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let mut body = vec![0u8; declared - header.len()];
        socket.read_exact(&mut body)?;
        Ok((header[4], body))
    }

    fn data_packet(message: &[u8]) -> Vec<u8> {
        encode_packet(
            TNS_PACKET_TYPE_DATA,
            0,
            Some(TNS_DATA_FLAGS_END_OF_RESPONSE),
            message,
            PacketLengthWidth::Large32,
        )
        .expect("test DATA packet encodes")
    }

    fn marker_packet(marker_type: u8) -> Vec<u8> {
        encode_packet(
            crate::TNS_PACKET_TYPE_MARKER,
            0,
            None,
            &[1, 0, marker_type],
            PacketLengthWidth::Large32,
        )
        .expect("test MARKER packet encodes")
    }

    #[test]
    fn continuation_fetch_does_not_rearm_the_query_timeout() -> Result<()> {
        const SQL: &str = "select value from drvqa_cursor_cleanup";
        const QUERY_TIMEOUT: Duration = Duration::from_millis(40);
        const INFLIGHT_BODY: &[u8] = &[0xd1, 0xa1, 0xb1];
        const CANCEL_ERROR: &[u8] = &[0x04, 0x01, 0x0d];

        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let server = thread::spawn(move || -> std::io::Result<bool> {
            let (mut socket, _) = listener.accept()?;
            socket.set_read_timeout(Some(Duration::from_millis(500)))?;

            let (first_type, first_body) = match read_packet(&mut socket) {
                Ok(packet) => packet,
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::UnexpectedEof
                            | std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    return Ok(false);
                }
                Err(err) => return Err(err),
            };
            let saw_fetch = first_type == TNS_PACKET_TYPE_DATA;
            let break_body = if saw_fetch {
                let (packet_type, body) = read_packet(&mut socket)?;
                assert_eq!(packet_type, crate::TNS_PACKET_TYPE_MARKER);
                body
            } else {
                assert_eq!(first_type, crate::TNS_PACKET_TYPE_MARKER);
                first_body
            };
            assert_eq!(break_body, [1, 0, crate::TNS_MARKER_TYPE_BREAK]);

            socket.write_all(&data_packet(INFLIGHT_BODY))?;
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_BREAK))?;
            let (reset_type, reset_body) = read_packet(&mut socket)?;
            assert_eq!(reset_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(reset_body, [1, 0, crate::TNS_MARKER_TYPE_RESET]);
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_RESET))?;
            socket.write_all(&data_packet(CANCEL_ERROR))?;
            socket.flush()?;
            Ok(saw_fetch)
        });

        let runtime = crate::build_io_runtime()?;
        runtime.block_on(async {
            let cx = Cx::current().expect("runtime installs an ambient Cx");
            let socket = TcpStream::connect(addr).await?;
            let (read, write) = crate::transport::plain_split(socket);
            let mut connection = crate::tests::loopback_connection(read, write);
            connection.statement_cache_put(SQL, 42, Vec::new());
            connection.in_use_cursors.insert(42);
            let result = QueryResult {
                columns: cols(&["A"]),
                rows: vec![text_row(&["first"])],
                cursor_id: 42,
                more_rows: true,
                ..QueryResult::default()
            };
            let deadline = QueryDeadline::new(&cx, Some(QUERY_TIMEOUT));
            let mut stream =
                OwnedRowStream::from_first_page(Some(connection), cx, 1, deadline, result);

            let first = poll_fn(|task_cx| Pin::new(&mut stream).poll_next(task_cx)).await;
            assert!(matches!(first, Some(Ok(_))), "first page must be buffered");

            // Let the one logical query timeout expire before asking for page 2.
            // A continuation must observe that original absolute deadline; it
            // must not get a fresh QUERY_TIMEOUT window of its own.
            thread::sleep(QUERY_TIMEOUT + Duration::from_millis(30));
            let second = poll_fn(|task_cx| Pin::new(&mut stream).poll_next(task_cx)).await;
            assert!(
                matches!(second, Some(Err(Error::CallTimeout(40)))),
                "expired logical query must fail immediately, got {second:?}"
            );
            assert!(
                !stream
                    .connection
                    .as_ref()
                    .expect("connection is returned after the failed fetch")
                    .in_use_cursors
                    .contains(&42),
                "before-start expiry must release the cursor without wire recovery"
            );
            let connection = stream
                .connection
                .as_ref()
                .expect("connection is returned after the failed fetch");
            assert!(
                connection
                    .statement_cache
                    .iter()
                    .any(|entry| entry.sql == SQL && entry.cursor_id == 42),
                "a fetch proven not to start must leave the valid cached cursor reusable"
            );
            assert!(
                connection.cursors_to_close.is_empty(),
                "a fetch proven not to start must not queue the valid cursor for close"
            );
            Ok::<_, Error>(())
        })?;

        let saw_fetch = server.join().expect("server thread joins")?;
        assert!(
            !saw_fetch,
            "page 2 was sent after the original query timeout had elapsed; \
             the continuation incorrectly received a fresh timeout window"
        );
        Ok(())
    }

    #[test]
    fn continuation_fetch_error_retires_every_cursor_registry_before_connection_reuse() -> Result<()>
    {
        const SQL: &str = "select value from drvqa_cursor_cleanup";
        const CURSOR_ID: u32 = 42;
        const COPIED_CURSOR_ID: u32 = 43;

        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let server = thread::spawn(move || -> std::io::Result<()> {
            let (socket, _) = listener.accept()?;
            drop(socket);
            Ok(())
        });

        let runtime = crate::build_io_runtime()?;
        runtime.block_on(async {
            let cx = Cx::current().expect("runtime installs an ambient Cx");
            let socket = TcpStream::connect(addr).await?;
            let (read, write) = crate::transport::plain_split(socket);
            let mut connection = crate::tests::loopback_connection(read, write);
            connection.statement_cache_put(SQL, CURSOR_ID, Vec::new());
            connection.in_use_cursors.insert(CURSOR_ID);
            connection.cursor_columns.insert(CURSOR_ID, cols(&["A"]));
            connection.lob_prefetch_cursors.insert(CURSOR_ID);

            let first = QueryResult {
                columns: cols(&["A"]),
                rows: Vec::new(),
                cursor_id: CURSOR_ID,
                more_rows: true,
                ..QueryResult::default()
            };
            let deadline = QueryDeadline::new(&cx, None);
            let mut stream =
                OwnedRowStream::from_first_page(Some(connection), cx.clone(), 1, deadline, first);

            let connection = stream
                .connection
                .take()
                .expect("stream starts with its connection");
            let cancel_handle = connection.cancel_handle()?;
            stream.state = OwnedRowStreamState::Fetching {
                future: build_fetch_future(
                    connection,
                    cx,
                    CURSOR_ID,
                    1,
                    deadline,
                    Arc::clone(&stream.columns),
                    None,
                ),
                cancel_handle,
            };

            let failed = poll_fn(|task_cx| Pin::new(&mut stream).poll_next(task_cx)).await;
            assert!(
                matches!(failed, Some(Err(_))),
                "peer EOF must fail the fetch"
            );
            assert!(
                poll_fn(|task_cx| Pin::new(&mut stream).poll_next(task_cx))
                    .await
                    .is_none(),
                "a failed stream must surface exactly one error and then terminate"
            );

            let connection = stream.into_connection().await?;
            assert!(
                !connection.in_use_cursors.contains(&CURSOR_ID),
                "failed cursor must not remain marked in use"
            );
            assert!(
                !connection.cursor_columns.contains_key(&CURSOR_ID),
                "failed cursor metadata must be forgotten"
            );
            assert!(
                !connection.lob_prefetch_cursors.contains(&CURSOR_ID),
                "failed cursor LOB-prefetch state must be forgotten"
            );
            assert!(
                connection
                    .statement_cache
                    .iter()
                    .all(|entry| entry.cursor_id != CURSOR_ID),
                "failed cursor must not remain reusable through the statement cache"
            );
            assert_eq!(
                connection
                    .cursors_to_close
                    .iter()
                    .filter(|cursor_id| **cursor_id == CURSOR_ID)
                    .count(),
                1,
                "failed cursor must be queued for close exactly once"
            );

            // A copied cursor is deliberately absent from the statement cache,
            // but it has the same close-on-error lifecycle and must not linger
            // in the copied/in-use registries. Repeating cleanup is idempotent.
            let mut connection = connection;
            connection.in_use_cursors.insert(COPIED_CURSOR_ID);
            connection.copied_cursors.insert(COPIED_CURSOR_ID);
            connection
                .cursor_columns
                .insert(COPIED_CURSOR_ID, cols(&["A"]));
            connection.lob_prefetch_cursors.insert(COPIED_CURSOR_ID);
            for _ in 0..2 {
                let failed: Result<()> = connection.close_cursor_on_error(
                    COPIED_CURSOR_ID,
                    Err(Error::Runtime(
                        "synthetic copied-cursor failure".to_string(),
                    )),
                );
                assert!(failed.is_err());
            }
            assert!(!connection.in_use_cursors.contains(&COPIED_CURSOR_ID));
            assert!(!connection.copied_cursors.contains(&COPIED_CURSOR_ID));
            assert!(!connection.cursor_columns.contains_key(&COPIED_CURSOR_ID));
            assert!(!connection.lob_prefetch_cursors.contains(&COPIED_CURSOR_ID));
            assert_eq!(
                connection
                    .cursors_to_close
                    .iter()
                    .filter(|cursor_id| **cursor_id == COPIED_CURSOR_ID)
                    .count(),
                1,
                "repeated error cleanup must not queue duplicate cursor closes"
            );
            Ok::<_, Error>(())
        })?;

        server.join().expect("server thread joins")?;
        Ok(())
    }

    #[test]
    fn inflight_continuation_timeout_closes_cursor_after_wire_recovery() -> Result<()> {
        const SQL: &str = "select value from drvqa_cursor_timeout";
        const CURSOR_ID: u32 = 84;
        const QUERY_TIMEOUT: Duration = Duration::from_millis(40);
        const INFLIGHT_BODY: &[u8] = &[0xd1, 0xa1, 0xb1];
        const CANCEL_ERROR: &[u8] = &[0x04, 0x01, 0x0d];

        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let server = thread::spawn(move || -> std::io::Result<()> {
            let (mut socket, _) = listener.accept()?;
            socket.set_read_timeout(Some(Duration::from_secs(2)))?;

            let (fetch_type, _) = read_packet(&mut socket)?;
            assert_eq!(fetch_type, TNS_PACKET_TYPE_DATA, "page 2 must start");
            let (break_type, break_body) = read_packet(&mut socket)?;
            assert_eq!(break_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(break_body, [1, 0, crate::TNS_MARKER_TYPE_BREAK]);

            socket.write_all(&data_packet(INFLIGHT_BODY))?;
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_BREAK))?;
            let (reset_type, reset_body) = read_packet(&mut socket)?;
            assert_eq!(reset_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(reset_body, [1, 0, crate::TNS_MARKER_TYPE_RESET]);
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_RESET))?;
            socket.write_all(&data_packet(CANCEL_ERROR))?;
            socket.flush()?;
            Ok(())
        });

        let runtime = crate::build_io_runtime()?;
        runtime.block_on(async {
            let cx = Cx::current().expect("runtime installs an ambient Cx");
            let socket = TcpStream::connect(addr).await?;
            let (read, write) = crate::transport::plain_split(socket);
            let mut connection = crate::tests::loopback_connection(read, write);
            connection.statement_cache_put(SQL, CURSOR_ID, Vec::new());
            connection.in_use_cursors.insert(CURSOR_ID);

            let first = QueryResult {
                columns: cols(&["A"]),
                rows: Vec::new(),
                cursor_id: CURSOR_ID,
                more_rows: true,
                ..QueryResult::default()
            };
            let deadline = QueryDeadline::new(&cx, Some(QUERY_TIMEOUT));
            let mut stream =
                OwnedRowStream::from_first_page(Some(connection), cx, 1, deadline, first);

            let failed = poll_fn(|task_cx| Pin::new(&mut stream).poll_next(task_cx)).await;
            assert!(
                matches!(failed, Some(Err(Error::CallTimeout(40)))),
                "in-flight page must recover and surface CallTimeout, got {failed:?}"
            );
            let connection = stream.into_connection().await?;
            assert!(!connection.in_use_cursors.contains(&CURSOR_ID));
            assert!(
                connection
                    .statement_cache
                    .iter()
                    .all(|entry| entry.cursor_id != CURSOR_ID),
                "recovered in-flight timeout must evict the uncertain cached cursor"
            );
            assert_eq!(
                connection
                    .cursors_to_close
                    .iter()
                    .filter(|cursor_id| **cursor_id == CURSOR_ID)
                    .count(),
                1,
                "recovered in-flight timeout must queue exactly one close"
            );
            Ok::<_, Error>(())
        })?;

        server.join().expect("server thread joins")?;
        Ok(())
    }

    #[test]
    fn inflight_continuation_into_connection_cancels_and_returns_a_clean_connection() -> Result<()>
    {
        const CURSOR_ID: u32 = 85;
        const INFLIGHT_BODY: &[u8] = &[0xd1, 0xa1, 0xb1];
        const CANCEL_ERROR: &[u8] = &[0x04, 0x01, 0x0d];
        const FRESH_BODY: &[u8] = &[0x07, 0x05, 0x0c];

        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let (fetch_seen_tx, fetch_seen_rx) = std::sync::mpsc::channel();
        let server = thread::spawn(move || -> std::io::Result<()> {
            let (mut socket, _) = listener.accept()?;
            socket.set_read_timeout(Some(Duration::from_secs(2)))?;

            let (fetch_type, _) = read_packet(&mut socket)?;
            assert_eq!(fetch_type, TNS_PACKET_TYPE_DATA, "page 2 must start");
            fetch_seen_tx
                .send(())
                .expect("client waits until the continuation is in flight");

            let (break_type, break_body) = read_packet(&mut socket)?;
            assert_eq!(break_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(break_body, [1, 0, crate::TNS_MARKER_TYPE_BREAK]);

            // A pending fetch may have already received part of its own
            // response when cancellation starts. It must never be interpreted
            // as the next operation's response after reclamation.
            socket.write_all(&data_packet(INFLIGHT_BODY))?;
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_BREAK))?;
            let (reset_type, reset_body) = read_packet(&mut socket)?;
            assert_eq!(reset_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(reset_body, [1, 0, crate::TNS_MARKER_TYPE_RESET]);
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_RESET))?;
            socket.write_all(&data_packet(CANCEL_ERROR))?;
            socket.flush()?;

            let (fresh_type, _) = read_packet(&mut socket)?;
            assert_eq!(
                fresh_type, TNS_PACKET_TYPE_DATA,
                "the reclaimed connection sends its new request only after the drain"
            );
            socket.write_all(&data_packet(FRESH_BODY))?;
            socket.flush()?;
            Ok(())
        });

        let runtime = crate::build_io_runtime()?;
        runtime.block_on(async {
            let cx = Cx::current().expect("runtime installs an ambient Cx");
            let socket = TcpStream::connect(addr).await?;
            let (read, write) = crate::transport::plain_split(socket);
            let mut connection = crate::tests::loopback_connection(read, write);
            connection.in_use_cursors.insert(CURSOR_ID);
            let first = QueryResult {
                columns: cols(&["A"]),
                rows: Vec::new(),
                cursor_id: CURSOR_ID,
                more_rows: true,
                ..QueryResult::default()
            };
            let deadline = QueryDeadline::new(&cx, None);
            let mut stream =
                OwnedRowStream::from_first_page(Some(connection), cx.clone(), 1, deadline, first);

            let mut task_cx = Context::from_waker(Waker::noop());
            assert!(
                matches!(Pin::new(&mut stream).poll_next(&mut task_cx), Poll::Pending),
                "the continuation must be pending before reclamation"
            );
            fetch_seen_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("the server observed the in-flight continuation");

            let mut connection = stream.into_connection().await?;
            assert!(
                !connection.in_use_cursors.contains(&CURSOR_ID),
                "reclamation releases the abandoned cursor"
            );
            let sdu = connection.sdu;
            connection.core.send_data_packet(&cx, b"fresh", sdu).await?;
            let response = connection.core.read_data_response(&cx).await?;
            assert_eq!(
                response, FRESH_BODY,
                "the reclaimed connection reads only its own fresh response"
            );
            Ok::<_, Error>(())
        })?;

        server.join().expect("server thread joins")?;
        Ok(())
    }

    #[test]
    fn inflight_continuation_reclaims_after_stream_context_is_cancelled() -> Result<()> {
        const CURSOR_ID: u32 = 86;
        const INFLIGHT_BODY: &[u8] = &[0xd2, 0xa2, 0xb2];
        const CANCEL_ERROR: &[u8] = &[0x04, 0x01, 0x0d];

        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let (fetch_seen_tx, fetch_seen_rx) = std::sync::mpsc::channel();
        let server = thread::spawn(move || -> std::io::Result<()> {
            let (mut socket, _) = listener.accept()?;
            socket.set_read_timeout(Some(Duration::from_secs(2)))?;

            let (fetch_type, _) = read_packet(&mut socket)?;
            assert_eq!(fetch_type, TNS_PACKET_TYPE_DATA, "page 2 must start");
            fetch_seen_tx.send(()).expect("client waits for the fetch");

            let (break_type, break_body) = read_packet(&mut socket)?;
            assert_eq!(break_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(break_body, [1, 0, crate::TNS_MARKER_TYPE_BREAK]);
            socket.write_all(&data_packet(INFLIGHT_BODY))?;
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_BREAK))?;
            let (reset_type, reset_body) = read_packet(&mut socket)?;
            assert_eq!(reset_type, crate::TNS_PACKET_TYPE_MARKER);
            assert_eq!(reset_body, [1, 0, crate::TNS_MARKER_TYPE_RESET]);
            socket.write_all(&marker_packet(crate::TNS_MARKER_TYPE_RESET))?;
            socket.write_all(&data_packet(CANCEL_ERROR))?;

            socket.flush()?;
            Ok(())
        });

        let runtime = crate::build_io_runtime()?;
        runtime.block_on(async {
            let cx = Cx::current().expect("runtime installs an ambient Cx");
            let socket = TcpStream::connect(addr).await?;
            let (read, write) = crate::transport::plain_split(socket);
            let mut connection = crate::tests::loopback_connection(read, write);
            connection.in_use_cursors.insert(CURSOR_ID);
            let first = QueryResult {
                columns: cols(&["A"]),
                rows: Vec::new(),
                cursor_id: CURSOR_ID,
                more_rows: true,
                ..QueryResult::default()
            };
            let deadline = QueryDeadline::new(&cx, None);
            let mut stream =
                OwnedRowStream::from_first_page(Some(connection), cx.clone(), 1, deadline, first);

            let mut task_cx = Context::from_waker(Waker::noop());
            assert!(matches!(
                Pin::new(&mut stream).poll_next(&mut task_cx),
                Poll::Pending
            ));
            fetch_seen_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("the server observed the in-flight continuation");

            cx.cancel_fast(CancelKind::User);
            let connection = stream.into_connection().await?;
            assert!(!connection.in_use_cursors.contains(&CURSOR_ID));
            assert_eq!(
                connection.core.recovery.phase(),
                crate::SessionRecoveryPhase::Ready,
                "reclamation must leave the wire clean even when the stream Cx is cancelled"
            );
            Ok::<_, Error>(())
        })?;

        server.join().expect("server thread joins")?;
        Ok(())
    }

    #[test]
    fn buffered_rows_yield_in_order_then_terminate() {
        with_cx(|cx| {
            let result = QueryResult {
                columns: cols(&["A", "B"]),
                rows: vec![text_row(&["1", "x"]), text_row(&["2", "y"])],
                cursor_id: 7,
                more_rows: false,
                ..QueryResult::default()
            };
            let mut stream = offline_stream(cx, result);

            assert_eq!(stream.columns().len(), 2);
            let drained = drain_buffered(&mut stream);
            assert_eq!(drained.len(), 2, "both buffered rows yield");
            assert_eq!(drained[0].as_ref().unwrap(), &text_row(&["1", "x"]));
            assert_eq!(drained[1].as_ref().unwrap(), &text_row(&["2", "y"]));
            // Cursor released exactly once on drain; a second poll stays None.
            assert_eq!(stream.cursor_id, 0, "cursor released on full drain");
            assert!(matches!(stream.state, OwnedRowStreamState::Done));
        });
    }

    #[test]
    fn empty_single_page_yields_no_rows() {
        with_cx(|cx| {
            let result = QueryResult {
                columns: cols(&["A"]),
                rows: Vec::new(),
                cursor_id: 0,
                more_rows: false,
                ..QueryResult::default()
            };
            let mut stream = offline_stream(cx, result);
            assert!(drain_buffered(&mut stream).is_empty());
            assert!(matches!(stream.state, OwnedRowStreamState::Done));
        });
    }

    #[test]
    fn first_page_seeds_duplicate_column_continuation() {
        with_cx(|cx| {
            let result = QueryResult {
                columns: cols(&["A", "B"]),
                rows: vec![text_row(&["1", "x"]), text_row(&["2", "y"])],
                cursor_id: 7,
                more_rows: true,
                ..QueryResult::default()
            };
            let stream = offline_stream(cx, result);
            // Seed is the LAST row of the first page, independent of the buffer.
            assert_eq!(stream.previous_row, Some(text_row(&["2", "y"])));
        });
    }

    #[test]
    fn empty_continuation_page_keeps_previous_seed() {
        with_cx(|cx| {
            let first = QueryResult {
                columns: cols(&["A"]),
                rows: vec![text_row(&["seed"])],
                cursor_id: 7,
                more_rows: true,
                ..QueryResult::default()
            };
            let mut stream = offline_stream(cx, first);
            assert_eq!(stream.previous_row, Some(text_row(&["seed"])));

            // An empty continuation page (still more rows) must NOT clobber the
            // duplicate-column seed — the ORA-1403 confirmation-fetch shape.
            stream.apply_page(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                cursor_id: 0,
                more_rows: true,
                ..QueryResult::default()
            });
            assert_eq!(
                stream.previous_row,
                Some(text_row(&["seed"])),
                "empty page keeps the previous seed"
            );
            assert!(matches!(stream.state, OwnedRowStreamState::Buffered(ref b) if b.is_empty()));

            // A non-empty page refreshes the seed to ITS last row.
            stream.apply_page(QueryResult {
                columns: Vec::new(),
                rows: vec![text_row(&["p2a"]), text_row(&["p2b"])],
                cursor_id: 0,
                more_rows: false,
                ..QueryResult::default()
            });
            assert_eq!(stream.previous_row, Some(text_row(&["p2b"])));
        });
    }

    #[test]
    fn apply_page_adopts_redescribed_cursor_and_columns() {
        with_cx(|cx| {
            let first = QueryResult {
                columns: cols(&["A"]),
                rows: vec![text_row(&["1"])],
                cursor_id: 7,
                more_rows: true,
                ..QueryResult::default()
            };
            let mut stream = offline_stream(cx, first);
            assert_eq!(stream.cursor_id, 7);

            // A mid-paging DESCRIBE re-shapes the cursor: new id + wider columns.
            stream.apply_page(QueryResult {
                columns: cols(&["A", "B"]),
                rows: vec![text_row(&["2", "z"])],
                cursor_id: 9,
                more_rows: false,
                ..QueryResult::default()
            });
            assert_eq!(stream.cursor_id, 9, "adopts re-described cursor id");
            assert_eq!(stream.columns().len(), 2, "adopts re-described columns");
            assert!(!stream.more_rows);
        });
    }

    #[test]
    fn into_connection_on_poisoned_stream_errors() {
        let runtime = crate::build_io_runtime().expect("io runtime builds");
        runtime.block_on(async {
            let cx = Cx::current().expect("block_on installs an ambient Cx");
            let result = QueryResult {
                columns: cols(&["A"]),
                rows: vec![text_row(&["1"])],
                cursor_id: 7,
                more_rows: false,
                ..QueryResult::default()
            };
            // connection: None models the offline-only impossible state.
            let stream = offline_stream(cx, result);
            let err = stream.into_connection().await.unwrap_err();
            assert!(matches!(err, Error::ConnectionClosed(_)));
        });
    }

    #[test]
    fn fetch_without_connection_poisons_cleanly() {
        with_cx(|cx| {
            // A stream that reports more rows but holds no connection: the first
            // buffered row yields, then the next poll must surface a clean error
            // (not panic) and leave the stream poisoned/terminated.
            let result = QueryResult {
                columns: cols(&["A"]),
                rows: vec![text_row(&["only"])],
                cursor_id: 7,
                more_rows: true,
                ..QueryResult::default()
            };
            let mut stream = offline_stream(cx, result);
            let mut stream = pin!(&mut stream);
            let mut task_cx = Context::from_waker(Waker::noop());

            let first = stream.as_mut().poll_next(&mut task_cx);
            assert!(matches!(first, Poll::Ready(Some(Ok(_)))));

            let second = stream.as_mut().poll_next(&mut task_cx);
            match second {
                Poll::Ready(Some(Err(Error::ConnectionClosed(_)))) => {}
                other => panic!("expected clean ConnectionClosed, got {other:?}"),
            }
            // Terminal thereafter.
            assert!(matches!(
                stream.as_mut().poll_next(&mut task_cx),
                Poll::Ready(None)
            ));
        });
    }
}
