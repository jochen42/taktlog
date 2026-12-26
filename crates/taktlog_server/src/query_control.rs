// New in taktlog. This file has no upstream source.
//! The control of one running query: the maximum duration, the query guard, and the log line
//! for a failed query.
//!
//! The HTTP query routes and the Flight service use the same types. Thus the two protocols
//! have the same behaviour.
//!
//! # Life of one query
//!
//! 1. The server calls [`QueryControl::start`] before it plans the query. This call reads the
//!    current [`QueryTimeout`] and calls the [`QueryGuardFn`]. The result is a
//!    [`QueryContext`].
//! 2. The server plans the query inside [`QueryContext::with_deadline`].
//! 3. The server gives the result stream to [`QueryContext::guard_stream`]. A task then owns
//!    the stream and the context. The task stops at the deadline, at the first error, at the
//!    end of the stream, or when the client goes away. The task does not depend on the client.
//!    A client that reads slowly cannot keep a query alive after the deadline.
//! 4. The task drops the stream first and the query guard second.

use futures::{Stream, StreamExt};
use metric::{Registry, U64Counter};
use observability_deps::tracing::{debug, warn};
use std::fmt::{Debug, Display};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

/// The name of the counter for queries that reached the maximum duration.
///
/// The Prometheus exporter adds the suffix `_total` to each counter. Thus the name in the
/// output of `/metrics` is `taktlog_query_timeouts_total`.
pub const QUERY_TIMEOUTS_METRIC: &str = "taktlog_query_timeouts";

/// The number of result chunks that can wait between the query task and the response.
const STREAM_CHANNEL_CAPACITY: usize = 2;

/// The maximum duration of one query.
///
/// The value can change while the server runs. All clones share one value. A change applies to
/// the queries that start after it. A query that runs keeps the limit that it started with.
///
/// The duration starts when the server starts the query. It includes the time in which the
/// client reads the result.
#[derive(Debug, Clone)]
pub struct QueryTimeout(Arc<AtomicU64>);

impl QueryTimeout {
    /// Makes a limit. A duration of zero means that there is no limit.
    pub fn new(limit: Duration) -> Self {
        Self(Arc::new(AtomicU64::new(Self::to_millis(limit))))
    }

    /// Makes a value that sets no limit.
    pub fn disabled() -> Self {
        Self::new(Duration::ZERO)
    }

    /// Changes the limit. A duration of zero removes the limit.
    ///
    /// The resolution is one millisecond. A duration between zero and one millisecond becomes
    /// one millisecond.
    pub fn set(&self, limit: Duration) {
        self.0.store(Self::to_millis(limit), Ordering::Relaxed);
    }

    /// Returns the current limit. `None` means that there is no limit.
    pub fn get(&self) -> Option<Duration> {
        match self.0.load(Ordering::Relaxed) {
            0 => None,
            millis => Some(Duration::from_millis(millis)),
        }
    }

    fn to_millis(limit: Duration) -> u64 {
        if limit.is_zero() {
            0
        } else {
            u64::try_from(limit.as_millis()).unwrap_or(u64::MAX).max(1)
        }
    }
}

impl Default for QueryTimeout {
    fn default() -> Self {
        Self::disabled()
    }
}

/// The protocol of a query. It is a label in the log and in the metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protocol {
    Http,
    Flight,
}

impl Protocol {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Flight => "flight",
        }
    }
}

/// The parts of the query control that all queries share.
#[derive(Clone)]
pub(crate) struct QueryControl {
    timeout: QueryTimeout,
    http_timeouts: U64Counter,
    flight_timeouts: U64Counter,
}

impl Debug for QueryControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryControl")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl QueryControl {
    pub(crate) fn new(metrics: &Registry, timeout: QueryTimeout) -> Self {
        let counter = metrics.register_metric::<U64Counter>(
            QUERY_TIMEOUTS_METRIC,
            "The number of queries that the server stopped because they reached the maximum duration",
        );
        Self {
            timeout,
            http_timeouts: counter.recorder(&[("protocol", Protocol::Http.as_str())]),
            flight_timeouts: counter.recorder(&[("protocol", Protocol::Flight.as_str())]),
        }
    }

    pub(crate) fn with_timeout(mut self, timeout: QueryTimeout) -> Self {
        self.timeout = timeout;
        self
    }

    /// Starts the control of one query. Call this before planning.
    pub(crate) fn start(&self, protocol: Protocol) -> QueryContext {
        let limit = self.timeout.get();
        QueryContext {
            protocol,
            database: None,
            query_text: None,
            limit,
            deadline: limit.and_then(|limit| Instant::now().checked_add(limit)),
            timeouts: match protocol {
                Protocol::Http => self.http_timeouts.clone(),
                Protocol::Flight => self.flight_timeouts.clone(),
            },
        }
    }
}

/// The query reached its maximum duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimedOut(pub(crate) Duration);

impl TimedOut {
    /// Returns the maximum duration that the query reached.
    pub fn limit(&self) -> Duration {
        self.0
    }
}

impl Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the query reached the maximum duration of {}",
            humantime::format_duration(self.0)
        )
    }
}

/// The reason why the server stopped a result stream that had no error of its own.
#[derive(Debug, Clone, Copy)]
pub(crate) enum StreamAbort {
    /// The query reached its maximum duration.
    Timeout(TimedOut),
    /// The task that owns the result stream ended without a result. This is a fault in the
    /// server, for example a panic in the task.
    Lost,
}

impl Display for StreamAbort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout(timed_out) => Display::fmt(timed_out, f),
            Self::Lost => write!(f, "the query task stopped before the end of the result"),
        }
    }
}

/// The control of one query.
pub(crate) struct QueryContext {
    protocol: Protocol,
    database: Option<String>,
    query_text: Option<String>,
    limit: Option<Duration>,
    deadline: Option<Instant>,
    timeouts: U64Counter,
}

impl Debug for QueryContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryContext")
            .field("protocol", &self.protocol)
            .field("database", &self.database)
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl QueryContext {
    /// Sets the database for the log lines.
    pub(crate) fn set_database(&mut self, database: impl Into<String>) {
        self.database = Some(database.into());
    }

    /// Sets the query text. It is only written at the DEBUG level.
    pub(crate) fn set_query_text(&mut self, query_text: impl Into<String>) {
        self.query_text = Some(query_text.into());
    }

    fn database(&self) -> &str {
        self.database.as_deref().unwrap_or("")
    }

    /// Writes the one WARN line for a query that failed in planning or in execution.
    ///
    /// The line has the database, the protocol and the error. It does not have the query text.
    /// The query text goes to a second line at the DEBUG level.
    pub(crate) fn log_failed(
        protocol: Protocol,
        database: &str,
        query_text: Option<&str>,
        error: &dyn Display,
    ) {
        warn!(database, protocol = protocol.as_str(), %error, "query failed");
        if let Some(query_text) = query_text {
            debug!(
                database,
                protocol = protocol.as_str(),
                query = %query_text,
                "text of the failed query"
            );
        }
    }

    /// Writes the one WARN line for this query. See [`Self::log_failed`].
    pub(crate) fn failed(&self, error: &dyn Display) {
        Self::log_failed(
            self.protocol,
            self.database(),
            self.query_text.as_deref(),
            error,
        );
    }

    /// Counts a query that reached the maximum duration and writes the one WARN line for it.
    pub(crate) fn timed_out(&self) -> TimedOut {
        let timed_out = TimedOut(self.limit.unwrap_or_default());
        self.timeouts.inc(1);
        self.failed(&timed_out);
        timed_out
    }

    /// Runs `future` until the deadline of the query.
    ///
    /// At the deadline this function drops `future`, counts the timeout and writes the WARN
    /// line. The caller writes the WARN line for an error that `future` returns.
    pub(crate) async fn with_deadline<F: Future>(&self, future: F) -> Result<F::Output, TimedOut> {
        match self.until_deadline(future).await {
            Some(output) => Ok(output),
            None => Err(self.timed_out()),
        }
    }

    /// Runs `future` until the deadline of the query. `None` means that the deadline came
    /// first. Then `future` is dropped.
    ///
    /// This function does not count the timeout and does not write the WARN line. The caller
    /// must call [`Self::timed_out`] for the result `None`.
    pub(crate) async fn until_deadline<F: Future>(&self, future: F) -> Option<F::Output> {
        match self.deadline {
            None => Some(future.await),
            Some(deadline) => tokio::time::timeout_at(deadline, future).await.ok(),
        }
    }

    /// Gives the result stream of the query to a task and returns the stream of its output.
    ///
    /// The task ends the output with an error when the stream fails or reaches the deadline.
    /// `on_abort` makes the error value for an end that the stream did not cause itself.
    ///
    /// The returned stream never ends without an error unless `stream` ended without an error.
    pub(crate) fn guard_stream<S, T, E>(
        self,
        stream: S,
        on_abort: fn(StreamAbort) -> E,
    ) -> impl Stream<Item = Result<T, E>> + Send + 'static
    where
        S: Stream<Item = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: Display + Send + 'static,
    {
        let (tx, rx) = mpsc::channel::<StreamMessage<T, E>>(STREAM_CHANNEL_CAPACITY);
        tokio::spawn(run_stream(self, stream, tx, on_abort));

        futures::stream::unfold(Some(rx), move |rx| async move {
            let mut rx = rx?;
            match rx.recv().await {
                Some(StreamMessage::Item(item)) => Some((Ok(item), Some(rx))),
                Some(StreamMessage::Done) => None,
                Some(StreamMessage::Abort(error)) => Some((Err(error), None)),
                // The task did not say that the stream is complete. Do not end the response
                // as if it was complete.
                None => Some((Err(on_abort(StreamAbort::Lost)), None)),
            }
        })
    }
}

enum StreamMessage<T, E> {
    Item(T),
    /// The stream is complete.
    Done,
    /// The stream stopped with an error.
    Abort(E),
}

enum StreamEnd<E> {
    Done,
    ClientGone,
    Timeout,
    Failed(E),
}

async fn run_stream<S, T, E>(
    ctx: QueryContext,
    stream: S,
    tx: mpsc::Sender<StreamMessage<T, E>>,
    on_abort: fn(StreamAbort) -> E,
) where
    S: Stream<Item = Result<T, E>> + Send + 'static,
    E: Display,
{
    let mut stream = Box::pin(stream);
    let deadline = sleep_until(ctx.deadline);
    tokio::pin!(deadline);

    let end = loop {
        let item = tokio::select! {
            biased;
            _ = tx.closed() => break StreamEnd::ClientGone,
            _ = &mut deadline => break StreamEnd::Timeout,
            item = stream.next() => item,
        };
        match item {
            None => break StreamEnd::Done,
            Some(Err(error)) => break StreamEnd::Failed(error),
            Some(Ok(item)) => {
                // The client can be slow. The deadline applies also while the task waits for
                // space in the channel.
                tokio::select! {
                    biased;
                    _ = &mut deadline => break StreamEnd::Timeout,
                    sent = tx.send(StreamMessage::Item(item)) => {
                        if sent.is_err() {
                            break StreamEnd::ClientGone;
                        }
                    }
                }
            }
        }
    };

    // The stream goes first. The query guard in `ctx` must live longer than the stream.
    drop(stream);

    let last_message = match end {
        StreamEnd::Done => Some(StreamMessage::Done),
        StreamEnd::ClientGone => {
            debug!(
                database = ctx.database(),
                protocol = ctx.protocol.as_str(),
                "the client dropped the response before the end of the result"
            );
            None
        }
        StreamEnd::Timeout => Some(StreamMessage::Abort(on_abort(StreamAbort::Timeout(
            ctx.timed_out(),
        )))),
        StreamEnd::Failed(error) => {
            ctx.failed(&error);
            Some(StreamMessage::Abort(error))
        }
    };

    // The query ended. Drop the query guard now. The last message can wait for a slow client.
    drop(ctx);

    if let Some(last_message) = last_message {
        // An error here means that the client went away. There is nothing more to do.
        let _ = tx.send(last_message).await;
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;

    fn control(limit: Duration) -> (QueryControl, Arc<Registry>) {
        let registry = Arc::new(Registry::new());
        let control = QueryControl::new(&registry, QueryTimeout::new(limit));
        (control, registry)
    }

    /// Gives the stream a reference, which shows if the stream is alive.
    fn tracked<S: Stream>(input: S) -> (impl Stream<Item = S::Item>, Arc<()>) {
        let live = Arc::new(());
        let inside = Arc::clone(&live);
        let input = input.inspect(move |_| {
            let _ = &inside;
        });
        (input, live)
    }

    fn abort_text(abort: StreamAbort) -> String {
        abort.to_string()
    }

    fn timeouts(registry: &Registry, protocol: &'static str) -> u64 {
        registry
            .get_instrument::<metric::Metric<U64Counter>>(QUERY_TIMEOUTS_METRIC)
            .expect("the counter is registered")
            .get_observer(&metric::Attributes::from(&[("protocol", protocol)]))
            .expect("the protocol has a recorder")
            .fetch()
    }

    async fn wait_for_drop(live: &Arc<()>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(live) != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the server drops the result of the query");
    }

    #[test]
    fn timeout_value_can_change() {
        let timeout = QueryTimeout::new(Duration::from_secs(30));
        let clone = timeout.clone();
        assert_eq!(timeout.get(), Some(Duration::from_secs(30)));

        clone.set(Duration::from_millis(250));
        assert_eq!(timeout.get(), Some(Duration::from_millis(250)));

        clone.set(Duration::ZERO);
        assert_eq!(timeout.get(), None);
        assert_eq!(QueryTimeout::disabled().get(), None);
        assert_eq!(QueryTimeout::default().get(), None);

        // A value below the resolution does not become "no limit".
        clone.set(Duration::from_micros(10));
        assert_eq!(timeout.get(), Some(Duration::from_millis(1)));
    }

    #[tokio::test]
    async fn complete_stream_passes_and_the_server_drops_it() {
        let (control, registry) = control(Duration::from_secs(60));
        let ctx = control.start(Protocol::Http);

        let (input, live) = tracked(futures::stream::iter([Ok::<_, String>(1), Ok(2), Ok(3)]));
        let output: Vec<i32> = ctx
            .guard_stream(input, abort_text)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(output, [1, 2, 3]);

        wait_for_drop(&live).await;
        assert_eq!(timeouts(&registry, "http"), 0);
    }

    #[tokio::test]
    async fn stream_error_ends_the_output_with_that_error() {
        let (control, _registry) = control(Duration::from_secs(60));
        let ctx = control.start(Protocol::Http);

        let (input, live) = tracked(futures::stream::iter([
            Ok(1),
            Err("broken".to_string()),
            Ok(3),
        ]));
        let output: Vec<Result<i32, String>> = ctx.guard_stream(input, abort_text).collect().await;
        assert_eq!(output, [Ok(1), Err("broken".to_string())]);
        wait_for_drop(&live).await;
    }

    #[tokio::test]
    async fn deadline_stops_a_stream_that_waits() {
        let (control, registry) = control(Duration::from_millis(50));
        let ctx = control.start(Protocol::Flight);

        let (input, live) =
            tracked(futures::stream::iter([Ok::<_, String>(1)]).chain(futures::stream::pending()));
        let output: Vec<Result<i32, String>> = ctx.guard_stream(input, abort_text).collect().await;
        assert_eq!(output.len(), 2);
        assert_eq!(output[0], Ok(1));
        assert!(
            output[1]
                .as_ref()
                .unwrap_err()
                .contains("maximum duration of 50ms"),
            "{output:?}"
        );
        wait_for_drop(&live).await;
        assert_eq!(timeouts(&registry, "flight"), 1);
        assert_eq!(timeouts(&registry, "http"), 0);
    }

    /// The deadline does not depend on a client that reads.
    #[tokio::test]
    async fn deadline_stops_a_stream_that_nobody_reads() {
        let (control, registry) = control(Duration::from_millis(50));
        let ctx = control.start(Protocol::Http);

        // More items than the channel can hold.
        let (input, live) = tracked(futures::stream::iter((0..1000).map(Ok::<_, String>)));
        let output = ctx.guard_stream(input, abort_text);
        wait_for_drop(&live).await;
        assert_eq!(timeouts(&registry, "http"), 1);
        drop(output);
    }

    #[tokio::test]
    async fn dropped_output_stops_the_stream() {
        let (control, registry) = control(Duration::ZERO);
        let ctx = control.start(Protocol::Http);

        let (input, live) =
            tracked(futures::stream::iter([Ok::<_, String>(1)]).chain(futures::stream::pending()));
        let mut output = Box::pin(ctx.guard_stream(input, abort_text));
        assert_eq!(output.next().await, Some(Ok(1)));

        drop(output);
        wait_for_drop(&live).await;
        assert_eq!(timeouts(&registry, "http"), 0);
    }

    #[tokio::test]
    async fn with_deadline_stops_planning() {
        let (control, registry) = control(Duration::from_millis(20));
        let ctx = control.start(Protocol::Http);

        let result = ctx.with_deadline(std::future::pending::<()>()).await;
        assert_eq!(result.unwrap_err().0, Duration::from_millis(20));
        assert_eq!(timeouts(&registry, "http"), 1);
    }

    #[tokio::test]
    async fn no_limit_means_no_deadline() {
        let (control, _registry) = control(Duration::ZERO);
        let ctx = control.start(Protocol::Http);
        assert_eq!(ctx.with_deadline(async { 7 }).await.unwrap(), 7);
    }
}
