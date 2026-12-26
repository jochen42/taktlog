// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_commands/src/write.rs.
// Licence: MIT OR Apache-2.0. The port removed `--no-sync`: taktlog always waits for the disks. `cli/mod.rs` lists the differences.
// The port also changed: the line protocol is one argument, not a list of arguments.
//! `taktlog write`.

use super::DatabaseArgs;
use bytes::{Bytes, BytesMut};
use futures::{
    Stream, StreamExt,
    stream::{self, BoxStream},
};
use influxdb3_client::Precision;
use std::ops::AddAssign;
use std::{
    fs,
    io::{IsTerminal, Read, stdin},
    pin::Pin,
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};
use tokio::io;

/// Default per-request body size cap. Matches the server's default
/// `--max-http-request-size` so a `write` command piped from a generator
/// that produces a stream larger than 10 MiB still succeeds out of the box.
const DEFAULT_MAX_REQUEST_SIZE: usize = 10 * 1024 * 1024;

/// Size of each blocking `read()` from the input source (file / stdin).
const READ_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Client(#[from] influxdb3_client::Error),

    #[error("error reading file: {0}")]
    Io(#[from] io::Error),

    #[error("No input from stdin detected, no string was passed in, and no file path was given")]
    NoInput,

    #[error("no line protocol string provided")]
    NoLine,
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, clap::Args)]
pub struct WriteArgs {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The URL of the node for writes. It has priority over `--host`.
    #[arg(long, env = "TAKTLOG_WRITE_HOST_URL")]
    write_host: Option<String>,

    /// Read the line protocol from this file.
    #[arg(short = 'f', long = "file")]
    file_path: Option<String>,

    /// Write the correct lines also when other lines have an error.
    #[arg(long = "accept-partial")]
    accept_partial_writes: bool,

    /// Compress the requests with gzip.
    #[arg(long)]
    gzip: bool,

    /// The maximum size of one request in bytes. The command divides a larger input at the
    /// end of a line. The default is the default limit of a node.
    #[arg(long, default_value_t = DEFAULT_MAX_REQUEST_SIZE, value_parser = parse_nonzero_usize)]
    max_request_size: usize,

    /// The number of requests at the same time. With more than 1, the node can get the
    /// lines in a different order. Use 1 if the input has a key more than one time.
    #[arg(long, default_value_t = 32, value_parser = parse_nonzero_usize)]
    max_concurrent_requests: usize,

    /// Do not write the progress to stderr.
    #[arg(long, short = 'q')]
    quiet: bool,

    /// The precision of the timestamps: auto, ns, us, ms, or s.
    #[arg(short = 'p', long)]
    precision: Option<Precision>,

    /// The line protocol in quotation marks. Without it and without `--file`, the command
    /// reads stdin.
    line_protocol: Option<String>,
}

pub async fn run(mut config: WriteArgs) -> anyhow::Result<()> {
    // Prepare to read data into aligned line protocol chunks
    let chunks = WriteChunkStream::new(config.stream(), config.max_request_size);

    let connection = &config.database.connection;
    let client = match &config.write_host {
        Some(host_url) => connection.client_for(host_url)?,
        None => connection.client()?,
    };
    let database_name = config.database.database_name.clone();

    // Send each chunk and generate metrics using a stream so we can run them in
    // parallel via `buffer_unordered`.
    let max_concurrent_requests = config.max_concurrent_requests;
    let mut result_stream = chunks
        .map(|chunk| async {
            let chunk = chunk?;
            let mut req = client.api_v3_write_lp(&database_name);
            if let Some(precision) = config.precision {
                req = req.precision(precision);
            }
            if config.accept_partial_writes {
                req = req.accept_partial(true);
            }
            if config.gzip {
                req = req.with_gzip(true);
            }
            let chunk_metrics = Metrics::from_write(&chunk);
            req.body(chunk).send().await?;
            Ok::<_, Error>(chunk_metrics)
        })
        // Note: Uses concurrent I/O, not multiple tasks (cores): once an HTTP
        // request is made, the next is prepared while waiting for the first to
        // finish. Don't even try to use multiple cores in parallel, as
        // preparing requests is mostly copying bytes around, and wasn't a
        // bottleneck in local testing.
        //
        // Note 2: *unordered* client writes as writes are not ordered on server
        .buffer_unordered(max_concurrent_requests);

    // Drain the stream, checking for errors and reporting metrics
    let start = Instant::now();
    let mut total_metrics = Metrics::new();
    while let Some(metrics) = result_stream.next().await.transpose()? {
        total_metrics += metrics;
        if !config.quiet {
            eprintln!("  {}", total_metrics.report(start.elapsed()));
        }
    }

    Ok(())
}

impl WriteArgs {
    /// Return the input line protocol as an async stream bytes chunks.
    ///
    /// Note that the chunks are arbitrarily aligned.
    /// Splitting at line boundaries is handled downstream by
    /// [`WriteChunkStream`].
    fn stream(&mut self) -> BoxStream<'static, Result<Bytes>> {
        if let Some(line) = self.line_protocol.take() {
            if line.is_empty() {
                return stream::iter(vec![Err(Error::NoLine)]).boxed();
            }
            stream::iter(vec![Ok(Bytes::from(line))]).boxed()
        } else if let Some(file_path) = self.file_path.as_ref() {
            let file = match fs::File::open(file_path) {
                Ok(file) => file,
                Err(e) => return stream::iter(vec![Err(Error::Io(e))]).boxed(),
            };
            read_as_stream(file)
        } else {
            let stdin = stdin();
            // Checks if stdin has had data passed to it via a pipe
            if stdin.is_terminal() {
                return stream::iter(vec![Err(Error::NoInput)]).boxed();
            }
            read_as_stream(stdin)
        }
    }
}

/// Adapt a blocking `Read` source into an async `Stream<Item = Result<Bytes>>`.
///
/// A single dedicated `spawn_blocking` task owns the reader and feeds buffers
/// through a bounded mpsc channel;
fn read_as_stream<R: Read + Send + 'static>(mut r: R) -> BoxStream<'static, Result<Bytes>> {
    // use 2 so we have a small buffer
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(2);
    tokio::task::spawn_blocking(move || {
        loop {
            let mut buffer = vec![0u8; READ_SIZE];
            match r.read(&mut buffer) {
                Ok(0) => break, // EOF
                Ok(n) => {
                    buffer.truncate(n);
                    if tx.blocking_send(Ok(Bytes::from(buffer))).is_err() {
                        // Receiver dropped: consumer cancelled, stop reading.
                        break;
                    }
                }
                Err(e) => {
                    // try to send the error back to consumer. Ignore error: if
                    // can't send consumer cancelled / no one is around to get
                    // the error.
                    let _ = tx.blocking_send(Err(Error::Io(e)));
                    break;
                }
            }
        }
    });

    stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
    .boxed()
}

/// Stream that coalesces incoming byte chunks and re-emits them as
/// line-protocol chunks of at most `max_size` bytes, always split at `\n`
/// boundaries.
///
/// A single line longer than `max_size` is emitted as one oversize chunk
/// containing that whole line; the server will return a clean error rather
/// than the chunk being silently split mid-line.
struct WriteChunkStream {
    /// Bytes that have been read from the input but not yet emitted.
    buffer: Vec<Bytes>,
    /// Maximum chunk size in bytes.
    max_size: usize,
    /// Underlying input stream.
    input: BoxStream<'static, Result<Bytes>>,
    /// True once the input stream has reported end-of-stream (or an error).
    finished: bool,
}

impl WriteChunkStream {
    fn new(input: BoxStream<'static, Result<Bytes>>, max_size: usize) -> Self {
        Self {
            buffer: vec![],
            max_size,
            input,
            finished: false,
        }
    }

    fn buffered_len(&self) -> usize {
        self.buffer.iter().map(|b| b.len()).sum()
    }

    /// Collapse the buffer into a single contiguous `Bytes`. Cheap when the
    /// buffer already has at most one element.
    fn coalesce(&mut self) -> Bytes {
        match self.buffer.len() {
            0 => Bytes::new(),
            1 => self.buffer.pop().unwrap(),
            _ => {
                let total = self.buffered_len();
                let mut out = BytesMut::with_capacity(total);
                for b in self.buffer.drain(..) {
                    out.extend_from_slice(&b);
                }
                out.freeze()
            }
        }
    }
}

impl Stream for WriteChunkStream {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let total = self.buffered_len();

            // Try to emit a chunk when either have at least max_size bytes
            // buffered, or input has ended and there is buffered data
            if total > 0 && (total >= self.max_size || self.finished) {
                let coalesced = self.coalesce();
                match next_chunk_end(&coalesced, self.max_size, self.finished) {
                    Some(end) => {
                        let chunk = coalesced.slice(..end);
                        if end < coalesced.len() {
                            self.buffer.push(coalesced.slice(end..));
                        }
                        return Poll::Ready(Some(Ok(chunk)));
                    }
                    None => {
                        // We have ≥ max_size data but no newline anywhere yet
                        // — keep reading until we find one or hit EOF.
                        self.buffer.push(coalesced);
                    }
                }
            }

            if self.finished {
                debug_assert!(self.buffer.is_empty());
                return Poll::Ready(None);
            }

            match ready!(self.input.poll_next_unpin(cx)) {
                None => self.finished = true,
                Some(Ok(b)) => {
                    if !b.is_empty() {
                        self.buffer.push(b);
                    }
                }
                Some(Err(e)) => {
                    // Abort: discard any buffered data and return the error
                    // immediately
                    self.buffer.clear();
                    self.finished = true;
                    return Poll::Ready(Some(Err(e)));
                }
            }
        }
    }
}

/// Determine how many bytes of `buf` to emit as the next chunk, or `None` if
/// more input is needed (only possible when `!finished`).
///
/// The result always falls on a `\n` boundary unless the input ends without
/// a trailing newline (in which case the final partial line is emitted).
fn next_chunk_end(buf: &[u8], max_size: usize, finished: bool) -> Option<usize> {
    if buf.is_empty() {
        return None;
    }
    let window = max_size.min(buf.len());
    // Prefer the largest line-aligned prefix <= max_size.
    if window > 0
        && let Some(nl) = buf[..window].iter().rposition(|&b| b == b'\n')
    {
        return Some(nl + 1);
    }
    // No newline within the window. Look beyond it for an oversize whole line.
    if let Some(nl) = buf.iter().position(|&b| b == b'\n') {
        return Some(nl + 1);
    }
    // No newline anywhere. If the input is finished, emit whatever's left
    // (the final line had no trailing newline). Otherwise wait for more.
    if finished { Some(buf.len()) } else { None }
}

/// Track data sent during write.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Metrics {
    chunk_count: usize,
    bytes_sent: usize,
    lines_sent: usize,
}

impl AddAssign for Metrics {
    fn add_assign(&mut self, other: Self) {
        self.chunk_count += other.chunk_count;
        self.bytes_sent += other.bytes_sent;
        self.lines_sent += other.lines_sent;
    }
}

impl Metrics {
    /// Create a new empty metrics object.
    fn new() -> Self {
        Self::default()
    }

    /// Return metrics describing a single write of the given line-protocol
    /// bytes.
    fn from_write(write: impl AsRef<[u8]>) -> Self {
        let write = write.as_ref();
        Self {
            chunk_count: 1,
            bytes_sent: write.len(),
            lines_sent: count_lines(write),
        }
    }

    /// View this `Metrics` paired with an elapsed duration for `Display`
    /// rendering: counts + throughput.
    fn report(&self, elapsed: Duration) -> MetricsReport<'_> {
        MetricsReport {
            metrics: self,
            elapsed,
        }
    }
}

/// Render `elapsed` as a humantime string with at most millisecond
/// precision (drop microseconds / nanoseconds).
///
/// For example: 1s 230ms
fn fmt_elapsed_ms(elapsed: Duration) -> humantime::FormattedDuration {
    let ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
    humantime::format_duration(Duration::from_millis(ms))
}

/// `Display` adapter that pairs a `Metrics` snapshot with an elapsed time.
struct MetricsReport<'a> {
    metrics: &'a Metrics,
    elapsed: Duration,
}

impl std::fmt::Display for MetricsReport<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let m = self.metrics;
        if m.chunk_count == 0 {
            write!(f, "no data written")?;
            return Ok(());
        }
        let request_word = if m.chunk_count == 1 {
            "request"
        } else {
            "requests"
        };
        let secs = self.elapsed.as_secs_f64().max(f64::EPSILON);
        let rps = m.chunk_count as f64 / secs;
        let lps = (m.lines_sent as f64 / secs).round() as u64;
        let bps = (m.bytes_sent as f64 / secs) as usize;
        write!(
            f,
            "{}: \
             {} {request_word} ({rps:.2} requests/sec), \
             {} lines ({lps} lines/s), \
             {} ({}/s)",
            fmt_elapsed_ms(self.elapsed),
            m.chunk_count,
            m.lines_sent,
            format_bytes(m.bytes_sent),
            format_bytes(bps),
        )
    }
}

/// Count lines in a portion of line protocol data: number of `\n` bytes, plus
/// one for any trailing partial line.
fn count_lines(write: &[u8]) -> usize {
    if write.is_empty() {
        return 0;
    }
    let newlines = write.iter().filter(|&&b| b == b'\n').count();
    if write.last() == Some(&b'\n') {
        newlines
    } else {
        newlines + 1
    }
}

/// Clap value parser for flags that require a positive (non-zero) `usize`.
///
/// `--max-request-size 0` would defeat the chunking logic, and
/// `--max-concurrent-requests 0` would stall `buffer_unordered`, so both must
/// be rejected at the CLI layer with a clear message.
fn parse_nonzero_usize(s: &str) -> std::result::Result<usize, String> {
    let v: usize = s
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;
    if v == 0 {
        Err("value must be at least 1".to_string())
    } else {
        Ok(v)
    }
}

/// A byte count as text, for example `1.50MiB`.
fn format_bytes(bytes: usize) -> String {
    const UNITS: [(usize, &str); 3] = [(1 << 30, "GiB"), (1 << 20, "MiB"), (1 << 10, "KiB")];
    match UNITS.iter().find(|(size, _)| bytes >= *size) {
        Some((size, unit)) => format!("{:.2}{unit}", bytes as f64 / *size as f64),
        None => format!("{bytes}B"),
    }
}

#[cfg(test)]
mod tests;
