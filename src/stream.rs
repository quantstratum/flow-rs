//! The live stream: one connection, its order, its losses and its return.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use std::{fmt, io};

use futures_util::{SinkExt, StreamExt};
use reqwest::Upgraded;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

use crate::client::{check_text, invalid};
use crate::decode::{Fields, Read, decode_json};
use crate::error::{Error, Result, StreamError};
use crate::http::{HttpClient, RetryPolicy};
use crate::models::{Book, Trade};

/// Without a frame for this time the connection is lost.
const SILENCE: Duration = Duration::from_secs(45);
/// The wait after a close with 4429 when no error said another one.
const TOO_MANY: Duration = Duration::from_secs(60);
/// No wait is longer, so that its end is a time that exists.
const LONGEST: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// What a stream carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Channel {
    /// Every print.
    Trades,
    /// The whole book when it changes.
    Book,
}

impl fmt::Display for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            Self::Trades => "trades",
            Self::Book => "book",
        })
    }
}

/// One stream to follow.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Subscription {
    /// What it carries.
    pub channel: Channel,
    /// Exact key of the market with its case.
    pub market: String,
}

impl Subscription {
    /// The prints of a market.
    pub fn trades(market: impl Into<String>) -> Self {
        Self {
            channel: Channel::Trades,
            market: market.into(),
        }
    }

    /// The book of a market.
    pub fn book(market: impl Into<String>) -> Self {
        Self {
            channel: Channel::Book,
            market: market.into(),
        }
    }
}

/// Prints of a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TradesData {
    /// Exact key of the market.
    pub market: String,
    /// The `sequence` counts within it.
    pub epoch: String,
    /// The place in the stream.
    pub sequence: u64,
    /// Time of the server when it sent it.
    pub generated_ms: u64,
    /// The prints. A snapshot can have none.
    pub trades: Vec<Trade>,
}

/// A whole book of a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct BookData {
    /// Exact key of the market.
    pub market: String,
    /// The `sequence` counts within it.
    pub epoch: String,
    /// The place in the stream.
    pub sequence: u64,
    /// Time of the server when it sent it.
    pub generated_ms: u64,
    /// `None` when there is no present book.
    pub book: Option<Book>,
}

/// What a stream tells, in order.
#[derive(Debug)]
#[non_exhaustive]
pub enum StreamMessage {
    /// The last prints. They replace all that you had of this market.
    TradesSnapshot(TradesData),
    /// New prints.
    TradesUpdate(TradesData),
    /// The present book. It replaces the one that you had.
    BookSnapshot(BookData),
    /// The book after a change. It replaces the one that you had.
    BookUpdate(BookData),
    /// Flow lost the venue, or a book was wrong. What came in between is not known.
    #[non_exhaustive]
    Gap {
        /// The channel of the stream.
        channel: Channel,
        /// The market of the stream.
        market: String,
        /// The start, included.
        from_ms: u64,
        /// The end, not included. `None` while it lasts: another one with the same start has it.
        to_ms: Option<u64>,
        /// Such as `interruption`. Other values can be added.
        reason: String,
    },
    /// The connection is lost and the client will try again. What you have can be old until each
    /// stream gives `Resumed` or a snapshot.
    #[non_exhaustive]
    Disconnected {
        /// Why.
        error: Error,
        /// The wait before the next try.
        retry_in: Duration,
    },
    /// After a `Disconnected`, this stream goes on and nothing was lost.
    #[non_exhaustive]
    Resumed {
        /// The channel of the stream.
        channel: Channel,
        /// The market of the stream.
        market: String,
    },
    /// The service will not take this subscription. The other ones go on.
    #[non_exhaustive]
    Refused {
        /// The channel of the stream.
        channel: Channel,
        /// The market of the stream.
        market: String,
        /// Why.
        error: StreamError,
    },
}

#[derive(Clone, Debug)]
struct Position {
    epoch: String,
    applied: u64,
}

#[derive(Debug)]
enum State {
    /// Without a snapshot.
    Waiting,
    Live(Position),
    Resuming(Position),
    Refused,
}

#[derive(Debug)]
struct Track {
    channel: Channel,
    market: String,
    name: String,
    state: State,
    /// The identifier of its last request in this connection.
    request: Option<String>,
    /// Subscribe again at this time.
    retry_at: Option<Instant>,
    failures: u32,
    /// The caller was told that the connection was lost, and nothing after it.
    lost: bool,
}

/// What belongs to one connection.
#[derive(Default)]
struct Session {
    requests: u64,
    outbox: VecDeque<String>,
    unflushed: bool,
    /// How long the client waited since the last frame.
    silence: Duration,
    retry_after_ms: Option<u64>,
    /// When it gave its first snapshot or resumed.
    good_since: Option<Instant>,
}

impl Session {
    fn ask(&mut self, track: &mut Track) {
        self.requests += 1;
        let id = self.requests.to_string();
        let request = match &track.state {
            State::Resuming(Position { epoch, applied }) => json!({
                "op": "resume", "id": id, "stream": track.name, "epoch": epoch, "after": applied,
            }),
            _ => json!({
                "op": "subscribe", "id": id,
                "channel": track.channel.to_string(), "market": track.market,
            }),
        };
        self.outbox.push_back(request.to_string());
        track.request = Some(id);
        track.retry_at = None;
    }
}

type Socket = WebSocketStream<Incoming<Upgraded>>;

/// A transport whose failed writes do not count.
///
/// The service can close while the client still sends. What it said before, and the close code, are
/// still to be read, and the end of the reading tells the loss.
struct Incoming<T>(T);

impl<T: AsyncRead + Unpin> AsyncRead for Incoming<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buffer)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Incoming<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.0).poll_write(cx, bytes));
        Poll::Ready(Ok(written.unwrap_or(bytes.len())))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let _ = ready!(Pin::new(&mut self.0).poll_flush(cx));
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

enum Link {
    New,
    Opening(Pin<Box<dyn Future<Output = Result<Socket>> + Send>>),
    Open(Box<Socket>),
    Ended,
}

/// Live streams in one connection, which returns alone after a loss.
///
/// Drop it to stop: this closes the connection. The client does not read ahead, so the service
/// closes the connection of a slow reader and the client resumes.
#[must_use = "nothing is sent before `next_message`"]
pub struct FlowStream {
    http: Arc<HttpClient>,
    tracks: Vec<Track>,
    link: Link,
    session: Session,
    opened: bool,
    failures: u32,
}

impl fmt::Debug for FlowStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowStream")
            .field("tracks", &self.tracks)
            .finish_non_exhaustive()
    }
}

impl FlowStream {
    pub(crate) fn new(http: Arc<HttpClient>, subscriptions: Vec<Subscription>) -> Result<Self> {
        if subscriptions.is_empty() {
            return Err(invalid("a stream needs a subscription"));
        }
        let mut tracks: Vec<Track> = Vec::new();
        for Subscription { channel, market } in subscriptions {
            check_text("market", &market, 64)?;
            let name = format!("{channel}:{market}");
            if tracks.iter().any(|track| track.name == name) {
                return Err(invalid(format!("the subscription {name} is repeated")));
            }
            tracks.push(Track {
                channel,
                market,
                name,
                state: State::Waiting,
                request: None,
                retry_at: None,
                failures: 0,
                lost: false,
            });
        }
        Ok(Self {
            http,
            tracks,
            link: Link::New,
            session: Session::default(),
            opened: false,
            failures: 0,
        })
    }

    /// The next message. `None` after an error, or when the service refused every subscription.
    ///
    /// The first opening has the retries and the deadline of a read. After it the client tries for
    /// ever, with one `Disconnected` for each failure. When its future is dropped no message is
    /// lost.
    ///
    /// # Errors
    ///
    /// See [`Error`]. An error is the end: the key is not valid, the first opening failed or the
    /// service broke the contract.
    pub async fn next_message(&mut self) -> Result<Option<StreamMessage>> {
        let next = self.advance().await;
        if next.is_err() {
            self.link = Link::Ended;
        }
        next
    }

    async fn advance(&mut self) -> Result<Option<StreamMessage>> {
        loop {
            match &mut self.link {
                Link::Ended => return Ok(None),
                Link::New => {
                    let http = self.http.clone();
                    self.link = Link::Opening(Box::pin(async move {
                        let upgraded = http.open_with_retries().await?;
                        Ok(socket(upgraded, http.max_body_bytes()).await)
                    }));
                }
                Link::Opening(opening) => match opening.await {
                    Ok(socket) => self.start(socket),
                    Err(error) if self.opened && passing(&error) => {
                        return Ok(Some(self.lose(error, None)));
                    }
                    Err(error) => return Err(error),
                },
                Link::Open(socket) => {
                    let now = Instant::now();
                    for track in &mut self.tracks {
                        if track.retry_at.is_some_and(|at| at <= now) {
                            self.session.ask(track);
                        }
                    }
                    let due = self.tracks.iter().filter_map(|track| track.retry_at).min();
                    match receive(socket, &mut self.session, due).await? {
                        Received::Due => {}
                        Received::Lost(error, wait) => return Ok(Some(self.lose(error, wait))),
                        Received::Value(value) => {
                            if let Some(message) = self.apply(&value)? {
                                return Ok(Some(message));
                            }
                        }
                    }
                }
            }
        }
    }

    fn start(&mut self, socket: Socket) {
        self.opened = true;
        self.session = Session::default();
        self.link = Link::Open(Box::new(socket));
        for track in &mut self.tracks {
            track.request = None;
            if !matches!(track.state, State::Refused) && track.retry_at.is_none() {
                self.session.ask(track);
            }
        }
    }

    fn lose(&mut self, error: Error, wait: Option<Duration>) -> StreamMessage {
        for track in &mut self.tracks {
            track.state = match std::mem::replace(&mut track.state, State::Waiting) {
                State::Refused => State::Refused,
                // The epoch of a book ends with its connection.
                State::Live(position) | State::Resuming(position)
                    if track.channel == Channel::Trades =>
                {
                    track.lost = true;
                    State::Resuming(position)
                }
                _ => State::Waiting,
            };
        }
        // Each opening costs a request of the quota, so a short connection does not end the growth.
        let good_since = self.session.good_since.take();
        if good_since.is_some_and(|since| since.elapsed() >= self.http.retry().cap) {
            self.failures = 0;
        }
        self.failures = self.failures.saturating_add(1);
        let retry_in = wait
            .or(error.retry_after())
            .unwrap_or_else(|| self.http.retry().wait(self.failures));
        let http = self.http.clone();
        let pause = sleep(retry_in);
        self.link = Link::Opening(Box::pin(async move {
            pause.await;
            let upgraded = timeout(http.deadline(), http.open())
                .await
                .unwrap_or(Err(Error::DeadlineExceeded(http.deadline())))?;
            Ok(socket(upgraded, http.max_body_bytes()).await)
        }));
        StreamMessage::Disconnected { error, retry_in }
    }

    fn apply(&mut self, value: &Value) -> Read<Option<StreamMessage>> {
        let f = Fields::of(value)?;
        match f.text("type")?.as_str() {
            "snapshot" => self.data(&f, true),
            "update" => self.data(&f, false),
            "gap" => self.gap(&f),
            "resumed" => self.resumed(&f),
            "error" => self.error(&f),
            "subscribed" => {
                for name in ["id", "stream", "epoch"] {
                    f.text(name)?;
                }
                Ok(None)
            }
            "heartbeat" => f.integer("generated_ms").map(|_| None),
            _ => Ok(None),
        }
    }

    fn data(&mut self, f: &Fields<'_>, snapshot: bool) -> Read<Option<StreamMessage>> {
        let (epoch, sequence) = (f.text("epoch")?, f.integer("sequence")?);
        let generated_ms = f.integer("generated_ms")?;
        let Some(track) = find(&mut self.tracks, &f.text("stream")?) else {
            return Ok(None);
        };
        let market = track.market.clone();
        let message = match track.channel {
            Channel::Trades => {
                let data = TradesData {
                    market,
                    epoch: epoch.clone(),
                    sequence,
                    generated_ms,
                    trades: f.child("data", |data| data.rows("trades", Trade::read))?,
                };
                if snapshot {
                    StreamMessage::TradesSnapshot(data)
                } else {
                    StreamMessage::TradesUpdate(data)
                }
            }
            Channel::Book => {
                let data = BookData {
                    market,
                    epoch: epoch.clone(),
                    sequence,
                    generated_ms,
                    book: f.child("data", |data| {
                        data.or_null("book", |data, name| data.child(name, Book::read))
                    })?,
                };
                if snapshot {
                    StreamMessage::BookSnapshot(data)
                } else {
                    StreamMessage::BookUpdate(data)
                }
            }
        };
        if snapshot {
            track.state = State::Live(Position {
                epoch,
                applied: sequence,
            });
            track.retry_at = None;
            track.failures = 0;
            track.lost = false;
            self.session.good_since.get_or_insert_with(Instant::now);
            return Ok(Some(message));
        }
        Ok(follows(track, &mut self.session, &epoch, sequence).then_some(message))
    }

    fn gap(&mut self, f: &Fields<'_>) -> Read<Option<StreamMessage>> {
        let (epoch, sequence) = (f.text("epoch")?, f.integer("sequence")?);
        let (from_ms, to_ms) = (f.integer("from_ms")?, f.or_null("to_ms", Fields::integer)?);
        let reason = f.text("reason")?;
        let Some(track) = find(&mut self.tracks, &f.text("stream")?) else {
            return Ok(None);
        };
        let next = follows(track, &mut self.session, &epoch, sequence);
        Ok(next.then(|| StreamMessage::Gap {
            channel: track.channel,
            market: track.market.clone(),
            from_ms,
            to_ms,
            reason,
        }))
    }

    fn resumed(&mut self, f: &Fields<'_>) -> Read<Option<StreamMessage>> {
        let id = f.text("id")?;
        f.text("epoch")?;
        f.integer("after")?;
        let Some(track) = find(&mut self.tracks, &f.text("stream")?) else {
            return Ok(None);
        };
        let State::Resuming(position) = &track.state else {
            return Ok(None);
        };
        if track.request.as_ref() != Some(&id) {
            return Ok(None);
        }
        track.state = State::Live(position.clone());
        self.session.good_since.get_or_insert_with(Instant::now);
        // A resume inside one connection is not news for the caller.
        let news = std::mem::take(&mut track.lost);
        Ok(news.then(|| StreamMessage::Resumed {
            channel: track.channel,
            market: track.market.clone(),
        }))
    }

    fn error(&mut self, f: &Fields<'_>) -> Read<Option<StreamMessage>> {
        let id = f.or_null("id", Fields::text)?;
        f.or_null("stream", Fields::text)?;
        let error = f.child("error", StreamError::read)?;
        self.session.retry_after_ms = error.retry_after_ms;
        let mut tracks = self.tracks.iter_mut();
        let Some(track) = tracks.find(|track| id.is_some() && track.request == id) else {
            return Ok(None);
        };
        track.request = None;
        track.state = State::Waiting;
        if error.code == "resume_expired" {
            return Ok(None);
        }
        if error.retryable {
            track.failures = track.failures.saturating_add(1);
            track.retry_at = Some(retry_at(&error, self.http.retry(), track.failures));
            return Ok(None);
        }
        track.state = State::Refused;
        let message = StreamMessage::Refused {
            channel: track.channel,
            market: track.market.clone(),
            error,
        };
        let mut tracks = self.tracks.iter();
        if tracks.all(|track| matches!(track.state, State::Refused)) {
            self.link = Link::Ended;
        }
        Ok(Some(message))
    }
}

fn find<'a>(tracks: &'a mut [Track], name: &str) -> Option<&'a mut Track> {
    let mut tracks = tracks.iter_mut();
    tracks.find(|track| track.name == name && !matches!(track.state, State::Refused))
}

/// If this is the next one to apply. After a hole, ask for what is missing.
fn follows(track: &mut Track, session: &mut Session, epoch: &str, sequence: u64) -> bool {
    let State::Live(position) = &mut track.state else {
        return false;
    };
    if position.epoch != epoch || sequence <= position.applied {
        return false;
    }
    if sequence == position.applied + 1 {
        position.applied = sequence;
        return true;
    }
    track.state = State::Resuming(position.clone());
    session.ask(track);
    false
}

fn retry_at(error: &StreamError, retry: RetryPolicy, failures: u32) -> Instant {
    let wait = match error.retry_after_ms {
        Some(ms) => Duration::from_millis(ms),
        None => retry.wait(failures),
    };
    Instant::now() + wait.min(LONGEST)
}

/// If another opening can work.
fn passing(error: &Error) -> bool {
    error.retryable() || matches!(error, Error::DeadlineExceeded(_))
}

async fn socket<T: AsyncRead + AsyncWrite + Unpin>(
    transport: T,
    longest: usize,
) -> WebSocketStream<Incoming<T>> {
    let config = WebSocketConfig::default()
        .max_message_size(Some(longest))
        .max_frame_size(Some(longest));
    WebSocketStream::from_raw_socket(Incoming(transport), Role::Client, Some(config)).await
}

enum Received {
    Value(Value),
    /// It is time to subscribe again.
    Due,
    /// Connect again, after this wait if there is one.
    Lost(Error, Option<Duration>),
}

/// Adds the time that the client waits, also when its future is dropped.
struct Waiting<'a> {
    silence: &'a mut Duration,
    since: Instant,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        *self.silence += self.since.elapsed();
    }
}

async fn receive<T: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<T>,
    session: &mut Session,
    due: Option<Instant>,
) -> Result<Received> {
    loop {
        let Session {
            outbox,
            unflushed,
            silence,
            ..
        } = session;
        let since = Instant::now();
        let limit = since + SILENCE.saturating_sub(*silence);
        let frame = {
            let _waiting = Waiting { silence, since };
            let next = async {
                // `Incoming` hides a failed write, and what is left to read tells the loss.
                let _ = send(socket, outbox, unflushed).await;
                socket.next().await
            };
            timeout_at(due.map_or(limit, |due| due.min(limit)), next).await
        };
        let Ok(frame) = frame else {
            if session.silence < SILENCE {
                return Ok(Received::Due);
            }
            let error = Error::Transport("no frame arrived in time".into());
            return Ok(Received::Lost(error, None));
        };
        session.silence = Duration::ZERO;
        let error = match frame {
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
            Some(Ok(Message::Close(frame))) => {
                let (code, reason) = frame.map_or((1005, String::new()), |frame| {
                    (frame.code.into(), frame.reason.to_string())
                });
                let error = Error::StreamClosed { code, reason };
                let wait = match code {
                    4400 | 4401 => return Err(error),
                    4429 => Some(
                        session
                            .retry_after_ms
                            .map_or(TOO_MANY, Duration::from_millis),
                    ),
                    _ => None,
                };
                return Ok(Received::Lost(error, wait));
            }
            Some(Ok(message)) => match decode_json(&message.into_data()) {
                Ok(value) => return Ok(Received::Value(value)),
                Err(error) => error,
            },
            Some(Err(WsError::Capacity(_))) => {
                return Err(Error::protocol("a message exceeds the size limit"));
            }
            Some(Err(error)) => Error::Transport(Box::new(error)),
            None => Error::Transport(Box::new(WsError::ConnectionClosed)),
        };
        return Ok(Received::Lost(error, None));
    }
}

/// A request leaves the outbox only when the socket has it, so a dropped future loses none.
async fn send<T: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<T>,
    outbox: &mut VecDeque<String>,
    unflushed: &mut bool,
) -> std::result::Result<(), WsError> {
    while let Some(request) = outbox.front() {
        socket.feed(Message::text(request.as_str())).await?;
        outbox.pop_front();
        *unflushed = true;
    }
    if *unflushed {
        socket.flush().await?;
        *unflushed = false;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failed_write_does_not_hide_what_came_before_the_close() {
        let error = r#"{"type":"error"}"#.as_bytes();
        let length = u8::try_from(error.len()).unwrap();
        // A ping, whose answer fails too, then an error and a close with 4429.
        let frames = [&[0x89, 0, 0x81, length], error, &[0x88, 2, 0x11, 0x4d]].concat();
        for requests in [vec![], vec!["{}".to_owned(), "{}".to_owned()]] {
            let (broken, other_end) = tokio::io::duplex(1);
            drop(other_end);
            let mut socket = socket(tokio::io::join(&frames[..], broken), 1_000).await;
            let mut session = Session::default();
            session.outbox.extend(requests);

            let first = receive(&mut socket, &mut session, None).await.unwrap();
            assert!(matches!(first, Received::Value(value) if value["type"] == "error"));
            let last = receive(&mut socket, &mut session, None).await.unwrap();
            let Received::Lost(Error::StreamClosed { code, .. }, wait) = last else {
                panic!("the close was not read");
            };
            assert_eq!((code, wait), (4429, Some(TOO_MANY)));
        }
    }
}
