//! The operations of the data API.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::decode::{Fields, MAX_INTEGER, Read};
use crate::error::{Error, Result};
use crate::http::{ApiKey, HttpClient, RetryPolicy, encode};
use crate::models::{
    Book, Candle, Context, Coverage, CoverageReport, Event, EventAnswer, Funding, Market,
    MarketList, Meta, Page, Trade, Window,
};
use crate::stream::{FlowStream, Subscription};

/// The address of version 1 of the service.
pub const BASE_URL: &str = "https://flow.quantstratum.com/api/v1";

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}

pub(crate) fn check_text(name: &str, value: &str, longest: usize) -> Result<()> {
    if (1..=longest).contains(&value.chars().count()) {
        return Ok(());
    }
    Err(invalid(format!(
        "{name} must have from 1 to {longest} characters"
    )))
}

#[derive(Clone, Debug, Default)]
struct Query {
    market: Option<String>,
    kind: Option<String>,
    interval: Option<String>,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    limit: Option<u32>,
    cursor: Option<String>,
}

impl Query {
    fn of(market: impl Into<String>) -> Self {
        Self {
            market: Some(market.into()),
            ..Self::default()
        }
    }

    fn checked(&self) -> Result<Vec<(&'static str, String)>> {
        let mut query = Vec::new();
        for (name, value, longest) in [
            ("market", &self.market, 64),
            ("kind", &self.kind, 64),
            ("interval", &self.interval, 16),
            ("cursor", &self.cursor, 512),
        ] {
            if let Some(value) = value {
                check_text(name, value, longest)?;
                query.push((name, value.clone()));
            }
        }
        for (name, value) in [("from", self.from_ms), ("to", self.to_ms)] {
            if let Some(value) = value {
                if value > MAX_INTEGER {
                    return Err(invalid(format!("{name}_ms must be at most 2^53 - 1")));
                }
                query.push((name, value.to_string()));
            }
        }
        if let (Some(from), Some(to)) = (self.from_ms, self.to_ms)
            && from >= to
        {
            return Err(invalid("from_ms must be before to_ms"));
        }
        if let Some(limit) = self.limit {
            if limit == 0 {
                return Err(invalid("limit must be 1 or more"));
            }
            query.push(("limit", limit.to_string()));
        }
        Ok(query)
    }
}

/// Read only client. A clone shares the connections.
///
/// Times are UTC milliseconds and a window is `[from_ms, to_ms)`. Without them the service uses its
/// default and the answer says the window. A market key keeps its case: `ETH`, `xyz:NVDA`,
/// `spot:HYPE-USDC`.
///
/// It needs a tokio runtime with its time and its network. Drop the future of a read to cancel it.
#[derive(Clone)]
pub struct FlowClient {
    http: Arc<HttpClient>,
}

impl fmt::Debug for FlowClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowClient")
            .field("base_url", &self.http.base())
            .finish_non_exhaustive()
    }
}

/// The settings of a [`FlowClient`].
#[derive(Clone, Debug)]
#[must_use]
pub struct FlowClientBuilder {
    key: ApiKey,
    base_url: String,
    deadline: Duration,
    retry: RetryPolicy,
    max_body_bytes: usize,
}

impl FlowClientBuilder {
    /// Another base address. It must use https, except on localhost, 127.0.0.1 and ::1.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    /// The total time of one read, with every attempt and wait. 60 seconds by default.
    pub fn deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// How a read is tried again. Four attempts by default.
    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// The largest body after decompression. 32 MiB by default.
    pub fn max_body_bytes(mut self, max_body_bytes: usize) -> Self {
        self.max_body_bytes = max_body_bytes;
        self
    }

    /// Make the client.
    ///
    /// # Errors
    ///
    /// `Error::InvalidArgument` for an unsafe base address or a setting of zero, and
    /// `Error::Transport` when TLS cannot start.
    pub fn build(self) -> Result<FlowClient> {
        let http = HttpClient::new(
            &self.base_url,
            self.key,
            self.deadline,
            self.retry,
            self.max_body_bytes,
        )?;
        Ok(FlowClient {
            http: Arc::new(http),
        })
    }
}

impl FlowClient {
    /// A client with the default settings.
    ///
    /// # Errors
    ///
    /// The ones of [`FlowClientBuilder::build`].
    pub fn new(key: ApiKey) -> Result<Self> {
        Self::builder(key).build()
    }

    /// A client with other settings.
    pub fn builder(key: ApiKey) -> FlowClientBuilder {
        FlowClientBuilder {
            key,
            base_url: BASE_URL.to_owned(),
            deadline: Duration::from_secs(60),
            retry: RetryPolicy::default(),
            max_body_bytes: 32 * 1024 * 1024,
        }
    }

    /// Every market of the catalog.
    ///
    /// # Errors
    ///
    /// See [`Error`].
    pub async fn markets(&self) -> Result<MarketList> {
        self.market_list(&[]).await
    }

    /// Every market of the catalog, also the ones that the venue removed.
    ///
    /// # Errors
    ///
    /// See [`Error`].
    pub async fn markets_with_delisted(&self) -> Result<MarketList> {
        self.market_list(&[("delisted", "true".to_owned())]).await
    }

    async fn market_list(&self, query: &[(&str, String)]) -> Result<MarketList> {
        let answer = self.http.get("/markets", query).await?;
        let f = Fields::of(&answer.body)?;
        Ok(MarketList {
            meta: f.child("meta", Meta::read)?,
            catalog_ms: f.integer("catalog_ms")?,
            markets: f.rows("markets", Market::read)?,
            limits: answer.limits,
        })
    }

    /// What Flow recorded of one market: trades, book and contexts.
    pub fn coverage(&self, market: impl Into<String>) -> CoverageRequest {
        CoverageRequest {
            client: self.clone(),
            query: Query::of(market),
        }
    }

    /// Recorded prints, from the oldest to the newest by `received_ms`.
    pub fn trades(&self, market: impl Into<String>) -> ListRequest<Trade> {
        self.list("/history/trades", "trades", Trade::read, Query::of(market))
    }

    /// Recorded books of up to 20 levels a side, by `received_ms`.
    pub fn books(&self, market: impl Into<String>) -> ListRequest<Book> {
        self.list("/history/book", "books", Book::read, Query::of(market))
    }

    /// Mark, oracle, open interest and funding as they were, by `received_ms`.
    pub fn contexts(&self, market: impl Into<String>) -> ListRequest<Context> {
        self.list(
            "/history/contexts",
            "contexts",
            Context::read,
            Query::of(market),
        )
    }

    /// Candles of 1m, 5m, 15m, 1h, 4h or 1d, by `open_ms`.
    ///
    /// The service rounds both ends out to whole candles, and the page says the result.
    pub fn candles(
        &self,
        market: impl Into<String>,
        interval: impl Into<String>,
    ) -> ListRequest<Candle> {
        let query = Query {
            interval: Some(interval.into()),
            ..Query::of(market)
        };
        self.list("/history/candles", "candles", Candle::read, query)
    }

    /// Settled funding of a perpetual, by `event_ms`.
    pub fn funding(&self, market: impl Into<String>) -> ListRequest<Funding> {
        self.list(
            "/history/funding",
            "funding",
            Funding::read,
            Query::of(market),
        )
    }

    /// Market events, from the newest to the oldest by `known_ms`.
    pub fn events(&self) -> ListRequest<Event> {
        self.list("/events", "events", Event::read, Query::default())
    }

    /// One event at any age.
    ///
    /// # Errors
    ///
    /// See [`Error`].
    pub async fn event(&self, event_id: &str) -> Result<EventAnswer> {
        check_text("event_id", event_id, 96)?;
        if matches!(event_id, "." | "..") {
            return Err(invalid("event_id is not an identifier"));
        }
        let path = format!("/events/{}", encode(event_id));
        let answer = self.http.get(&path, &[]).await?;
        let f = Fields::of(&answer.body)?;
        Ok(EventAnswer {
            meta: f.child("meta", Meta::read)?,
            event: f.child("event", Event::read)?,
            limits: answer.limits,
        })
    }

    /// Follow these streams live, in one connection that opens with the first message.
    ///
    /// The list is fixed. For other streams open another one.
    ///
    /// # Errors
    ///
    /// `Error::InvalidArgument` for an empty list, a repeated subscription or a wrong market.
    pub fn stream(
        &self,
        subscriptions: impl IntoIterator<Item = Subscription>,
    ) -> Result<FlowStream> {
        FlowStream::new(self.http.clone(), subscriptions.into_iter().collect())
    }

    fn list<T>(
        &self,
        path: &'static str,
        name: &'static str,
        read: fn(&Fields<'_>) -> Read<T>,
        query: Query,
    ) -> ListRequest<T> {
        ListRequest {
            client: self.clone(),
            path,
            name,
            read,
            query,
        }
    }
}

/// A question about coverage that is not sent yet.
#[derive(Clone, Debug)]
#[must_use = "nothing is sent before `send`"]
pub struct CoverageRequest {
    client: FlowClient,
    query: Query,
}

impl CoverageRequest {
    /// The start of the window, included.
    pub fn from_ms(mut self, from_ms: u64) -> Self {
        self.query.from_ms = Some(from_ms);
        self
    }

    /// The end of the window, not included.
    pub fn to_ms(mut self, to_ms: u64) -> Self {
        self.query.to_ms = Some(to_ms);
        self
    }

    /// Read it.
    ///
    /// # Errors
    ///
    /// See [`Error`]. Wrong arguments are refused before the request.
    pub async fn send(&self) -> Result<CoverageReport> {
        let query = self.query.checked()?;
        let answer = self.client.http.get("/coverage", &query).await?;
        let f = Fields::of(&answer.body)?;
        Ok(CoverageReport {
            meta: f.child("meta", Meta::read)?,
            market: f.text("market")?,
            window: f.child("window", Window::read)?,
            datasets: f.rows("datasets", Coverage::read)?,
            limits: answer.limits,
        })
    }
}

/// A list that is not read yet: [`page`](Self::page) reads one page and [`pages`](Self::pages) all.
#[must_use = "nothing is sent before `page` or `pages`"]
pub struct ListRequest<T> {
    client: FlowClient,
    path: &'static str,
    name: &'static str,
    read: fn(&Fields<'_>) -> Read<T>,
    query: Query,
}

impl<T> Clone for ListRequest<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            query: self.query.clone(),
            ..*self
        }
    }
}

impl<T> fmt::Debug for ListRequest<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListRequest")
            .field("path", &self.path)
            .field("query", &self.query)
            .finish_non_exhaustive()
    }
}

impl<T> ListRequest<T> {
    /// The start of the window, included.
    pub fn from_ms(mut self, from_ms: u64) -> Self {
        self.query.from_ms = Some(from_ms);
        self
    }

    /// The end of the window, not included.
    pub fn to_ms(mut self, to_ms: u64) -> Self {
        self.query.to_ms = Some(to_ms);
        self
    }

    /// The most rows of a page.
    pub fn limit(mut self, limit: u32) -> Self {
        self.query.limit = Some(limit);
        self
    }

    /// Start at this page: the `next_cursor` of the one before, for the same market and method.
    /// The limit can change.
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.query.cursor = Some(cursor.into());
        self
    }

    /// Read one page.
    ///
    /// # Errors
    ///
    /// See [`Error`]. Wrong arguments are refused before the request.
    pub async fn page(&self) -> Result<Page<T>> {
        self.read_page(None).await
    }

    /// Read every page from here to the end.
    pub fn pages(self) -> Pages<T> {
        Pages {
            seen: self.query.cursor.iter().cloned().collect(),
            request: self,
            next: Next::First,
        }
    }

    async fn read_page(&self, cursor: Option<&str>) -> Result<Page<T>> {
        let mut query = self.query.checked()?;
        if let Some(cursor) = cursor {
            query.retain(|(name, _)| *name != "cursor");
            query.push(("cursor", cursor.to_owned()));
        }
        let answer = self.client.http.get(self.path, &query).await?;
        let f = Fields::of(&answer.body)?;
        let events = self.name == "events";
        Ok(Page {
            meta: f.child("meta", Meta::read)?,
            market: if events {
                None
            } else {
                Some(f.text("market")?)
            },
            window: f.child("window", Window::read)?,
            coverage: f.child("coverage", Coverage::read)?,
            rows: f.rows(self.name, self.read)?,
            next_cursor: f.child("page", |page| page.or_null("next", Fields::text))?,
            withheld: if events {
                Some(f.integer("withheld")?)
            } else {
                None
            },
            limits: answer.limits,
        })
    }
}

impl ListRequest<Event> {
    /// Only the events of this market.
    pub fn market(mut self, market: impl Into<String>) -> Self {
        self.query.market = Some(market.into());
        self
    }

    /// Only the events of this kind.
    pub fn kind(mut self, kind: impl Into<String>) -> Self {
        self.query.kind = Some(kind.into());
        self
    }
}

#[derive(Debug)]
enum Next {
    First,
    Cursor(String),
    Repeated,
    End,
}

/// Every page of a list, in order.
#[derive(Debug)]
#[must_use = "nothing is sent before `next_page`"]
pub struct Pages<T> {
    request: ListRequest<T>,
    seen: HashSet<String>,
    next: Next,
}

impl<T> Pages<T> {
    /// The next page, or `None` after the last one. A page without rows is not the end.
    ///
    /// After an error, or when its future is dropped, the next call asks for the same page.
    /// Nothing starts again alone after `cursor_expired`.
    ///
    /// # Errors
    ///
    /// See [`Error`]. A cursor that the service repeats is an `Error::Protocol`.
    pub async fn next_page(&mut self) -> Result<Option<Page<T>>> {
        let page = match &self.next {
            Next::First => self.request.read_page(None).await?,
            Next::Cursor(cursor) => self.request.read_page(Some(cursor)).await?,
            Next::Repeated => return Err(Error::protocol("the service repeated a cursor")),
            Next::End => return Ok(None),
        };
        self.next = match &page.next_cursor {
            None => Next::End,
            Some(cursor) if self.seen.insert(cursor.clone()) => Next::Cursor(cursor.clone()),
            Some(_) => Next::Repeated,
        };
        Ok(Some(page))
    }
}
