//! What the service answers.
//!
//! Text such as a side, a kind or a reason is kept as it came, since new values can be added.

use std::collections::BTreeMap;

use crate::decimal::Decimal;
use crate::decode::{Fields, Read};
use crate::error::Limits;

/// Origin of an answer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Meta {
    /// The identifier to give when you report a problem.
    pub request_id: String,
    /// Time of the server when it answered.
    pub generated_ms: u64,
    /// `recorded`, `public` or `computed`. Other values can be added.
    pub source: String,
    /// Name and version of the calculation. `None` for observed data.
    pub calculation: Option<String>,
}

impl Meta {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            request_id: f.text("request_id")?,
            generated_ms: f.integer("generated_ms")?,
            source: f.text("source")?,
            calculation: f.or_null("calculation", Fields::text)?,
        })
    }
}

/// The times t with `from_ms <= t < to_ms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Window {
    /// First moment, included.
    pub from_ms: u64,
    /// Last moment, not included.
    pub to_ms: u64,
}

impl Window {
    /// If the window has this time.
    #[must_use]
    pub fn contains(self, ms: u64) -> bool {
        self.from_ms <= ms && ms < self.to_ms
    }

    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            from_ms: f.integer("from_ms")?,
            to_ms: f.integer("to_ms")?,
        })
    }
}

/// A part `[from_ms, to_ms)` of the window where data can be missing. It is never a zero.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Gap {
    /// Included.
    pub from_ms: u64,
    /// Not included.
    pub to_ms: u64,
    /// Such as `interruption` or `not_indexed`. Other values can be added.
    pub reason: String,
}

impl Gap {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            from_ms: f.integer("from_ms")?,
            to_ms: f.integer("to_ms")?,
            reason: f.text("reason")?,
        })
    }
}

/// A kind of event that Flow did not look for in the part `[from_ms, to_ms)` of the window.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unexamined {
    /// The same values as the `kind` of an event.
    pub kind: String,
    /// Included.
    pub from_ms: u64,
    /// Not included.
    pub to_ms: u64,
    /// Such as `not_applied` or `no_level`. Other values can be added.
    pub reason: String,
}

impl Unexamined {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            kind: f.text("kind")?,
            from_ms: f.integer("from_ms")?,
            to_ms: f.integer("to_ms")?,
            reason: f.text("reason")?,
        })
    }
}

/// What is missing. No rows and complete is a quiet market; no rows and a gap is not known.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Coverage {
    /// `trades`, `book`, `contexts`, `candles`, `funding` or `events`.
    pub dataset: String,
    /// True only without gaps.
    pub complete: bool,
    /// Up to when the data is ready. `None` when unknown.
    pub through_ms: Option<u64>,
    /// The parts where data can be missing.
    pub gaps: Vec<Gap>,
    /// Only in the events of one market: the kinds that Flow did not look for, also when
    /// `complete` is true. Empty is that it looked for all. `None` is that it does not say.
    pub not_examined: Option<Vec<Unexamined>>,
}

impl Coverage {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            dataset: f.text("dataset")?,
            complete: f.boolean("complete")?,
            through_ms: f.or_null("through_ms", Fields::integer)?,
            gaps: f.rows("gaps", Gap::read)?,
            not_examined: f.rows_if_there("not_examined", Unexamined::read)?,
        })
    }
}

/// One market of the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Market {
    /// Exact key with its case.
    pub market: String,
    /// Such as `perp` or `spot`.
    pub kind: String,
    /// Empty for the main list of the venue.
    pub dex: String,
    /// What is traded.
    pub base: String,
    /// What prices are in.
    pub quote: String,
    /// Digits of a size after the point.
    pub size_decimals: u64,
    /// If the venue removed it.
    pub delisted: bool,
}

impl Market {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            market: f.text("market")?,
            kind: f.text("kind")?,
            dex: f.text("dex")?,
            base: f.text("base")?,
            quote: f.text("quote")?,
            size_decimals: f.integer("size_decimals")?,
            delisted: f.boolean("delisted")?,
        })
    }
}

/// One print.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Trade {
    /// Time of the venue.
    pub event_ms: u64,
    /// Time at which Flow received it. Windows use this one.
    pub received_ms: u64,
    /// Not unique alone: the venue repeats it at another time.
    pub trade_id: u64,
    /// What the venue publishes. It does not say who took liquidity.
    pub side: String,
    /// Quote for one unit of base.
    pub price: Decimal,
    /// Base.
    pub size: Decimal,
}

impl Trade {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            event_ms: f.integer("event_ms")?,
            received_ms: f.integer("received_ms")?,
            trade_id: f.integer("trade_id")?,
            side: f.text("side")?,
            price: f.decimal("price")?,
            size: f.decimal("size")?,
        })
    }
}

/// One level of a book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Level {
    /// Quote for one unit of base.
    pub price: Decimal,
    /// Base.
    pub size: Decimal,
    /// `None` when it was not kept.
    pub orders: Option<u64>,
}

impl Level {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            price: f.decimal("price")?,
            size: f.decimal("size")?,
            orders: f.or_null("orders", Fields::integer)?,
        })
    }
}

/// One recorded book. Two of them do not say what happened in between.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Book {
    /// Time of the venue.
    pub event_ms: u64,
    /// Time at which Flow received it.
    pub received_ms: u64,
    /// Levels of the buyers.
    pub bids: Vec<Level>,
    /// Levels of the sellers.
    pub asks: Vec<Level>,
}

impl Book {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            event_ms: f.integer("event_ms")?,
            received_ms: f.integer("received_ms")?,
            bids: f.rows("bids", Level::read)?,
            asks: f.rows("asks", Level::read)?,
        })
    }
}

/// One sample of the state of a market. A zero was observed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Context {
    /// Time at which Flow received it.
    pub received_ms: u64,
    /// Mark price.
    pub mark: Option<Decimal>,
    /// Oracle price.
    pub oracle: Option<Decimal>,
    /// Base.
    pub open_interest: Option<Decimal>,
    /// Fraction for one hour.
    pub funding_hourly: Option<Decimal>,
    /// Quote, over the last 24 hours.
    pub volume_24h: Option<Decimal>,
    /// The reason of each measure that is `None`, by its name.
    pub unavailable: BTreeMap<String, String>,
}

impl Context {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            received_ms: f.integer("received_ms")?,
            mark: f.or_null("mark", Fields::decimal)?,
            oracle: f.or_null("oracle", Fields::decimal)?,
            open_interest: f.or_null("open_interest", Fields::decimal)?,
            funding_hourly: f.or_null("funding_hourly", Fields::decimal)?,
            volume_24h: f.or_null("volume_24h", Fields::decimal)?,
            unavailable: f.map("unavailable", Fields::text)?,
        })
    }
}

/// One candle `[open_ms, close_ms)`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Candle {
    /// Start, included.
    pub open_ms: u64,
    /// End, not included.
    pub close_ms: u64,
    /// First price.
    pub open: Decimal,
    /// Highest price.
    pub high: Decimal,
    /// Lowest price.
    pub low: Decimal,
    /// Last price.
    pub close: Decimal,
    /// Base.
    pub volume: Decimal,
    /// Quote.
    pub volume_quote: Decimal,
    /// How many prints.
    pub trades: u64,
    /// True when a part of it was not recorded.
    pub partial: bool,
}

impl Candle {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            open_ms: f.integer("open_ms")?,
            close_ms: f.integer("close_ms")?,
            open: f.decimal("open")?,
            high: f.decimal("high")?,
            low: f.decimal("low")?,
            close: f.decimal("close")?,
            volume: f.decimal("volume")?,
            volume_quote: f.decimal("volume_quote")?,
            trades: f.integer("trades")?,
            partial: f.boolean("partial")?,
        })
    }
}

/// One settlement.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Funding {
    /// Time of the settlement.
    pub event_ms: u64,
    /// A fraction for one hour: 0.0000125 is 0.00125%.
    pub rate_hourly: Decimal,
    /// The premium, when the venue gives it.
    pub premium: Option<Decimal>,
}

impl Funding {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            event_ms: f.integer("event_ms")?,
            rate_hourly: f.decimal("rate_hourly")?,
            premium: f.or_null("premium", Fields::decimal)?,
        })
    }
}

/// One event found by a rule.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Event {
    /// Its identifier.
    pub id: String,
    /// Exact key of the market.
    pub market: String,
    /// Such as `large-print`. Other values can be added.
    pub kind: String,
    /// Version of the rule.
    pub rule: String,
    /// Such as `active` or `retracted`.
    pub state: String,
    /// First moment that the rule used.
    pub start_ms: u64,
    /// Last one.
    pub end_ms: u64,
    /// Before this time nobody could know the event.
    pub known_ms: u64,
    /// What the rule used, as text. Some are not numbers.
    pub parameters: BTreeMap<String, String>,
    /// The measures by name. Each value is a decimal or a word, such as `buy` in `reported_side`.
    /// Parse as a [`Decimal`] only one that you know.
    pub metrics: BTreeMap<String, String>,
}

impl Event {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            id: f.text("id")?,
            market: f.text("market")?,
            kind: f.text("kind")?,
            rule: f.text("rule")?,
            state: f.text("state")?,
            start_ms: f.integer("start_ms")?,
            end_ms: f.integer("end_ms")?,
            known_ms: f.integer("known_ms")?,
            parameters: f.map("parameters", Fields::text)?,
            metrics: f.map("metrics", Fields::text)?,
        })
    }
}

/// The catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MarketList {
    /// Origin of the answer.
    pub meta: Meta,
    /// Time of the list of the venue.
    pub catalog_ms: u64,
    /// Every market.
    pub markets: Vec<Market>,
    /// The limits of the key.
    pub limits: Limits,
}

/// What Flow recorded of one market: trades, book and contexts.
///
/// Candles, funding and events say theirs in their own answer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CoverageReport {
    /// Origin of the answer.
    pub meta: Meta,
    /// Exact key of the market.
    pub market: String,
    /// The window that the answer has.
    pub window: Window,
    /// One for each dataset.
    pub datasets: Vec<Coverage>,
    /// The limits of the key.
    pub limits: Limits,
}

/// One event with its origin.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EventAnswer {
    /// Origin of the answer.
    pub meta: Meta,
    /// The event.
    pub event: Event,
    /// The limits of the key.
    pub limits: Limits,
}

/// One page of a list. Only `next_cursor` `None` is the end: a page can have no rows.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Page<T> {
    /// Origin of the answer.
    pub meta: Meta,
    /// Exact key of the market. `None` in a list of events.
    pub market: Option<String>,
    /// The window that the list has.
    pub window: Window,
    /// Of the whole window in every page. Rows inside a gap are real, but there can be more.
    pub coverage: Coverage,
    /// The rows of this page.
    pub rows: Vec<T>,
    /// The cursor of the next page.
    pub next_cursor: Option<String>,
    /// Only for events: how many of this page a data quality decision holds back.
    pub withheld: Option<u64>,
    /// The limits of the key.
    pub limits: Limits,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_holds_its_start_and_not_its_end() {
        let window = Window {
            from_ms: 1_000,
            to_ms: 2_000,
        };
        assert!(window.contains(1_000));
        assert!(window.contains(1_999));
        assert!(!window.contains(2_000));
    }
}
