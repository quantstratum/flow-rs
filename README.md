[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![Version](https://img.shields.io/github/v/tag/quantstratum/flow-rs?label=version)](https://github.com/quantstratum/flow-rs/tags)
[![Flow API](https://img.shields.io/badge/flow%20api-v1%20draft%205-purple)](./CONTRACT)
[![Rust](https://img.shields.io/badge/rust-1.100.1%2B-orange)](#installation)
[![Stars](https://img.shields.io/github/stars/quantstratum/flow-rs.svg)](https://github.com/quantstratum/flow-rs/stargazers)
[![Issues](https://img.shields.io/github/issues/quantstratum/flow-rs.svg)](https://github.com/quantstratum/flow-rs/issues)
[![PRs](https://img.shields.io/github/issues-pr/quantstratum/flow-rs.svg)](https://github.com/quantstratum/flow-rs/pulls)
[![Flow](https://img.shields.io/badge/live-flow.quantstratum.com-brightgreen)](https://flow.quantstratum.com)

# flow-rs

Official async Rust client library for the data API of [QuantStratum Flow](https://flow.quantstratum.com), the order flow and market microstructure terminal for Hyperliquid.

`flow-rs` gives typed, exact and async access to what Flow records and computes: **trades**, **order books**, **market contexts**, **candles**, **funding** and **market events** over REST, and **live trades and books** over one WebSocket. Prices, sizes and rates are exact decimals and never a float, and every answer says what is missing.

> **Status: draft.** The data API is built and tested, and it is not open yet: no customer has a key and there is no opening date. The client is ready for that day, and its interface can change until then.

It is read only. There are no orders, wallets, signing or paper trading.

## Service Compatibility

The contract of the service is pinned by its commit in [`CONTRACT`](./CONTRACT). Its 56 examples of REST, of retries and of the stream are in [`tests/fixtures`](./tests/fixtures), and the tests run them all.

| `flow-rs` | Flow API | Contract | REST | Stream |
|---|---|---|---|---|
| `0.1.x` | `v1` | Draft 5 | 9 operations | `trades` and `book` |

## Key Features

- **The whole data API**: the nine operations of REST, with lists that follow their cursor to the end, and the live stream with its order, its resume and its new connections.
- **Exact numbers**: `Decimal` is a `coefficient` (`i128`) and a `scale`. It implements `Ord`, `Hash`, `Display` and `FromStr`, compares by value and has no conversion from a float.
- **Honest about missing data**: `coverage` says which parts of a window Flow does not know. A measure without a value is `None` with its reason in `unavailable`, never a zero.
- **Careful retries**: up to four attempts within one deadline. The service decides if an error can be tried again and how long to wait.
- **A stream that recovers alone**: the client checks the sequence of each message, asks for what it missed and connects again after a loss. It tells you when the data is old, and whether something was lost.
- **Strict reading**: an answer that breaks the contract is an error, never an empty list. A new field or a new value does not break the client.
- **The key stays private**: it travels only in a header over TLS, the client follows no redirect, and neither its text form nor an error shows it.
- **No unsafe code and no panic**: `unsafe_code = "forbid"`, and Clippy denies `unwrap`, `expect`, `panic` and indexing in the library. Every failure is a value of the `#[non_exhaustive]` enum `Error`.
- **Safe to cancel**: drop the future of a read to stop it. A dropped `next_page` or `next_message` loses nothing, so both can go in a `select!`.
- **Cheap to share**: a clone of `FlowClient` shares its connections. TLS is `rustls`.

## Architecture

```mermaid
flowchart LR
    App["Your Rust service"] --> Client["FlowClient"]
    Client --> Rest["Reads and lists by page\n(retries, deadline, limits)"]
    Client --> Stream["Live stream\n(order, resume, new connections)"]
    Rest -->|"HTTPS GET /api/v1/*"| Flow["flow.quantstratum.com"]
    Stream -->|"WSS /api/v1/stream"| Flow
```

## Modules

| Module | What it has |
|---|---|
| `quantstratum_flow` | Every public name, exported from the root of the crate |
| `src/client.rs` | `FlowClient`, `FlowClientBuilder`, `ListRequest`, `CoverageRequest`, `Pages` |
| `src/http.rs` | `ApiKey`, `RetryPolicy`, retries, deadline and limits of a body |
| `src/stream.rs` | `FlowStream`, `Subscription`, `StreamMessage`, order, resume and new connections |
| `src/models.rs` | `Page`, `Trade`, `Book`, `Candle` and the other answers |
| `src/decimal.rs` | `Decimal` |
| `src/error.rs` | `Error`, `ApiError`, `StreamError`, `Limits` |

## Endpoints & API Key

| Protocol | Address | Format | Key |
|---|---|---|---|
| **REST** | `https://flow.quantstratum.com/api/v1` | HTTPS, JSON, gzip | `Authorization: Bearer qsk_…` |
| **Stream** | `wss://flow.quantstratum.com/api/v1/stream` | WSS, one JSON object in each text frame | The same header in the opening |

A key is only for servers: a page in a browser cannot keep it secret. The examples read it from the environment variable `FLOW_API_KEY`. Do not write it in the code. Its permissions are `history:read`, `aggregates:read`, `events:read` and `ws:stream`, which opens the stream.

## Units & Data Model

| Concept | Form | Meaning |
|---|---|---|
| **Price, size, amount, rate** | Exact decimal, at most 38 digits | A rate is a fraction: `0.0000125` is 0.00125% |
| **Time** | Integer of UTC milliseconds | Its name ends in `_ms` |
| **Window** | `[from, to)` | The start is in it and the end is not |
| **Market** | Text with its case | `ETH`, `xyz:NVDA`, `spot:HYPE-USDC` |
| **Side** | Text of the venue | It does not say who took liquidity |
| **No value** | `None` | The service does not know it. A zero was observed |

What the main types have:

| Type | Fields |
|---|---|
| `Trade` | `event_ms`, `received_ms`, `trade_id`, `side`, `price`, `size` |
| `Book` | `event_ms`, `received_ms`, `bids`, `asks` |
| `Level` | `price`, `size`, `orders` |
| `Context` | `received_ms`, `mark`, `oracle`, `open_interest`, `funding_hourly`, `volume_24h`, `unavailable` |
| `Candle` | `open_ms`, `close_ms`, `open`, `high`, `low`, `close`, `volume`, `volume_quote`, `trades`, `partial` |
| `Funding` | `event_ms`, `rate_hourly`, `premium` |
| `Event` | `id`, `market`, `kind`, `rule`, `state`, `start_ms`, `end_ms`, `known_ms`, `parameters`, `metrics` |
| `Market` | `market`, `kind`, `dex`, `base`, `quote`, `size_decimals`, `delisted` |
| `Page` | `meta`, `market`, `window`, `coverage`, `rows`, `next_cursor`, `withheld`, `limits` |
| `Coverage` | `dataset`, `complete`, `through_ms`, `gaps`, `not_examined` |
| `Unexamined` | `kind`, `from_ms`, `to_ms`, `reason` |
| `Limits` | `rate_limit`, `rate_remaining`, `rate_reset_s`, `quota_limit`, `quota_remaining`, `quota_reset_ms` |

`trade_id` alone is not unique in a market: compare it together with the time of the venue.

## Installation

It needs Rust 1.100.1 or later, edition 2024, and a tokio runtime. The package is not in a public registry yet: install it from its tag.

```toml
[dependencies]
quantstratum-flow = { git = "https://github.com/quantstratum/flow-rs.git", tag = "v0.2.1" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Operations

| Operation | Endpoint | What it reads | Permission |
|---|---|---|---|
| `markets()`, `markets_with_delisted()` | `GET /markets` | Every market of the catalog | `history:read` |
| `coverage(market)` | `GET /coverage` | What Flow recorded of a market: trades, book and contexts | `history:read` |
| `trades(market)` | `GET /history/trades` | Recorded prints | `history:read` |
| `books(market)` | `GET /history/book` | Recorded books of up to 20 levels a side | `history:read` |
| `contexts(market)` | `GET /history/contexts` | Mark, oracle, open interest, funding and volume as they were | `history:read` |
| `candles(market, interval)` | `GET /history/candles` | Candles of 1m, 5m, 15m, 1h, 4h or 1d | `aggregates:read` |
| `funding(market)` | `GET /history/funding` | Settled funding of a perpetual | `history:read` |
| `events()` | `GET /events` | Market events, from the newest to the oldest | `events:read` |
| `event(event_id)` | `GET /events/{id}` | One event at any age | `events:read` |

A list has `page()` for one page and `pages()` for every page. Lists take `from_ms`, `to_ms`, `limit` and `cursor`; events also take `market` and `kind`. `coverage` ends with `send()`.

### Windows

Without a start or an end the service uses its default, and `window` in the answer says which one.

| Data | Default | Longest window | How far back | Ordered by |
|---|---|---|---|---|
| Trades | 15 min | 1 h | 24 h | `received_ms` |
| Books | 1 min | 15 min | 24 h | `received_ms` |
| Contexts | 24 h | 24 h | 6 days | `received_ms` |
| Candles | 240 candles | 1,500 candles and 91 days | The recording | `open_ms` |
| Funding | 7 days | 30 days | 30 days | `event_ms` |
| Events | 24 h | 24 h | 24 h | `known_ms` |
| Coverage | 24 h | 6 days | 6 days | `received_ms` |

Divide a longer period into windows: the end of one is the start of the next. The service rounds a window of candles out to whole candles.

### Pages and Missing Data

* Only a `next_cursor` of `None` is the end of a list. A page can have no rows and still have a next one.
* No rows and `coverage.complete`: nothing happened. No rows and a gap: Flow does not know.
* Flow does not look for every kind of event in every market. In the events of one market, `coverage.not_examined` has the kinds that it did not look for, each with its part of the window and a reason, also when `complete` is true. An empty list means that it looked for all of them. Without a market it is `None`, and the answer does not say.
* Rows inside a gap are real, but there can be more. Never fill a gap with zeros or with the last value.
* A cursor lasts one hour, and a list lasts six. After `cursor_expired` the client does not start again alone: ask again from the time of the last row that you kept, and leave out the rows that you have. Events go from the newest to the oldest, so for them move the end of the window.

## Quick Start

Each example takes the key from `FLOW_API_KEY` or gets a client that is already made.

### 1. Recorded Trades

```rust,no_run
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use quantstratum_flow::{ApiKey, FlowClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowClient::new(ApiKey::new(&std::env::var("FLOW_API_KEY")?)?)?;

    let page = flow.trades("ETH").limit(100).page().await?; // one page of the default window
    println!("{} rows, quota left: {:?}", page.rows.len(), page.limits.quota_remaining);

    let hour_ago = SystemTime::now() - Duration::from_secs(3_600);
    let from_ms = u64::try_from(hour_ago.duration_since(UNIX_EPOCH)?.as_millis())?;
    let mut coverage = None;
    let mut pages = flow.trades("ETH").from_ms(from_ms).pages(); // every page
    while let Some(page) = pages.next_page().await? {
        for trade in &page.rows {
            println!("{} {} {} {}", trade.received_ms, trade.side, trade.price, trade.size);
        }
        coverage = Some(page.coverage); // each page has the one of the whole window
    }
    for gap in coverage.iter().flat_map(|coverage| &coverage.gaps) {
        println!("MISSING DATA {} {} {}", gap.from_ms, gap.to_ms, gap.reason);
    }
    Ok(())
}
```

### 2. Catalog, Coverage, Candles, Funding, Contexts and Events

```rust,no_run
use quantstratum_flow::FlowClient;

async fn read_market(flow: &FlowClient) -> quantstratum_flow::Result<()> {
    let catalog = flow.markets().await?;
    println!("{} markets", catalog.markets.len());

    let report = flow.coverage("ETH").send().await?;
    for dataset in &report.datasets {
        println!("{} {} {:?}", dataset.dataset, dataset.complete, dataset.gaps);
    }

    for candle in flow.candles("ETH", "1h").page().await?.rows {
        println!("{} {} {} {}", candle.open_ms, candle.open, candle.close, candle.partial);
    }

    for settlement in flow.funding("ETH").page().await?.rows {
        println!("{} {}", settlement.event_ms, settlement.rate_hourly);
    }

    for sample in flow.contexts("ETH").page().await?.rows {
        if sample.open_interest.is_none() {
            println!("no open interest: {:?}", sample.unavailable.get("open_interest"));
        }
    }

    let mut pages = flow.events().market("ETH").pages();
    while let Some(page) = pages.next_page().await? {
        for event in page.rows {
            println!("{} {} {:?}", event.known_ms, event.kind, event.metrics);
        }
    }
    Ok(())
}
```

### 3. Live Trades and Books

```rust,no_run
use quantstratum_flow::{FlowClient, StreamMessage, Subscription};

async fn follow(flow: &FlowClient) -> quantstratum_flow::Result<()> {
    let mut stream = flow.stream([Subscription::trades("ETH"), Subscription::book("ETH")])?;
    let mut last = Vec::new();
    while let Some(message) = stream.next_message().await? {
        match message {
            StreamMessage::TradesSnapshot(data) => last = data.trades, // replaces what you had
            StreamMessage::TradesUpdate(data) => last.extend(data.trades), // new prints
            StreamMessage::BookSnapshot(data) | StreamMessage::BookUpdate(data) => {
                println!("present book: {}, prints: {}", data.book.is_some(), last.len());
            }
            StreamMessage::Gap { from_ms, to_ms, .. } => {
                println!("MISSING DATA from {from_ms} to {to_ms:?}"); // None while it lasts
            }
            StreamMessage::Disconnected { error, retry_in, .. } => {
                println!("NOT LIVE: {error}. Next try in {retry_in:?}");
            }
            StreamMessage::Resumed { market, .. } => {
                println!("{market} live again, and nothing was lost");
            }
            StreamMessage::Refused { market, error, .. } => println!("{market} refused: {error}"),
            _ => {} // a later version can add messages
        }
    }
    Ok(()) // the service refused every subscription
}
```

### 4. Settings and Errors

```rust,no_run
use std::time::Duration;

use quantstratum_flow::{ApiKey, Error, FlowClient, RetryPolicy};

async fn read_with_care(key: ApiKey) -> quantstratum_flow::Result<()> {
    let flow = FlowClient::builder(key)
        .deadline(Duration::from_secs(20))
        .retry(RetryPolicy { attempts: 2, ..RetryPolicy::default() })
        .build()?;
    match flow.trades("ETH").page().await {
        Ok(page) => println!("{} rows", page.rows.len()),
        Err(Error::Api(error)) => {
            println!("{} {:?} {:?}", error.status, error.code, error.retry_after_ms);
        }
        Err(Error::DeadlineExceeded(limit)) => println!("no answer within {limit:?}"),
        Err(error) => return Err(error),
    }
    Ok(())
}
```

Two complete programs are in [`examples`](./examples): one reads the last hour of trades and the other follows a market live.

```sh
export FLOW_API_KEY=...
cargo run --example history
cargo run --example live
```

## Live Stream

| Message | What it means |
|---|---|
| `TradesSnapshot` | The last prints. They replace all that you had, and there can be none |
| `TradesUpdate` | New prints. None is left out |
| `BookSnapshot` | The present book, or `None` when there is none |
| `BookUpdate` | The whole book after a change. It replaces the one that you had. Some in between can be left out |
| `Gap` | A time that Flow did not see. While it lasts its `to_ms` is `None`. Another one with the same `from_ms` has the end |
| `Disconnected` | The connection is lost, and the client tries again after `retry_in`. What you have can be old |
| `Resumed` | After a loss, this subscription goes on and nothing was lost |
| `Refused` | The service does not take this subscription. The others go on |

* After a loss, each subscription gives `Resumed` or a new snapshot. With a snapshot, prints in between can be missing: read the recorded trades later.
* The first opening has the attempts and the deadline of a read. After it, the client connects again for as long as you read.
* A key that is not valid any more ends the stream with `Error::Api` or `Error::StreamClosed`. When every subscription is refused, the stream ends.
* The waits grow while the connections are short, since each opening counts in the quota. They start again from the shortest one after a connection that gave data for 30 seconds, the longest wait of the retry setting.
* Without any frame for 45 seconds the connection is lost. The client answers the pings itself.
* Read without long pauses. The service closes the connection of a slow reader, and then the client resumes.
* The list of subscriptions is fixed. For other markets open another stream. The service allows 20 streams in a connection and 3 connections in an account, and these limits can change.
* Drop the stream to stop it: this closes the connection.

## Errors, Retries & Limits

| Error | When |
|---|---|
| `Error::Api` | The service refused the request or failed. It has `status`, `code`, `message`, `retryable`, `retry_after_ms`, `details`, `request_id`, `limits` |
| `Error::Protocol` | A correct status with an answer that does not follow the contract |
| `Error::Transport` | The request got no complete answer |
| `Error::DeadlineExceeded` | The total time of the read ran out, retries included |
| `Error::StreamClosed` | The service closed the stream for good. 4401 is a key that is not valid any more |
| `Error::InvalidArgument` | A wrong argument |
| `StreamError` | Why a subscription was refused, inside `Refused` |

Every read gives `quantstratum_flow::Result<T>`. A wrong argument is `Error::InvalidArgument`, and nothing is sent. `StreamError` arrives in `StreamMessage::Refused`.

| Code | HTTP | Tried again |
|---|---|---|
| `bad_request`, `cursor_invalid` | 400 | No |
| `unauthorized` | 401 | No |
| `forbidden` | 403 | No |
| `unknown_market`, `not_recorded`, `not_found` | 404 | No |
| `withheld` | 409 | No |
| `delisted_market`, `cursor_expired` | 410 | No |
| `window_too_large` | 413 | No |
| `not_ready` | 425 | Yes |
| `rate_limited` | 429 | Yes |
| `quota_exceeded` | 429 | No, until the next UTC day |
| `internal`, `unavailable`, `timeout` | 500, 503, 504 | Yes |

The wait is the one that the service asks for. Without one, it is a random wait that grows. The figures of a key come in `limits` with each answer: read them there and do not write them in your code.

### Settings

| Setting | Default | What it does |
|---|---|---|
| `base_url` | `BASE_URL` | Another address, for tests. It must use https, except on this machine |
| `deadline` | 60 s | Total time of one read, with its retries and waits |
| `retry` | `RetryPolicy { attempts: 4, base: 500 ms, cap: 30 s }` | Attempts in total and the bounds of the random wait |
| `max_body_bytes` | 32 MiB | Largest body after decompression |

They are methods of `FlowClient::builder(key)`, which ends with `build()`.

## Repository Layout

```text
flow-rs/
├── src/
│   ├── lib.rs            # Root of the crate and public names
│   ├── client.rs         # FlowClient, its builder and the lists by page
│   ├── http.rs           # Key, retries, deadline and limits
│   ├── stream.rs         # Live stream: order, resume and new connections
│   ├── models.rs         # Answers of the service
│   ├── decimal.rs        # Exact decimal
│   ├── error.rs          # Error, ApiError and StreamError
│   └── decode.rs         # Strict reading of JSON
├── examples/             # history.rs and live.rs
├── tests/                # Tests, and the fixtures of the contract
├── CONTRACT              # Commit of the contract
├── LICENSE
├── Makefile
├── clippy.toml
├── rust-toolchain.toml
└── Cargo.toml
```

## Building & Verification

```sh
make pre-push
```

`make pre-push` runs every check:

1. `fmt-check`: `cargo fmt --all -- --check`
2. `lint`: `cargo clippy --all-targets --all-features -- -D warnings`
3. `doc`: `cargo doc --no-deps --all-features`, without warnings
4. `build`: `cargo build --release --all-features`
5. `test`: `cargo test --all-features`, with every fixture of the contract and the code of this README

It needs only the toolchain that [`rust-toolchain.toml`](./rust-toolchain.toml) pins.

## Other Languages

- [flow-py](https://github.com/quantstratum/flow-py): Python
- [flow-js](https://github.com/quantstratum/flow-js): TypeScript
- [flow-go](https://github.com/quantstratum/flow-go): Go
- [flow-cpp](https://github.com/quantstratum/flow-cpp): C++

## License

MIT; see [LICENSE](./LICENSE). It covers this client. The Flow service is proprietary software of QuantStratum.

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** <https://github.com/quantstratum/flow-rs>
- **Service:** <https://flow.quantstratum.com>
- **Web:** <https://quantstratum.com>
