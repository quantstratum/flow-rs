# flow-rs

Read only async Rust client for the QuantStratum Flow data API, version 1. The crate is `quantstratum-flow`.

**Draft.** The service is not open and no key exists yet. This client follows the contract of Flow at the
commit in `CONTRACT` and passes its examples of REST and of the stream, copied to `tests/fixtures`.

```rust,no_run
use quantstratum_flow::{ApiKey, FlowClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowClient::new(ApiKey::new(&std::env::var("FLOW_API_KEY")?)?)?;

    let page = flow.trades("ETH").limit(100).page().await?; // one page
    println!("{} rows", page.rows.len());

    let mut pages = flow.trades("ETH").pages(); // every page
    while let Some(page) = pages.next_page().await? {
        for trade in &page.rows {
            println!("{} {} {}", trade.received_ms, trade.price, trade.size);
        }
        if !page.coverage.complete {
            println!("not known: {:?}", page.coverage.gaps);
        }
    }
    Ok(())
}
```

* Operations: `markets`, `coverage`, `trades`, `books`, `contexts`, `candles`, `funding`, `events`, `event`.
* Prices, sizes and rates are an exact `Decimal`, never a float. Times are UTC milliseconds and windows are `[from_ms, to_ms)`.
* No rows and `coverage.complete` is a quiet market. No rows and a gap means that Flow does not know.
* A measure that is `None` has its reason in `unavailable`. A zero was observed.
* After `cursor_expired` the client does not start again alone: see "Pages" in the README of the contract.
* `Error::Api` has `code`, `retryable`, `retry_after_ms` and `details`. `Error::Protocol` is an answer that breaks the contract.
* Reads that can be tried again are tried up to four times within the deadline. Drop the future to stop a read.
* The key is only for servers. It travels in a header, and the client does not follow redirects.

## Stream

```rust,no_run
use quantstratum_flow::{FlowClient, StreamMessage, Subscription};

async fn follow(flow: &FlowClient) -> quantstratum_flow::Result<()> {
    let mut stream = flow.stream([Subscription::trades("ETH"), Subscription::book("ETH")])?;
    let mut last = Vec::new();
    while let Some(message) = stream.next_message().await? {
        match message {
            StreamMessage::TradesSnapshot(data) => last = data.trades, // replaces what you had
            StreamMessage::TradesUpdate(data) => last.extend(data.trades),
            StreamMessage::BookSnapshot(data) | StreamMessage::BookUpdate(data) => {
                println!("{:?}", data.book); // a whole book, or None when there is none
            }
            StreamMessage::Disconnected { retry_in, .. } => {
                println!("old data for now, next try in {retry_in:?}");
            }
            other => println!("{other:?}"), // Gap, Resumed, Refused
        }
    }
    println!("the end, after {} prints", last.len());
    Ok(())
}
```

* The client keeps the order, asks for what it missed and connects again alone. After a `Disconnected`, each stream gives
  `Resumed` (nothing was lost) or a new snapshot (prints in between can be missing: ask `trades` later).
* `Gap` is a time that Flow did not see. While it lasts its `to_ms` is `None`; another one with the same `from_ms` ends it.
* `Refused` ends one stream and the others go on. A key that is not valid ends all with `Error::Api` or `Error::StreamClosed`.
* Read without long pauses. The service closes the connection of a slow reader, and then the client resumes.
* A dropped `next_message` loses nothing, so it can go in a `select!`. Drop the stream to stop it.

There are no orders, wallets, signing or paper trading. Publication and licence are not decided.

Run `make pre-push` for every check.
