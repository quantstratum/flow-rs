# flow-rs

Read only async Rust client for the QuantStratum Flow data API, version 1. The crate is `quantstratum-flow`.

**Draft.** The service is not open and no key exists yet. This client follows the REST contract of Flow at
the commit in `CONTRACT` and passes its 41 REST examples, copied to `tests/fixtures`. The stream comes later.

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

There are no orders, wallets, signing or paper trading. Publication and licence are not decided.

Run `make pre-push` for every check.
