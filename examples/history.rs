//! The last hour of BTC trades, and the parts of it that Flow does not know.
#![allow(clippy::print_stdout)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use quantstratum_flow::{ApiKey, Error, FlowClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowClient::new(ApiKey::new(&std::env::var("FLOW_API_KEY")?)?)?;
    let hour_ago = SystemTime::now() - Duration::from_hours(1);
    let from_ms = u64::try_from(hour_ago.duration_since(UNIX_EPOCH)?.as_millis())?;

    let mut count = 0;
    let mut coverage = None;
    let mut pages = flow.trades("BTC").from_ms(from_ms).pages();
    loop {
        // After a 429 the client waits its retry_after_ms and asks again, four times in all.
        let page = match pages.next_page().await {
            Ok(Some(page)) => page,
            Ok(None) => break,
            Err(Error::Api(error)) => {
                let wait = error.retry_after_ms;
                return Err(format!("{error}: wait {wait:?} ms before another try").into());
            }
            Err(error) => return Err(error.into()),
        };
        count += page.rows.len();
        for trade in &page.rows {
            let (time, side) = (trade.received_ms, &trade.side);
            println!("{time} {side} {} {}", trade.price, trade.size);
        }
        coverage = Some(page.coverage); // each page has the one of the whole window
    }
    if let Some(coverage) = coverage {
        for gap in coverage.gaps {
            let (from, to) = (gap.from_ms, gap.to_ms);
            println!("MISSING DATA from {from} to {to}: {}", gap.reason);
        }
        println!("{count} trades. Complete: {}", coverage.complete);
    }
    Ok(())
}
