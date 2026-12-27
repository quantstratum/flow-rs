//! Live BTC trades, until Ctrl+C.
#![allow(clippy::print_stdout)]

use quantstratum_flow::{ApiKey, FlowClient, StreamMessage, Subscription};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowClient::new(ApiKey::new(&std::env::var("FLOW_API_KEY")?)?)?;
    let mut stream = flow.stream([Subscription::trades("BTC")])?;
    while let Some(message) = stream.next_message().await? {
        match message {
            StreamMessage::TradesSnapshot(data) => {
                println!("start again from these {} trades", data.trades.len());
            }
            StreamMessage::TradesUpdate(data) => {
                for trade in data.trades {
                    let (time, side) = (trade.event_ms, trade.side);
                    println!("{time} {side} {} {}", trade.price, trade.size);
                }
            }
            StreamMessage::Gap { from_ms, to_ms, .. } => {
                let end = to_ms.map_or("now".to_owned(), |ms| ms.to_string());
                println!("MISSING DATA from {from_ms} to {end}");
            }
            StreamMessage::Disconnected {
                error, retry_in, ..
            } => {
                println!("NOT LIVE: {error}. Next try in {retry_in:?}");
            }
            StreamMessage::Resumed { .. } => println!("live again, and nothing was lost"),
            StreamMessage::Refused { error, .. } => println!("refused: {error}"),
            _ => {}
        }
    }
    Ok(())
}
