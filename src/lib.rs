#![doc = include_str!("../README.md")]

mod client;
mod decimal;
mod decode;
mod error;
mod http;
mod models;

pub use client::{BASE_URL, CoverageRequest, FlowClient, FlowClientBuilder, ListRequest, Pages};
pub use decimal::{Decimal, ParseDecimalError};
pub use error::{ApiError, Error, Limits, Result};
pub use http::{ApiKey, RetryPolicy};
pub use models::{
    Book, Candle, Context, Coverage, CoverageReport, Event, EventAnswer, Funding, Gap, Level,
    Market, MarketList, Meta, Page, Trade, Window,
};
