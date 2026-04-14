//! # firms-rs
//!
//! A streaming, connection-pooled, rate-limited async client for
//! [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/api/) — the Fire
//! Information for Resource Management System.
//!
//! ```no_run
//! use firms_rs::{Client, Source, BoundingBox};
//! use futures_util::TryStreamExt;
//!
//! #[tokio::main]
//! async fn main() -> firms_rs::Result<()> {
//!     let client = Client::new(std::env::var("FIRMS_MAP_KEY").unwrap())?;
//!     let bbox = BoundingBox::new(-125.0, 24.0, -66.0, 49.5)?.area();
//!     let mut stream = client.area(Source::ViirsSnppNrt, bbox, 1, None).await?;
//!     while let Some(record) = stream.try_next().await? {
//!         println!("{:?}", record);
//!     }
//!     Ok(())
//! }
//! ```
//!
//! ## Features
//! * HTTP/2 with connection pooling, gzip + brotli negotiated automatically
//! * Bounded-memory streaming CSV decode (no full-body buffering)
//! * Strongly typed records per sensor family (MODIS / VIIRS / Landsat)
//! * Built-in sliding-window rate limiter tuned to the FIRMS 5000 / 10-min
//!   transaction quota — multi-day requests charge proportionally
//! * Zero panics on malformed upstream data — everything returns `Result`

mod area;
mod client;
mod error;
mod pool;
mod rate_limit;
mod records;
mod source;

pub use area::{Area, BoundingBox};
pub use client::{Client, ClientBuilder, MapKeyStatus};
pub use error::{Error, Result};
pub use pool::{BytesStream, Pool, RecordStream};
pub use rate_limit::RateLimiter;
pub use records::{
    Confidence, ConfidenceCategory, DataAvailability, DayNight, FireRecord, FireType,
    LandsatRecord, ModisRecord, ViirsRecord,
};
pub use source::{Family, Source};

// Re-export so downstream users can work with streams without pulling
// their own copy of futures.
pub use futures_util::{Stream, StreamExt, TryStreamExt};
pub use time;
