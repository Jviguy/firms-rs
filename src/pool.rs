//! Multi-key client pool for high-throughput scraping.
//!
//! A single FIRMS MAP_KEY is capped at 5000 transactions per rolling
//! 10-minute window. If you need more throughput, register multiple
//! keys and wrap them in a [`Pool`] — requests are routed to whichever
//! client currently has the most free quota, so total throughput scales
//! linearly with the number of keys.
//!
//! ```no_run
//! use firms_rs::{BoundingBox, Pool, Source, StreamExt, TryStreamExt};
//! use futures_util::stream::{self, StreamExt as _};
//!
//! # async fn run() -> firms_rs::Result<()> {
//! let pool = Pool::new(["KEY_ONE_32_CHARS...", "KEY_TWO_32_CHARS..."])?;
//!
//! // Split a huge bbox into 5°×5° tiles and fetch 8 at a time.
//! let tiles = BoundingBox::new(-125.0, 24.0, -66.0, 49.5)?.tile(5.0, 5.0);
//! let results: Vec<_> = stream::iter(tiles)
//!     .map(|bb| {
//!         let pool = pool.clone();
//!         async move { pool.area_vec(Source::ViirsSnppNrt, bb.area(), 1, None).await }
//!     })
//!     .buffer_unordered(8)
//!     .try_collect::<Vec<_>>()
//!     .await?;
//! let all_records: Vec<_> = results.into_iter().flatten().collect();
//! println!("got {} records across all tiles", all_records.len());
//! # Ok(()) }
//! ```

use crate::area::Area;
use crate::client::{Client, MapKeyStatus};
use crate::error::{Error, Result};
use crate::records::{DataAvailability, FireRecord};
use crate::source::Source;

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use std::pin::Pin;
use std::sync::Arc;
use time::Date;

/// An opaque boxed stream of decoded fire records.
pub type RecordStream = Pin<Box<dyn Stream<Item = Result<FireRecord>> + Send>>;

/// An opaque boxed stream of raw CSV bytes.
pub type BytesStream = Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send + Unpin>>;

/// A pool of [`Client`]s, each backed by its own MAP_KEY. Cheap to
/// clone (inner state is `Arc`'d).
#[derive(Clone)]
pub struct Pool {
    inner: Arc<Vec<Client>>,
}

impl Pool {
    /// Build a pool from an iterable of MAP_KEYs. Each key is validated
    /// and gets its own `reqwest::Client` + rate limiter.
    pub fn new<I, S>(keys: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let clients: Vec<Client> = keys
            .into_iter()
            .map(|k| Client::new(k.into()))
            .collect::<Result<Vec<_>>>()?;
        Self::from_clients(clients)
    }

    /// Build from pre-configured [`Client`]s — useful if you want custom
    /// timeouts, base URLs, or HTTP stacks per key.
    pub fn from_clients(clients: Vec<Client>) -> Result<Self> {
        if clients.is_empty() {
            return Err(Error::EmptyPool);
        }
        Ok(Self {
            inner: Arc::new(clients),
        })
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn clients(&self) -> &[Client] {
        &self.inner
    }

    /// Pick the client currently closest to idle. O(N) in the pool
    /// size; N is typically small (2–10). A short-circuit returns the
    /// first client with zero in-flight transactions.
    async fn pick(&self) -> &Client {
        debug_assert!(!self.inner.is_empty());
        let mut best = 0usize;
        let mut best_used = u32::MAX;
        for (i, c) in self.inner.iter().enumerate() {
            let used = c.rate_limiter().in_flight().await;
            if used < best_used {
                best_used = used;
                best = i;
                if used == 0 {
                    break;
                }
            }
        }
        &self.inner[best]
    }

    // ---- endpoint delegation ---------------------------------------------

    pub async fn area(
        &self,
        source: Source,
        area: Area,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<RecordStream> {
        let c = self.pick().await;
        let s = c.area(source, area, day_range, date).await?;
        Ok(Box::pin(s))
    }

    pub async fn area_vec(
        &self,
        source: Source,
        area: Area,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<Vec<FireRecord>> {
        let stream = self.area(source, area, day_range, date).await?;
        stream.try_collect().await
    }

    pub async fn area_raw_csv(
        &self,
        source: Source,
        area: Area,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<BytesStream> {
        let c = self.pick().await;
        let s = c.area_raw_csv(source, area, day_range, date).await?;
        Ok(Box::pin(s))
    }

    pub async fn country(
        &self,
        source: Source,
        country: &str,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<RecordStream> {
        let c = self.pick().await;
        let s = c.country(source, country, day_range, date).await?;
        Ok(Box::pin(s))
    }

    pub async fn data_availability(&self, source: Option<Source>) -> Result<Vec<DataAvailability>> {
        self.pick().await.data_availability(source).await
    }

    // ---- quota reporting -------------------------------------------------

    /// Per-key map-key status. Preserves input order. One failing key
    /// does not poison the rest — each element is an independent `Result`.
    pub async fn statuses(&self) -> Vec<Result<MapKeyStatus>> {
        let mut out = Vec::with_capacity(self.inner.len());
        for c in self.inner.iter() {
            out.push(c.map_key_status().await);
        }
        out
    }

    /// Sum of remaining transactions across every key. Returns an error
    /// if any status check fails.
    pub async fn total_remaining(&self) -> Result<u32> {
        let mut total = 0u32;
        for c in self.inner.iter() {
            total += c.map_key_status().await?.remaining;
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rate_limit::RateLimiter;
    use std::time::Duration;

    const K1: &str = "00000000000000000000000000000001";
    const K2: &str = "00000000000000000000000000000002";
    const K3: &str = "00000000000000000000000000000003";

    fn test_client(key: &str, cap: u32) -> Client {
        Client::builder(key)
            .base_url("https://example.test")
            .rate_limiter(RateLimiter::new(cap, Duration::from_secs(60)))
            .build()
            .unwrap()
    }

    #[test]
    fn empty_pool_rejected() {
        assert!(matches!(
            Pool::new(Vec::<String>::new()),
            Err(Error::EmptyPool)
        ));
    }

    #[test]
    fn bad_key_bubbles_up() {
        assert!(matches!(
            Pool::new(["too-short"]),
            Err(Error::InvalidMapKey)
        ));
    }

    #[test]
    fn new_ok() {
        let pool = Pool::new([K1, K2, K3]).unwrap();
        assert_eq!(pool.len(), 3);
        assert!(!pool.is_empty());
        assert_eq!(pool.clients().len(), 3);
    }

    #[tokio::test]
    async fn pick_prefers_least_loaded() {
        let c1 = test_client(K1, 100);
        let c2 = test_client(K2, 100);
        let c3 = test_client(K3, 100);
        // Saturate c1 and c2, leave c3 idle.
        c1.rate_limiter().acquire(5).await;
        c2.rate_limiter().acquire(3).await;
        let pool = Pool::from_clients(vec![c1, c2, c3]).unwrap();
        let picked = pool.pick().await;
        // c3 has in_flight == 0, so it must be chosen (short-circuit path).
        assert_eq!(picked.rate_limiter().in_flight().await, 0);
    }

    #[tokio::test]
    async fn pick_falls_back_to_min_when_all_busy() {
        let c1 = test_client(K1, 100);
        let c2 = test_client(K2, 100);
        c1.rate_limiter().acquire(7).await;
        c2.rate_limiter().acquire(2).await;
        let pool = Pool::from_clients(vec![c1, c2]).unwrap();
        let picked = pool.pick().await;
        assert_eq!(picked.rate_limiter().in_flight().await, 2);
    }
}
