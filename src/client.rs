use crate::area::Area;
use crate::error::{Error, Result};
use crate::rate_limit::RateLimiter;
use crate::records::{DataAvailability, FireRecord, LandsatRecord, ModisRecord, ViirsRecord};
use crate::source::{Family, Source};

use bytes::Bytes;
use csv_async::AsyncReaderBuilder;
use futures_util::{Stream, StreamExt, TryStreamExt};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use time::Date;
use time::macros::format_description;
use tokio_util::io::StreamReader;

const DEFAULT_BASE: &str = "https://firms.modaps.eosdis.nasa.gov";
const USER_AGENT: &str = concat!("firms-rs/", env!("CARGO_PKG_VERSION"));

/// Builder for [`Client`].
#[derive(Debug, Clone)]
pub struct ClientBuilder {
    map_key: String,
    base_url: String,
    timeout: Duration,
    rate_limiter: Option<RateLimiter>,
    reqwest: Option<reqwest::Client>,
}

impl ClientBuilder {
    pub fn new(map_key: impl Into<String>) -> Self {
        Self {
            map_key: map_key.into(),
            base_url: DEFAULT_BASE.to_string(),
            timeout: Duration::from_secs(120),
            rate_limiter: None,
            reqwest: None,
        }
    }

    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    pub fn timeout(mut self, t: Duration) -> Self {
        self.timeout = t;
        self
    }

    pub fn rate_limiter(mut self, rl: RateLimiter) -> Self {
        self.rate_limiter = Some(rl);
        self
    }

    /// Inject a pre-built reqwest client (e.g. with a custom proxy or TLS).
    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.reqwest = Some(client);
        self
    }

    pub fn build(self) -> Result<Client> {
        validate_map_key(&self.map_key)?;
        let http = match self.reqwest {
            Some(c) => c,
            None => reqwest::Client::builder()
                .user_agent(USER_AGENT)
                .timeout(self.timeout)
                .http2_adaptive_window(true)
                .pool_max_idle_per_host(8)
                .tcp_keepalive(Duration::from_secs(30))
                .gzip(true)
                .brotli(true)
                .build()?,
        };
        Ok(Client {
            inner: Arc::new(Inner {
                http,
                base_url: self.base_url.trim_end_matches('/').to_string(),
                map_key: self.map_key,
                rate_limiter: self.rate_limiter.unwrap_or_else(RateLimiter::firms_default),
            }),
        })
    }
}

fn validate_map_key(key: &str) -> Result<()> {
    if key.len() != 32 || !key.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(Error::InvalidMapKey);
    }
    Ok(())
}

/// High-level FIRMS client. Cheap to clone (inner state is `Arc`'d).
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    http: reqwest::Client,
    base_url: String,
    map_key: String,
    rate_limiter: RateLimiter,
}

impl Client {
    pub fn new(map_key: impl Into<String>) -> Result<Self> {
        ClientBuilder::new(map_key).build()
    }

    pub fn builder(map_key: impl Into<String>) -> ClientBuilder {
        ClientBuilder::new(map_key)
    }

    pub fn rate_limiter(&self) -> &RateLimiter {
        &self.inner.rate_limiter
    }

    /// Low-level GET → `Bytes`. Handles rate limiting and non-2xx bodies.
    async fn get_bytes(&self, url: String, cost: u32) -> Result<Bytes> {
        self.inner.rate_limiter.acquire(cost).await;
        let resp = self.inner.http.get(&url).send().await?;
        let status = resp.status();
        let body = resp.bytes().await?;
        if !status.is_success() {
            return Err(Error::Api {
                status: status.as_u16(),
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(body)
    }

    /// Stream the raw bytes of a response. Preferred for large area queries.
    async fn get_stream(
        &self,
        url: String,
        cost: u32,
    ) -> Result<impl Stream<Item = std::io::Result<Bytes>> + Unpin + Send + 'static> {
        self.inner.rate_limiter.acquire(cost).await;
        let resp = self.inner.http.get(&url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Error::Api {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.bytes_stream().map_err(std::io::Error::other))
    }

    // ---- Endpoints --------------------------------------------------------

    /// `GET /api/area/csv/{KEY}/{SOURCE}/{AREA}/{DAY_RANGE}[/{DATE}]`
    pub async fn area(
        &self,
        source: Source,
        area: Area,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<impl Stream<Item = Result<FireRecord>> + Send + 'static> {
        if !(1..=10).contains(&day_range) {
            return Err(Error::InvalidDayRange(day_range));
        }
        let url = self.area_url(source, area, day_range, date);
        let stream = self.get_stream(url, day_range).await?;
        Ok(decode_csv(source.family(), stream))
    }

    /// Raw CSV passthrough — returns the HTTP byte stream untouched
    /// (header row first). Useful for dumping straight to Parquet,
    /// DuckDB, or disk without the cost of decoding into typed records.
    pub async fn area_raw_csv(
        &self,
        source: Source,
        area: Area,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<impl Stream<Item = std::io::Result<Bytes>> + Unpin + Send + 'static> {
        if !(1..=10).contains(&day_range) {
            return Err(Error::InvalidDayRange(day_range));
        }
        let url = self.area_url(source, area, day_range, date);
        self.get_stream(url, day_range).await
    }

    /// Collect an `area` query into a `Vec`. Convenience wrapper.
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

    /// `GET /api/country/csv/{KEY}/{SOURCE}/{COUNTRY}/{DAY_RANGE}[/{DATE}]`
    pub async fn country(
        &self,
        source: Source,
        country: &str,
        day_range: u32,
        date: Option<Date>,
    ) -> Result<impl Stream<Item = Result<FireRecord>> + Send + 'static> {
        if !(1..=10).contains(&day_range) {
            return Err(Error::InvalidDayRange(day_range));
        }
        if country.is_empty() || !country.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(Error::InvalidCountry(country.to_string()));
        }
        let url = self.country_url(source, country, day_range, date);
        let stream = self.get_stream(url, day_range).await?;
        Ok(decode_csv(source.family(), stream))
    }

    /// `GET /api/data_availability/csv/{KEY}/{SENSOR|ALL}`
    pub async fn data_availability(&self, source: Option<Source>) -> Result<Vec<DataAvailability>> {
        let sensor = source.map(|s| s.as_str()).unwrap_or("ALL");
        let url = format!(
            "{}/api/data_availability/csv/{}/{}",
            self.inner.base_url, self.inner.map_key, sensor
        );
        let bytes = self.get_bytes(url, 1).await?;
        let mut reader = AsyncReaderBuilder::new()
            .has_headers(true)
            .create_deserializer(&bytes[..]);
        let mut out = Vec::new();
        let mut records = reader.deserialize::<DataAvailability>();
        while let Some(rec) = records.next().await {
            out.push(rec?);
        }
        Ok(out)
    }

    /// `GET /mapserver/mapkey_status/?MAP_KEY={KEY}` — returns the current
    /// transaction count, limit, and remaining capacity for this MAP_KEY.
    pub async fn map_key_status(&self) -> Result<MapKeyStatus> {
        let url = format!(
            "{}/mapserver/mapkey_status/?MAP_KEY={}",
            self.inner.base_url, self.inner.map_key
        );
        let bytes = self.get_bytes(url, 0).await?;
        let raw: RawStatus = serde_json::from_slice(&bytes).map_err(|_| Error::StatusParse)?;
        Ok(MapKeyStatus {
            current_transactions: raw.current_transactions,
            transaction_limit: raw.transaction_limit,
            transaction_interval: raw.transaction_interval,
            remaining: raw
                .transaction_limit
                .saturating_sub(raw.current_transactions),
        })
    }

    // ---- URL builders -----------------------------------------------------

    pub(crate) fn area_url(
        &self,
        source: Source,
        area: Area,
        day_range: u32,
        date: Option<Date>,
    ) -> String {
        let base = format!(
            "{}/api/area/csv/{}/{}/{}/{}",
            self.inner.base_url,
            self.inner.map_key,
            source.as_str(),
            area,
            day_range
        );
        match date {
            Some(d) => format!("{}/{}", base, fmt_date(d)),
            None => base,
        }
    }

    pub(crate) fn country_url(
        &self,
        source: Source,
        country: &str,
        day_range: u32,
        date: Option<Date>,
    ) -> String {
        let base = format!(
            "{}/api/country/csv/{}/{}/{}/{}",
            self.inner.base_url,
            self.inner.map_key,
            source.as_str(),
            country,
            day_range
        );
        match date {
            Some(d) => format!("{}/{}", base, fmt_date(d)),
            None => base,
        }
    }
}

fn fmt_date(d: Date) -> String {
    let fmt = format_description!("[year]-[month]-[day]");
    d.format(fmt).unwrap_or_default()
}

/// Snapshot returned by [`Client::map_key_status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapKeyStatus {
    pub current_transactions: u32,
    pub transaction_limit: u32,
    pub transaction_interval: String,
    pub remaining: u32,
}

#[derive(serde::Deserialize)]
struct RawStatus {
    transaction_limit: u32,
    current_transactions: u32,
    transaction_interval: String,
}

// ---- CSV decoding ---------------------------------------------------------

type RecordStream = Pin<Box<dyn Stream<Item = Result<FireRecord>> + Send>>;

/// Decode a byte stream of CSV into a stream of `FireRecord`s.
///
/// csv-async's `deserialize()` borrows from its owning reader, which is
/// awkward to return as an owned `Stream`. We sidestep that by moving the
/// reader into a spawned task and forwarding parsed records through a
/// bounded channel. Backpressure is preserved via the channel capacity.
fn decode_csv<S>(family: Family, stream: S) -> RecordStream
where
    S: Stream<Item = std::io::Result<Bytes>> + Unpin + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<FireRecord>>(128);
    tokio::spawn(async move {
        let reader = StreamReader::new(stream);
        let mut async_reader = AsyncReaderBuilder::new()
            .has_headers(true)
            .trim(csv_async::Trim::All)
            .create_deserializer(reader);
        match family {
            Family::Modis => {
                let mut it = async_reader.deserialize::<ModisRecord>();
                while let Some(r) = it.next().await {
                    let msg = r.map(FireRecord::Modis).map_err(Error::from);
                    if tx.send(msg).await.is_err() {
                        return;
                    }
                }
            }
            Family::Viirs => {
                let mut it = async_reader.deserialize::<ViirsRecord>();
                while let Some(r) = it.next().await {
                    let msg = r.map(FireRecord::Viirs).map_err(Error::from);
                    if tx.send(msg).await.is_err() {
                        return;
                    }
                }
            }
            Family::Landsat => {
                let mut it = async_reader.deserialize::<LandsatRecord>();
                while let Some(r) = it.next().await {
                    let msg = r.map(FireRecord::Landsat).map_err(Error::from);
                    if tx.send(msg).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    Box::pin(tokio_stream_wrap(rx))
}

fn tokio_stream_wrap(
    mut rx: tokio::sync::mpsc::Receiver<Result<FireRecord>>,
) -> impl Stream<Item = Result<FireRecord>> + Send {
    futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::area::BoundingBox;
    use time::macros::date;

    const TEST_KEY: &str = "0123456789abcdef0123456789abcdef";

    fn test_client() -> Client {
        Client::builder(TEST_KEY)
            .base_url("https://example.test")
            .build()
            .expect("valid client")
    }

    #[test]
    fn rejects_bad_map_keys() {
        assert!(matches!(Client::new("short"), Err(Error::InvalidMapKey)));
        assert!(matches!(
            Client::new("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"),
            Err(Error::InvalidMapKey)
        ));
        // 32 alphanumeric → OK
        assert!(Client::new(TEST_KEY).is_ok());
    }

    #[test]
    fn area_url_world_no_date() {
        let c = test_client();
        let url = c.area_url(Source::ViirsSnppNrt, Area::World, 1, None);
        assert_eq!(
            url,
            format!("https://example.test/api/area/csv/{TEST_KEY}/VIIRS_SNPP_NRT/world/1")
        );
    }

    #[test]
    fn area_url_bbox_with_date() {
        let c = test_client();
        let bb = BoundingBox::new(-10.0, -5.0, 10.0, 5.0).unwrap().area();
        let url = c.area_url(Source::ModisSp, bb, 3, Some(date!(2024 - 07 - 15)));
        assert_eq!(
            url,
            format!(
                "https://example.test/api/area/csv/{TEST_KEY}/MODIS_SP/-10,-5,10,5/3/2024-07-15"
            )
        );
    }

    #[test]
    fn country_url_format() {
        let c = test_client();
        let url = c.country_url(Source::ViirsNoaa20Nrt, "USA", 2, None);
        assert_eq!(
            url,
            format!("https://example.test/api/country/csv/{TEST_KEY}/VIIRS_NOAA20_NRT/USA/2")
        );
    }

    #[test]
    fn base_url_trailing_slash_stripped() {
        let c = Client::builder(TEST_KEY)
            .base_url("https://example.test/")
            .build()
            .unwrap();
        let url = c.area_url(Source::ModisNrt, Area::World, 1, None);
        assert!(url.starts_with("https://example.test/api/"));
        assert!(!url.contains("//api/"));
    }

    #[tokio::test]
    async fn area_rejects_bad_day_range() {
        let c = test_client();
        // `Ok` branch holds a Stream that isn't Debug — match manually.
        match c.area(Source::ModisNrt, Area::World, 0, None).await {
            Err(Error::InvalidDayRange(0)) => {}
            _ => panic!("expected InvalidDayRange(0)"),
        }
        match c.area(Source::ModisNrt, Area::World, 11, None).await {
            Err(Error::InvalidDayRange(11)) => {}
            _ => panic!("expected InvalidDayRange(11)"),
        }
    }

    #[tokio::test]
    async fn country_rejects_bad_code() {
        let c = test_client();
        match c.country(Source::ModisNrt, "bad code!", 1, None).await {
            Err(Error::InvalidCountry(_)) => {}
            _ => panic!("expected InvalidCountry"),
        }
        match c.country(Source::ModisNrt, "", 1, None).await {
            Err(Error::InvalidCountry(_)) => {}
            _ => panic!("expected InvalidCountry"),
        }
    }
}
