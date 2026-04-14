# firms-rs

[![CI](https://github.com/Jviguy/firms-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/Jviguy/firms-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/firms-rs.svg)](https://crates.io/crates/firms-rs)
[![docs.rs](https://img.shields.io/docsrs/firms-rs)](https://docs.rs/firms-rs)
[![license](https://img.shields.io/crates/l/firms-rs.svg)](#license)

A streaming, connection-pooled, rate-limited async client for the
[NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/api/) fire-detection
API — the Fire Information for Resource Management System. Built for
building wildfire pipelines: stream millions of detections without
buffering them in memory, run parallel scrapes across multiple MAP_KEYs
with automatic load balancing, and get ML-ready typed records straight
out of the stream.

```toml
[dependencies]
firms-rs = "0.1"
tokio = { version = "1", features = ["full"] }
```

## Features

- **Every FIRMS endpoint** — `area`, `country`, `data_availability`,
  `map_key_status`, plus raw CSV passthrough.
- **Streaming CSV decode** — bounded-memory `Stream<FireRecord>` via
  `csv-async`; never buffers a full response.
- **Strongly typed per sensor** — `ModisRecord`, `ViirsRecord`,
  `LandsatRecord`, a unified `FireRecord` enum, plus typed
  `Confidence`, `DayNight`, `FireType`, and parsed `time::Date` fields.
- **HTTP/2 + connection pooling** — `reqwest` with rustls, gzip + brotli
  negotiated automatically, keep-alive, adaptive window.
- **Sliding-window rate limiter** — tuned to the FIRMS 5000 / 10-min
  quota; multi-day queries charge proportionally.
- **Multi-key [`Pool`]** — register N MAP_KEYs, requests are routed to
  whichever client currently has the most free quota. Total throughput
  scales linearly with the number of keys.
- **`BoundingBox::tile()`** — split a huge region into a grid for
  parallel scraping with `buffer_unordered`.
- **ML-ready helpers** — `acq_datetime()`, `confidence_percent()`,
  `pixel_footprint()`, `fire_type()`, `bt_difference()`. See
  [For ML pipelines](#for-ml-pipelines) below.
- **No panics on malformed upstream data** — everything returns
  `Result`.
- **Zero clippy warnings, 35 offline unit tests + 3 gated live tests.**

## Quickstart

Get a free MAP_KEY at
<https://firms.modaps.eosdis.nasa.gov/api/map_key/>. Export it:

```bash
export FIRMS_MAP_KEY=your_32_char_key
```

### One-shot query

```rust
use firms_rs::{BoundingBox, Client, Source, TryStreamExt};

#[tokio::main]
async fn main() -> firms_rs::Result<()> {
    let client = Client::new(std::env::var("FIRMS_MAP_KEY").unwrap())?;

    // Continental US, last 24 hours, VIIRS SNPP.
    let bbox = BoundingBox::new(-125.0, 24.0, -66.0, 49.5)?.area();
    let mut stream = client.area(Source::ViirsSnppNrt, bbox, 1, None).await?;

    while let Some(record) = stream.try_next().await? {
        println!(
            "{:?} at ({}, {}) — {} MW, conf {}",
            record.acq_datetime(),
            record.latitude(),
            record.longitude(),
            record.frp().unwrap_or(0.0),
            record.confidence_percent(),
        );
    }
    Ok(())
}
```

### Historical queries

Pass an explicit date (up to the end of the `DAY_RANGE` window — 1 to
10 days). SP (standard) products go back decades:

```rust
use time::macros::date;
use firms_rs::{BoundingBox, Source};

let bbox = BoundingBox::new(-124.0, 36.0, -119.0, 41.0)?.area(); // California
let records = client
    .area_vec(Source::ModisSp, bbox, 7, Some(date!(2020 - 08 - 20)))
    .await?;
```

### Data availability

Find out what dates each sensor actually has:

```rust
for row in client.data_availability(None).await? {
    println!("{}: {} .. {}", row.data_id, row.min_date, row.max_date);
}
```

### Rate-limit status

```rust
let status = client.map_key_status().await?;
println!(
    "{} / {} transactions used ({} remaining)",
    status.current_transactions,
    status.transaction_limit,
    status.remaining,
);
```

## Parallel scraping with multiple MAP_KEYs

A single key is capped at **5000 transactions per rolling 10 minutes**.
Register several and wrap them in a [`Pool`] — requests are dispatched
to whichever client currently has the most free quota:

```rust
use firms_rs::{BoundingBox, Pool, Source, TryStreamExt};
use futures_util::stream::{self, StreamExt};

#[tokio::main]
async fn main() -> firms_rs::Result<()> {
    let pool = Pool::new([
        std::env::var("FIRMS_KEY_1").unwrap(),
        std::env::var("FIRMS_KEY_2").unwrap(),
        std::env::var("FIRMS_KEY_3").unwrap(),
    ])?;

    // Split CONUS into 5°×5° tiles and fetch 8 at a time.
    let tiles = BoundingBox::new(-125.0, 24.0, -66.0, 49.5)?.tile(5.0, 5.0);
    println!("{} tiles", tiles.len());

    let all: Vec<_> = stream::iter(tiles)
        .map(|bb| {
            let pool = pool.clone();
            async move {
                pool.area_vec(Source::ViirsSnppNrt, bb.area(), 1, None).await
            }
        })
        .buffer_unordered(8)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .flatten()
        .collect();

    println!("{} records across {} keys", all.len(), pool.len());
    println!("aggregate remaining: {}", pool.total_remaining().await?);
    Ok(())
}
```

The `Pool` exposes the same endpoint surface as `Client`, plus
`statuses()` and `total_remaining()` for monitoring.

## For ML pipelines

Building fire polygons from point detections? Every `FireRecord` gives
you:

| Method | Notes |
|---|---|
| `latitude()` / `longitude()` | WGS84 degrees, finite, bounds-checked |
| `acq_datetime() -> OffsetDateTime` | UTC, combined from `acq_date` + `acq_time` |
| `confidence_percent() -> u8` | Unified 0–100. Categorical VIIRS NRT mapped via `low=30, nominal=50, high=90` |
| `fire_type() -> Option<FireType>` | `Vegetation` / `Volcano` / `StaticLand` / `Offshore` — SP product only |
| `pixel_footprint() -> Option<[(f64, f64); 4]>` | Approx quadrilateral (SW/SE/NE/NW) from `scan`×`track` km |
| `frp() -> Option<f32>` | Fire radiative power in MW |
| `daynight() -> DayNight` | |

MODIS / VIIRS records additionally expose `bt_difference()` — the
classic T4 − T11 (or Ti4 − Ti5) brightness-temperature-difference
false-alarm filter.

Typical filter chain for building a clean clustering input:

```rust
use firms_rs::{FireType, StreamExt, TryStreamExt};

let clean: Vec<_> = client
    .area(source, bbox, 1, None).await?
    .try_filter(|r| std::future::ready(
        r.confidence_percent() >= 50
        && r.fire_type().map_or(true, FireType::is_wildfire)
    ))
    .try_collect().await?;
```

## Raw CSV passthrough

For bulk exports to Parquet / DuckDB / disk, skip the typed-record
decode and stream raw bytes:

```rust
use firms_rs::{Source, StreamExt};

let mut stream = client
    .area_raw_csv(Source::ViirsSnppNrt, bbox, 1, None)
    .await?;

while let Some(chunk) = stream.next().await {
    tokio::io::AsyncWriteExt::write_all(&mut file, &chunk?).await?;
}
```

## Supported sources

| `Source` variant     | Sensor             | Coverage     |
|----------------------|--------------------|--------------|
| `ModisNrt`           | Aqua + Terra       | Global       |
| `ModisSp`            | Aqua + Terra (SP)  | Global       |
| `ViirsSnppNrt`       | VIIRS Suomi-NPP    | Global       |
| `ViirsSnppSp`        | VIIRS SNPP (SP)    | Global       |
| `ViirsNoaa20Nrt`     | VIIRS NOAA-20      | Global       |
| `ViirsNoaa20Sp`      | VIIRS NOAA-20 (SP) | Global       |
| `ViirsNoaa21Nrt`     | VIIRS NOAA-21      | Global       |
| `LandsatNrt`         | Landsat 8 / 9      | US / Canada  |

`NRT` = Near Real-Time, `SP` = Standard Product. SP is the
higher-quality archive; NRT is what you want for live monitoring.

## Rate limits

- **5000 transactions per rolling 10 minutes per MAP_KEY.**
- A multi-day `area` / `country` request counts as `day_range`
  transactions (a 7-day query costs 7). The built-in `RateLimiter`
  charges accordingly.
- `map_key_status` does **not** count against the quota.
- For more than 5000 tx / 10 min, either register multiple keys and use
  a [`Pool`], or email NASA FIRMS support for an elevated limit.

## Testing

```bash
cargo test                  # 35 offline unit tests + 2 doctests
cargo clippy --all-targets  # zero warnings
```

The live end-to-end harness hits the real FIRMS API and validates
every decoded record against a battery of invariants:

```bash
FIRMS_MAP_KEY=... cargo run --example fuzz --release
```

A typical run covers every endpoint, streams ~18k records across
multiple sources (MODIS NRT/SP, VIIRS SNPP/NOAA20/NOAA21, Landsat,
world query, historical SP, raw CSV), runs ~250k per-record invariant
checks, and completes in under 5 seconds for ~60 transactions of
quota.

A minimal set of gated live integration tests also runs under `cargo
test` whenever `FIRMS_MAP_KEY` is set, and is skipped cleanly otherwise
so CI without a key stays green.

## Project layout

```
src/
├── lib.rs         # public API re-exports + crate docs
├── client.rs      # Client, ClientBuilder, MapKeyStatus, URL builders
├── pool.rs        # multi-key Pool for parallel scraping
├── source.rs      # Source enum + Family dispatch
├── area.rs        # BoundingBox, Area, tile()
├── records.rs     # Typed fire records + helpers
├── rate_limit.rs  # Sliding-window limiter
└── error.rs       # thiserror Error type

examples/
├── smoke.rs       # minimal hello-world against live API
└── fuzz.rs        # full endpoint matrix + invariant validator

tests/
└── live.rs        # gated integration tests (skip without MAP_KEY)
```

## License

Licensed under either of:

- [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0)
- [MIT License](https://opensource.org/licenses/MIT)

at your option.

## Contributing

Issues and PRs welcome. Please run `cargo fmt`, `cargo clippy
--all-targets -- -D warnings`, and `cargo test` before submitting.

## Acknowledgments

Fire data courtesy of [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/),
part of NASA's Land, Atmosphere Near real-time Capability for EOS
(LANCE).

[`Pool`]: https://docs.rs/firms-rs/latest/firms_rs/struct.Pool.html
