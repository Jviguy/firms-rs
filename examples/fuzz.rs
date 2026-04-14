//! End-to-end validator / fuzz harness.
//!
//! Run with:  FIRMS_MAP_KEY=... cargo run --example fuzz --release
//!
//! Exercises every endpoint with a matrix of sources, areas and date
//! offsets, and asserts invariants on every decoded record. Designed to
//! stay well under the 5000 tx / 10-min budget — total cost is printed
//! at the end via the map_key_status endpoint.

use firms_rs::{
    Area, BoundingBox, Client, Confidence, DataAvailability, FireRecord, Source, StreamExt,
    TryStreamExt,
};
use std::time::Instant;
use time::{Date, Duration, OffsetDateTime};

// ---------- small helpers --------------------------------------------------

#[derive(Default)]
struct Report {
    passed: u32,
    failed: u32,
    records_seen: u64,
    checks_run: u64,
}

impl Report {
    fn pass(&mut self, name: &str) {
        self.passed += 1;
        println!("  PASS  {name}");
    }
    fn fail(&mut self, name: &str, err: impl std::fmt::Display) {
        self.failed += 1;
        println!("  FAIL  {name}: {err}");
    }
}

/// Assert every invariant on a record. Returns the number of checks run
/// so the report can show it was non-trivial.
fn validate_record(rec: &FireRecord, today: Date) -> Result<u32, String> {
    let mut checks = 0u32;
    let lat = rec.latitude();
    let lng = rec.longitude();
    let d = rec.acq_date();
    let t = rec.acq_time_hhmm();

    checks += 1;
    if !(-90.0..=90.0).contains(&lat) {
        return Err(format!("lat out of range: {lat}"));
    }
    checks += 1;
    if !(-180.0..=180.0).contains(&lng) {
        return Err(format!("lng out of range: {lng}"));
    }
    checks += 1;
    if !lat.is_finite() || !lng.is_finite() {
        return Err("non-finite coordinate".into());
    }
    checks += 1;
    // acq_date should not be in the future and not absurdly old.
    if d > today {
        return Err(format!("acq_date in future: {d}"));
    }
    checks += 1;
    let min_d = today - Duration::days(30 * 365); // ~30 yrs
    if d < min_d {
        return Err(format!("acq_date absurdly old: {d}"));
    }
    checks += 1;
    // HHMM: hours 0-23, minutes 0-59.
    let hh = t / 100;
    let mm = t % 100;
    if hh > 23 || mm > 59 {
        return Err(format!("bad acq_time HHMM: {t:04}"));
    }

    // ---- derived helpers -------------------------------------------------
    checks += 1;
    let dt = rec.acq_datetime();
    if dt.date() != d {
        return Err(format!("acq_datetime date mismatch: {dt} vs {d}"));
    }
    checks += 1;
    let cp = rec.confidence_percent();
    if cp > 100 {
        return Err(format!("confidence_percent > 100: {cp}"));
    }
    checks += 1;
    if let Some(quad) = rec.pixel_footprint() {
        // Footprint must contain the reported point (within tolerance).
        let (s_lat, w_lng) = quad[0];
        let (_, e_lng) = quad[1];
        let (n_lat, _) = quad[2];
        let tol = 1e-6;
        if lat < s_lat - tol || lat > n_lat + tol || lng < w_lng - tol || lng > e_lng + tol {
            return Err(format!(
                "footprint doesn't contain point: {lat},{lng} not in {s_lat}..{n_lat},{w_lng}..{e_lng}"
            ));
        }
    }

    match rec {
        FireRecord::Modis(m) => {
            checks += 1;
            if !(200.0..=600.0).contains(&m.brightness) {
                return Err(format!("modis brightness suspicious: {}", m.brightness));
            }
            checks += 1;
            if m.confidence > 100 {
                return Err(format!("modis confidence > 100: {}", m.confidence));
            }
            checks += 1;
            if m.frp < 0.0 || !m.frp.is_finite() {
                return Err(format!("modis frp bad: {}", m.frp));
            }
            checks += 1;
            if m.scan <= 0.0 || m.track <= 0.0 {
                return Err("modis scan/track non-positive".into());
            }
        }
        FireRecord::Viirs(v) => {
            checks += 1;
            if !(200.0..=400.0).contains(&v.bright_ti4) {
                return Err(format!("viirs bright_ti4 suspicious: {}", v.bright_ti4));
            }
            checks += 1;
            if !(200.0..=400.0).contains(&v.bright_ti5) {
                return Err(format!("viirs bright_ti5 suspicious: {}", v.bright_ti5));
            }
            checks += 1;
            if v.frp < 0.0 || !v.frp.is_finite() {
                return Err(format!("viirs frp bad: {}", v.frp));
            }
            checks += 1;
            if let Confidence::Numeric(n) = v.confidence
                && n > 100
            {
                return Err(format!("viirs numeric confidence > 100: {n}"));
            }
            checks += 1;
            if v.scan <= 0.0 || v.track <= 0.0 {
                return Err("viirs scan/track non-positive".into());
            }
        }
        FireRecord::Landsat(l) => {
            checks += 1;
            if let Some(p) = l.path
                && !(1..=233).contains(&p)
            {
                return Err(format!("landsat path out of range: {p}"));
            }
            checks += 1;
            if let Some(r) = l.row
                && !(1..=248).contains(&r)
            {
                return Err(format!("landsat row out of range: {r}"));
            }
        }
    }
    Ok(checks)
}

/// Drain an area/country stream, validate every record, collect stats.
async fn drain_and_validate(
    label: &str,
    stream: impl futures_util::Stream<Item = firms_rs::Result<FireRecord>> + Unpin,
    today: Date,
    report: &mut Report,
) {
    let mut stream = stream;
    let mut n = 0u64;
    let mut checks = 0u64;
    let mut first_err: Option<String> = None;
    while let Some(next) = stream.try_next().await.transpose() {
        match next {
            Ok(rec) => match validate_record(&rec, today) {
                Ok(c) => {
                    checks += c as u64;
                    n += 1;
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(format!("record {}: {e}", n + 1));
                    }
                    n += 1;
                }
            },
            Err(e) => {
                first_err = Some(format!("stream err after {n}: {e}"));
                break;
            }
        }
    }
    report.records_seen += n;
    report.checks_run += checks;
    match first_err {
        Some(e) => report.fail(label, format!("{n} records, {e}")),
        None => report.pass(&format!("{label}  ({n} records, {checks} checks)")),
    }
}

// ---------- test matrix ----------------------------------------------------

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> firms_rs::Result<()> {
    let key = std::env::var("FIRMS_MAP_KEY").expect("FIRMS_MAP_KEY env var");
    let client = Client::new(key)?;
    let today: Date = OffsetDateTime::now_utc().date();
    let started = Instant::now();
    let mut report = Report::default();

    println!("=== map_key_status (before) ===");
    let before = client.map_key_status().await?;
    println!("  {before:?}");

    // ---- 1. data_availability (ALL + one specific source) ----------------
    println!("\n=== data_availability ===");
    match client.data_availability(None).await {
        Ok(rows) => match check_availability(&rows) {
            Ok(()) => report.pass(&format!("ALL ({} rows)", rows.len())),
            Err(e) => report.fail("ALL", e),
        },
        Err(e) => report.fail("ALL", e),
    }
    match client.data_availability(Some(Source::ViirsSnppNrt)).await {
        Ok(rows) => {
            let ok = rows.iter().any(|r| r.data_id.contains("VIIRS"));
            if ok {
                report.pass(&format!("VIIRS_SNPP_NRT ({} rows)", rows.len()));
            } else {
                report.fail("VIIRS_SNPP_NRT", "no VIIRS rows returned");
            }
        }
        Err(e) => report.fail("VIIRS_SNPP_NRT", e),
    }

    // ---- 2. area — matrix over all NRT sources ---------------------------
    // Small bbox over California to keep payloads bounded.
    let calif = BoundingBox::new(-124.5, 32.5, -114.0, 42.1)?.area();

    println!("\n=== area (NRT sources, CA bbox, 1 day, latest) ===");
    for src in [
        Source::ModisNrt,
        Source::ViirsSnppNrt,
        Source::ViirsNoaa20Nrt,
        Source::ViirsNoaa21Nrt,
    ] {
        match client.area(src, calif, 1, None).await {
            Ok(s) => drain_and_validate(&format!("{src}"), s, today, &mut report).await,
            Err(e) => report.fail(&src.to_string(), e),
        }
    }

    // ---- 3. area with historical date ------------------------------------
    println!("\n=== area (historical date, SP source) ===");
    // MODIS SP goes back decades — query a date known to have fires.
    let hist_date = Date::from_calendar_date(2020, time::Month::August, 20).unwrap();
    let hist_bbox = BoundingBox::new(-124.0, 36.0, -119.0, 41.0)?.area(); // CA megafires
    match client
        .area(Source::ModisSp, hist_bbox, 3, Some(hist_date))
        .await
    {
        Ok(s) => {
            drain_and_validate("MODIS_SP 2020-08-20 +3d", s, today, &mut report).await;
        }
        Err(e) => report.fail("MODIS_SP historical", e),
    }

    // ---- 4. area over a much larger region (rate-limit cost = 2) ---------
    println!("\n=== area (S. America, VIIRS_SNPP_NRT, 2 days) ===");
    let samerica = BoundingBox::new(-82.0, -56.0, -34.0, 13.0)?.area();
    match client.area(Source::ViirsSnppNrt, samerica, 2, None).await {
        Ok(s) => drain_and_validate("VIIRS_SNPP_NRT S.America 2d", s, today, &mut report).await,
        Err(e) => report.fail("S.America", e),
    }

    // ---- 5. area = world (expensive, cost = 1) ---------------------------
    println!("\n=== area world, MODIS_NRT 1 day ===");
    match client.area(Source::ModisNrt, Area::World, 1, None).await {
        Ok(s) => drain_and_validate("WORLD MODIS_NRT 1d", s, today, &mut report).await,
        Err(e) => report.fail("WORLD MODIS_NRT", e),
    }

    // ---- 6. Landsat (US/Canada only) -------------------------------------
    println!("\n=== area Landsat (US bbox) ===");
    let us = BoundingBox::new(-125.0, 24.0, -66.0, 49.5)?.area();
    match client.area(Source::LandsatNrt, us, 1, None).await {
        Ok(s) => drain_and_validate("LANDSAT_NRT US", s, today, &mut report).await,
        Err(e) => report.fail("LANDSAT_NRT", e),
    }

    // ---- 7. country endpoint (docs say unavailable — try anyway) --------
    println!("\n=== country endpoint ===");
    match client.country(Source::ViirsSnppNrt, "USA", 1, None).await {
        Ok(s) => drain_and_validate("country USA VIIRS", s, today, &mut report).await,
        Err(e) => {
            // Not a hard fail — endpoint is documented as unavailable.
            println!("  SKIP  country: {e}");
        }
    }

    // ---- 8. raw CSV passthrough ------------------------------------------
    println!("\n=== area_raw_csv ===");
    match client
        .area_raw_csv(Source::ViirsSnppNrt, calif, 1, None)
        .await
    {
        Ok(mut s) => {
            let mut total = 0usize;
            let mut header_ok = false;
            while let Some(chunk) = s.next().await {
                match chunk {
                    Ok(b) => {
                        if !header_ok && b.starts_with(b"latitude,longitude") {
                            header_ok = true;
                        }
                        total += b.len();
                    }
                    Err(e) => {
                        report.fail("raw csv", e);
                        break;
                    }
                }
            }
            if header_ok {
                report.pass(&format!("raw csv VIIRS CA 1d ({total} bytes)"));
            } else {
                report.fail("raw csv", "missing header row");
            }
        }
        Err(e) => report.fail("raw csv", e),
    }

    // ---- 9. validation — reject bad inputs -------------------------------
    println!("\n=== input validation ===");
    check_err(
        "bbox west>=east",
        BoundingBox::new(10.0, 0.0, 5.0, 10.0).err(),
        &mut report,
    );
    check_err(
        "bbox lat>90",
        BoundingBox::new(0.0, 0.0, 10.0, 91.0).err(),
        &mut report,
    );
    check_err(
        "day_range=0",
        client.area(Source::ModisNrt, calif, 0, None).await.err(),
        &mut report,
    );
    check_err(
        "day_range=99",
        client.area(Source::ModisNrt, calif, 99, None).await.err(),
        &mut report,
    );
    check_err(
        "bad country code",
        client
            .country(Source::ModisNrt, "not a code!", 1, None)
            .await
            .err(),
        &mut report,
    );

    // ---- done ------------------------------------------------------------
    let after = client.map_key_status().await?;
    let used = after
        .current_transactions
        .saturating_sub(before.current_transactions);
    println!("\n=== map_key_status (after) ===");
    println!("  {after:?}");
    println!("  tx used by this run: {used}");

    let elapsed = started.elapsed();
    println!("\n=== summary ===");
    println!("  passed:       {}", report.passed);
    println!("  failed:       {}", report.failed);
    println!("  records seen: {}", report.records_seen);
    println!("  invariant checks: {}", report.checks_run);
    println!("  elapsed: {elapsed:.2?}");
    if report.failed > 0 {
        std::process::exit(1);
    }
    Ok(())
}

fn check_availability(rows: &[DataAvailability]) -> Result<(), String> {
    if rows.is_empty() {
        return Err("no rows".into());
    }
    // Expect at least one NRT entry and one SP entry.
    let has_nrt = rows.iter().any(|r| r.data_id.ends_with("_NRT"));
    let has_sp = rows.iter().any(|r| r.data_id.ends_with("_SP"));
    if !has_nrt || !has_sp {
        return Err("missing NRT or SP row".into());
    }
    Ok(())
}

fn check_err<E: std::fmt::Debug>(name: &str, err: Option<E>, report: &mut Report) {
    match err {
        Some(_) => report.pass(name),
        None => report.fail(name, "expected validation error, got Ok"),
    }
}
