//! Live integration test. Runs only when `FIRMS_MAP_KEY` is set in the
//! environment — otherwise every test in this file is a no-op so CI
//! without a key still passes cleanly.
//!
//! Charge: a handful of transactions against the 5000/10min budget.

use firms_rs::{BoundingBox, Client, Source, TryStreamExt};

fn key() -> Option<String> {
    std::env::var("FIRMS_MAP_KEY").ok()
}

#[tokio::test]
async fn live_map_key_status() {
    let Some(k) = key() else { return };
    let client = Client::new(k).unwrap();
    let status = client.map_key_status().await.expect("status");
    assert_eq!(status.transaction_limit, 5000);
    assert!(status.current_transactions <= status.transaction_limit);
}

#[tokio::test]
async fn live_data_availability() {
    let Some(k) = key() else { return };
    let client = Client::new(k).unwrap();
    let rows = client.data_availability(None).await.expect("availability");
    assert!(!rows.is_empty());
    assert!(rows.iter().any(|r| r.data_id.contains("VIIRS")));
    assert!(rows.iter().any(|r| r.data_id.contains("MODIS")));
}

#[tokio::test]
async fn live_area_query_decodes() {
    let Some(k) = key() else { return };
    let client = Client::new(k).unwrap();
    let bbox = BoundingBox::new(-124.5, 32.5, -114.0, 42.1).unwrap().area();
    let mut stream = client
        .area(Source::ViirsSnppNrt, bbox, 1, None)
        .await
        .expect("area");
    // Drain and sanity-check every record.
    while let Some(r) = stream.try_next().await.expect("stream err") {
        let lat = r.latitude();
        let lng = r.longitude();
        assert!((-90.0..=90.0).contains(&lat));
        assert!((-180.0..=180.0).contains(&lng));
        let dt = r.acq_datetime();
        assert!(dt.year() >= 2000);
        let cp = r.confidence_percent();
        assert!(cp <= 100);
    }
}
