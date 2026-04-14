//! Smoke test: run with `FIRMS_MAP_KEY=... cargo run --example smoke`.
use firms_rs::{BoundingBox, Client, Source, TryStreamExt};

#[tokio::main]
async fn main() -> firms_rs::Result<()> {
    let key = std::env::var("FIRMS_MAP_KEY").expect("FIRMS_MAP_KEY env var");
    let client = Client::new(key)?;

    // 1. Map key status
    match client.map_key_status().await {
        Ok(s) => println!("status: {:?}", s),
        Err(e) => eprintln!("status error: {e}"),
    }

    // 2. Data availability for all sensors
    match client.data_availability(None).await {
        Ok(rows) => {
            println!("availability rows: {}", rows.len());
            for r in rows.iter().take(4) {
                println!("  {} [{} .. {}]", r.data_id, r.min_date, r.max_date);
            }
        }
        Err(e) => eprintln!("availability error: {e}"),
    }

    // 3. Area query — continental USA, 1 day, VIIRS SNPP NRT
    let bbox = BoundingBox::new(-125.0, 24.0, -66.0, 49.5)?.area();
    let mut stream = client.area(Source::ViirsSnppNrt, bbox, 1, None).await?;
    let mut n = 0usize;
    let mut sample = None;
    while let Some(rec) = stream.try_next().await? {
        if sample.is_none() {
            sample = Some(format!("{:?}", rec));
        }
        n += 1;
    }
    println!("area records: {n}");
    if let Some(s) = sample {
        println!("first: {s}");
    }
    Ok(())
}
