use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

/// Sliding-window rate limiter.
///
/// The FIRMS API enforces 5000 transactions per 10 minutes per
/// MAP_KEY. This limiter records a timestamp for every successful
/// acquisition and sleeps until the oldest recorded timestamp falls
/// outside the window when the caller would otherwise exceed capacity.
#[derive(Clone, Debug)]
pub struct RateLimiter(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    capacity: u32,
    window: Duration,
    history: Mutex<VecDeque<Instant>>,
}

impl RateLimiter {
    /// FIRMS default: 5000 requests / 10 minutes.
    pub fn firms_default() -> Self {
        Self::new(5000, Duration::from_secs(600))
    }

    pub fn new(capacity: u32, window: Duration) -> Self {
        Self(Arc::new(Inner {
            capacity,
            window,
            history: Mutex::new(VecDeque::with_capacity(capacity as usize)),
        }))
    }

    /// Reserve `n` transaction slots, awaiting until they are available.
    pub async fn acquire(&self, n: u32) {
        if n == 0 {
            return;
        }
        loop {
            let wait = {
                let mut hist = self.0.history.lock().await;
                let now = Instant::now();
                let cutoff = now - self.0.window;
                while let Some(&front) = hist.front() {
                    if front < cutoff {
                        hist.pop_front();
                    } else {
                        break;
                    }
                }
                if hist.len() as u32 + n <= self.0.capacity {
                    for _ in 0..n {
                        hist.push_back(now);
                    }
                    return;
                }
                let needed = hist.len() as u32 + n - self.0.capacity;
                // Wait until the `needed`-th entry from the front expires.
                let target = *hist.get(needed as usize - 1).expect("index in range");
                (target + self.0.window).saturating_duration_since(now) + Duration::from_millis(5)
            };
            sleep(wait).await;
        }
    }

    /// Current utilization (completed + pending transactions in window).
    pub async fn in_flight(&self) -> u32 {
        let hist = self.0.history.lock().await;
        hist.len() as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant as TokioInstant;

    #[tokio::test]
    async fn acquire_under_capacity_is_instant() {
        let rl = RateLimiter::new(5, Duration::from_secs(60));
        let t0 = TokioInstant::now();
        for _ in 0..5 {
            rl.acquire(1).await;
        }
        assert!(t0.elapsed() < Duration::from_millis(50));
        assert_eq!(rl.in_flight().await, 5);
    }

    #[tokio::test]
    async fn acquire_zero_is_noop() {
        let rl = RateLimiter::new(1, Duration::from_secs(60));
        rl.acquire(0).await;
        assert_eq!(rl.in_flight().await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn blocks_until_window_slides() {
        let rl = RateLimiter::new(2, Duration::from_millis(500));
        rl.acquire(1).await;
        rl.acquire(1).await;
        let t0 = TokioInstant::now();
        rl.acquire(1).await; // must wait ~500ms
        let waited = t0.elapsed();
        assert!(waited >= Duration::from_millis(490), "{:?}", waited);
    }

    #[tokio::test(start_paused = true)]
    async fn charges_multi_unit_cost() {
        let rl = RateLimiter::new(3, Duration::from_millis(500));
        rl.acquire(3).await;
        assert_eq!(rl.in_flight().await, 3);
        let t0 = TokioInstant::now();
        rl.acquire(1).await;
        assert!(t0.elapsed() >= Duration::from_millis(490));
    }
}
