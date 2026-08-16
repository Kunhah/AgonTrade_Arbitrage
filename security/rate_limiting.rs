use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy)]
pub struct RateLimit {
    pub requests: u32,
    pub window: Duration,
}

impl RateLimit {
    pub const fn per_minute(requests: u32) -> Self {
        Self {
            requests,
            window: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RateLimiter {
    entries: Arc<RwLock<HashMap<String, WindowState>>>,
}

#[derive(Debug, Clone)]
struct WindowState {
    started_at: Instant,
    count: u32,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self {
            entries: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn check(&self, key: &str, limit: RateLimit) -> bool {
        let now = Instant::now();
        let mut entries = self.entries.write().await;

        let state = entries.entry(key.to_string()).or_insert(WindowState {
            started_at: now,
            count: 0,
        });

        if now.duration_since(state.started_at) >= limit.window {
            state.started_at = now;
            state.count = 0;
        }

        if state.count >= limit.requests {
            return false;
        }

        state.count += 1;
        true
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}
