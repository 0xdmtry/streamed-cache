use std::time::Duration;

pub type City = String;
pub type Temperature = u64;

#[derive(Clone, Copy, Debug)]
pub struct RetryLimits {
    pub max_fetch_retries: Option<u32>,
    pub max_subscribe_retries: Option<u32>,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub retry_limits: RetryLimits,
    pub backoff_floor: Duration, // ms
    pub backoff_ceil: Duration,  // s
    pub miss_channel_bound: usize,
    pub fetch_on_miss_enabled: bool, // enable/disable miss-aggregator
    pub periodic_fetch_interval: Option<Duration>, // None = off; Some(dur) = on
    pub extra_fetch_min_interval: Option<Duration>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            retry_limits: RetryLimits::infinite(),
            backoff_floor: Duration::from_millis(100),
            backoff_ceil: Duration::from_millis(5_000),
            miss_channel_bound: 1024,
            fetch_on_miss_enabled: true,
            periodic_fetch_interval: None,  // off by default
            extra_fetch_min_interval: None, // off by default
        }
    }
}

impl RetryLimits {
    pub fn infinite() -> Self {
        Self {
            max_fetch_retries: None,
            max_subscribe_retries: None,
        }
    }
}
