use futures::StreamExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::types::{City, RetryLimits, Temperature};
use crate::Api;

pub struct StreamCache {
    pub(crate) results: Arc<Mutex<HashMap<City, Temperature>>>,
    retry_limits: RetryLimits,
}

impl StreamCache {
    pub fn new(api: impl Api) -> Self {
        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
            retry_limits: RetryLimits::infinite(), // default — no bounds
        };
        instance.update_in_background(api);
        instance
    }

    // Constructor to set bounds for the retry
    pub fn with_retry_limits(api: impl Api, limits: RetryLimits) -> Self {
        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
            retry_limits: limits,
        };
        instance.update_in_background(api);
        instance
    }

    pub fn get(&self, key: &str) -> Option<Temperature> {
        let map = self.results.lock().unwrap_or_else(|p| p.into_inner());
        map.get(key).copied()
    }

    pub fn update_in_background<T>(&self, api: T)
    where
        T: Api + Send + Sync + 'static,
    {
        let limits = self.retry_limits;
        let api = Arc::new(api);

        let results_for_sub = Arc::clone(&self.results);
        let results_for_fetch = Arc::clone(&self.results);

        // subscription-first: drive the subscription; re-subscribe on error/end with backoff
        {
            let api_sub = Arc::clone(&api);

            tokio::spawn(async move {
                let backoff_floor = Duration::from_millis(100);
                let backoff_ceil = Duration::from_millis(5_000);

                let mut attempt: u32 = 0;
                let mut sub_retries: u32 = 0; // count backoff events

                loop {
                    let mut stream = api_sub.subscribe().await;

                    let mut made_progress = false;

                    let mut had_error = false;

                    // consume the stream; break out to re-subscribe on error or end
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok((city, temp)) => {
                                made_progress = true;
                                let mut map =
                                    results_for_sub.lock().unwrap_or_else(|p| p.into_inner());
                                map.insert(city, temp);
                            }
                            Err(e) => {
                                eprintln!("subscribe error: {e}");
                                had_error = true;
                                break;
                            }
                        }
                    }

                    if had_error {
                        if let Some(max) = limits.max_subscribe_retries {
                            if sub_retries >= max {
                                eprintln!("subscribe: retry limit has been reached ({max}); stopping re-subscribe loop");
                                break;
                            }
                        }
                        // back off on error regardless of progress
                        let factor = 1u32 << attempt.min(10);
                        let mut delay = backoff_floor.saturating_mul(factor);
                        if delay > backoff_ceil {
                            delay = backoff_ceil;
                        }
                        tokio::time::sleep(delay).await;
                        attempt = attempt.saturating_add(1);
                        sub_retries = sub_retries.saturating_add(1);
                    } else if made_progress {
                        attempt = 0;
                        tokio::task::yield_now().await;
                    } else {
                        if let Some(max) = limits.max_subscribe_retries {
                            if sub_retries >= max {
                                eprintln!("subscribe: retry limit has been reached ({max}); stopping re-subscribe loop");
                                break;
                            }
                        }
                        let factor = 1u32 << attempt.min(10);
                        let mut delay = backoff_floor.saturating_mul(factor);
                        if delay > backoff_ceil {
                            delay = backoff_ceil;
                        }
                        tokio::time::sleep(delay).await;
                        attempt = attempt.saturating_add(1);
                        sub_retries = sub_retries.saturating_add(1);
                    }
                }
            });
        }

        // one-shot fetch: retry with bounded backoff until it succeeds; gap-fill only
        {
            let api_fetch = Arc::clone(&api);
            tokio::spawn(async move {
                let backoff_floor = Duration::from_millis(100);
                let backoff_ceil = Duration::from_millis(5_000);

                let mut attempt: u32 = 0;
                let mut fetch_retries: u32 = 0; // backoff count on the fetch

                loop {
                    match api_fetch.fetch().await {
                        Ok(snapshot) => {
                            let mut map =
                                results_for_fetch.lock().unwrap_or_else(|p| p.into_inner());
                            for (city, temp) in snapshot {
                                map.entry(city).or_insert(temp);
                            }

                            break; // bootstrap done
                        }
                        Err(e) => {
                            if let Some(max) = limits.max_fetch_retries {
                                if fetch_retries >= max {
                                    eprintln!("fetch: retry limit has been reached ({max}); stopping re-fetch loop");
                                    break; // stop retrying; cache runs subscribe-only
                                }
                            }

                            eprintln!("fetch error: {e}");
                            let factor = 1u32 << attempt.min(10);
                            let mut delay = backoff_floor.saturating_mul(factor);

                            if delay > backoff_ceil {
                                delay = backoff_ceil;
                            }

                            attempt = attempt.saturating_add(1);
                            fetch_retries = fetch_retries.saturating_add(1);
                            tokio::time::sleep(delay).await;
                        }
                    }
                }
            });
        }
    }
}
