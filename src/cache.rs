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

                    if had_error || !made_progress {
                        if Self::do_backoff(
                            &mut attempt,
                            &mut sub_retries,
                            limits.max_subscribe_retries,
                            backoff_floor,
                            backoff_ceil,
                        )
                        .await
                        {
                            eprintln!("subscribe: retry limit has been reached; stopping re-subscribe loop");
                            break;
                        }
                    } else {
                        attempt = 0;
                        tokio::task::yield_now().await;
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
                            eprintln!("fetch error: {e}");
                            if Self::do_backoff(
                                &mut attempt,
                                &mut fetch_retries,
                                limits.max_fetch_retries,
                                backoff_floor,
                                backoff_ceil,
                            )
                            .await
                            {
                                eprintln!(
                                    "fetch: retry limit has been reached; stopping re-fetch loop"
                                );
                                break; // stop retrying; cache runs subscribe-only
                            }
                        }
                    }
                }
            });
        }
    }

    #[inline]
    async fn do_backoff(
        attempt: &mut u32,
        retries: &mut u32,
        max_retries: Option<u32>,
        floor: Duration,
        ceil: Duration,
    ) -> bool {
        if let Some(max) = max_retries {
            if *retries >= max {
                return true;
            }
        }

        let a = *attempt;
        let factor = 1u32 << a.min(10);
        let mut delay = floor.saturating_mul(factor);
        if delay > ceil {
            delay = ceil;
        }

        tokio::time::sleep(delay).await;

        *attempt = attempt.saturating_add(1);
        *retries = retries.saturating_add(1);

        false
    }
}
