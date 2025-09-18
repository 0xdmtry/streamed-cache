use futures::StreamExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::types::{City, Temperature};
use crate::Api;

pub struct StreamCache {
    pub(crate) results: Arc<Mutex<HashMap<City, Temperature>>>,
}

impl StreamCache {
    pub fn new(api: impl Api) -> Self {
        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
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
                        // back off on error regardless of progress
                        let factor = 1u32 << attempt.min(10);
                        let mut delay = backoff_floor.saturating_mul(factor);
                        if delay > backoff_ceil {
                            delay = backoff_ceil;
                        }
                        tokio::time::sleep(delay).await;
                        attempt = attempt.saturating_add(1);
                    } else if made_progress {
                        attempt = 0;
                        tokio::task::yield_now().await;
                    } else {
                        let factor = 1u32 << attempt.min(10);
                        let mut delay = backoff_floor.saturating_mul(factor);
                        if delay > backoff_ceil {
                            delay = backoff_ceil;
                        }
                        tokio::time::sleep(delay).await;
                        attempt = attempt.saturating_add(1);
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

                loop {
                    match api_fetch.fetch().await {
                        Ok(snapshot) => {
                            let mut map =
                                results_for_fetch.lock().unwrap_or_else(|p| p.into_inner());
                            for (city, temp) in snapshot {
                                map.entry(city).or_insert(temp);
                            }

                            break;
                        }
                        Err(e) => {
                            eprintln!("fetch error: {e}");
                            let factor = 1u32 << attempt.min(10);
                            let mut delay = backoff_floor.saturating_mul(factor);

                            if delay > backoff_ceil {
                                delay = backoff_ceil;
                            }

                            attempt = attempt.saturating_add(1);
                            tokio::time::sleep(delay).await;
                        }
                    }
                }
            });
        }
    }
}
