use crate::do_backoff;
use crate::types::RetryLimits;
use crate::{Api, City, Temperature};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub fn spawn_fetch_bootstrap<T>(
    api: Arc<T>,
    results_for_fetch: Arc<Mutex<HashMap<City, Temperature>>>,
    limits: RetryLimits,
    inflight: Arc<AtomicBool>,
) where
    T: Api + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let backoff_floor = Duration::from_millis(100);
        let backoff_ceil = Duration::from_millis(5_000);

        // claim in-flight for the whole bootstrap retry loop
        inflight.store(true, Ordering::SeqCst);

        let mut attempt: u32 = 0;
        let mut fetch_retries: u32 = 0; // backoff count on the fetch

        loop {
            match api.fetch().await {
                Ok(snapshot) => {
                    let mut map = results_for_fetch.lock().unwrap_or_else(|p| p.into_inner());
                    for (city, temp) in snapshot {
                        map.entry(city).or_insert(temp);
                    }

                    break; // bootstrap done
                }
                Err(e) => {
                    eprintln!("fetch error: {e}");
                    if do_backoff(
                        &mut attempt,
                        &mut fetch_retries,
                        limits.max_fetch_retries,
                        backoff_floor,
                        backoff_ceil,
                    )
                    .await
                    {
                        eprintln!("fetch: retry limit has been reached; stopping re-fetch loop");
                        break; // stop retrying; cache runs subscribe-only
                    }
                }
            }
        }

        inflight.store(false, Ordering::SeqCst); // release
    });
}
