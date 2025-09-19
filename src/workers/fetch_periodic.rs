use crate::types::RetryLimits;
use crate::{do_backoff, Config};
use crate::{Api, City, Temperature};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub fn spawn_periodic_fetch<T>(
    api: Arc<T>,
    results_for_fetch: Arc<Mutex<HashMap<City, Temperature>>>,
    limits: RetryLimits,
    inflight: Arc<AtomicBool>,
    interval: Duration,
    cfg: Config,
) where
    T: Api + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let backoff_floor = cfg.backoff_floor;
        let backoff_ceil = cfg.backoff_ceil;

        let mut ticker = tokio::time::interval(interval);

        loop {
            ticker.tick().await;

            // If a fetch is already running (bootstrap or extra), skip this tick
            if inflight
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                continue;
            }

            // Bounded-retry snapshot fetch for this tick.
            let mut attempt: u32 = 0;
            let mut retries: u32 = 0;

            loop {
                match api.fetch().await {
                    Ok(snapshot) => {
                        let mut map = results_for_fetch.lock().unwrap_or_else(|p| p.into_inner());
                        for (city, temp) in snapshot {
                            map.entry(city).or_insert(temp); // gap-fill only
                        }
                        break;
                    }
                    Err(e) => {
                        eprintln!("periodic fetch error: {e}");
                        if do_backoff(
                            &mut attempt,
                            &mut retries,
                            limits.max_fetch_retries,
                            backoff_floor,
                            backoff_ceil,
                        )
                        .await
                        {
                            eprintln!("periodic fetch: retry limit reached; skipping this cycle");
                            break;
                        }
                    }
                }
            }

            // Release so other fetch paths (miss/bootstrap) can proceed
            inflight.store(false, Ordering::SeqCst);
        }
    });
}
