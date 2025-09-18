use crate::do_backoff;
use crate::types::RetryLimits;
use crate::{Api, City, Temperature};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
pub fn spawn_miss_aggregator<T>(
    api: Arc<T>,
    results_for_fetch: Arc<Mutex<HashMap<City, Temperature>>>,
    limits: RetryLimits,
    inflight: Arc<AtomicBool>,
    mut miss_rx: mpsc::Receiver<City>,
) where
    T: Api + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let backoff_floor = Duration::from_millis(100);
        let backoff_ceil = Duration::from_millis(5_000);

        let mut attempt: u32 = 0;
        let mut fetch_retries: u32 = 0;

        while miss_rx.recv().await.is_some() {
            if inflight
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                continue; // someone else started a fetch
            }

            // drain hints
            while miss_rx.try_recv().is_ok() {}

            // Run one extra snapshot fetch (with bounded retries).
            loop {
                match api.fetch().await {
                    Ok(snapshot) => {
                        let mut map = results_for_fetch.lock().unwrap_or_else(|p| p.into_inner());
                        for (city, temp) in snapshot {
                            map.entry(city).or_insert(temp); // gap-fill only
                        }
                        attempt = 0;
                        fetch_retries = 0;
                        break; // done with this extra fetch
                    }
                    Err(e) => {
                        eprintln!("extra fetch error: {e}");
                        if do_backoff(
                            &mut attempt,
                            &mut fetch_retries,
                            limits.max_fetch_retries,
                            backoff_floor,
                            backoff_ceil,
                        )
                        .await
                        {
                            eprintln!("extra fetch: retry limit reached; abandoning this attempt");
                            attempt = 0;
                            fetch_retries = 0;
                            break;
                        }
                    }
                }
            }

            inflight.store(false, Ordering::SeqCst); // release the slot
        }
    });
}
