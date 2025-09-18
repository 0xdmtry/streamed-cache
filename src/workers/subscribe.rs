use crate::do_backoff;
use crate::types::RetryLimits;
use crate::{Api, City, Temperature};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;

pub fn spawn_subscribe_worker<T>(
    api: Arc<T>,
    results_for_sub: Arc<Mutex<HashMap<City, Temperature>>>,
    limits: RetryLimits,
) where
    T: Api + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let backoff_floor = Duration::from_millis(100);
        let backoff_ceil = Duration::from_millis(5_000);

        let mut attempt: u32 = 0;
        let mut sub_retries: u32 = 0; // count backoff events

        loop {
            let mut stream = api.subscribe().await;

            let mut made_progress = false;

            let mut had_error = false;

            // consume the stream; break out to re-subscribe on error or end
            while let Some(item) = stream.next().await {
                match item {
                    Ok((city, temp)) => {
                        made_progress = true;
                        let mut map = results_for_sub.lock().unwrap_or_else(|p| p.into_inner());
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
                if do_backoff(
                    &mut attempt,
                    &mut sub_retries,
                    limits.max_subscribe_retries,
                    backoff_floor,
                    backoff_ceil,
                )
                .await
                {
                    eprintln!(
                        "subscribe: retry limit has been reached; stopping re-subscribe loop"
                    );
                    break;
                }
            } else {
                attempt = 0;
                tokio::task::yield_now().await;
            }
        }
    });
}
