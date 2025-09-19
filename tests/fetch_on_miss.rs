use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use streamed_cache::{Api, City, Config, StreamCache, Temperature};
use tokio::time::sleep;

struct MissApi {
    fetch_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Api for MissApi {
    async fn fetch(&self) -> Result<HashMap<City, Temperature>, String> {
        let call = self.fetch_calls.fetch_add(1, Ordering::SeqCst) + 1;
        // 1st call (bootstrap): empty; 2nd call (triggered by miss): returns Rome
        if call == 1 {
            Ok(HashMap::new())
        } else {
            let mut m = HashMap::new();
            m.insert("Rome".to_string(), 28);
            Ok(m)
        }
    }

    async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>> {
        // no live updates in this test
        stream::iter(Vec::<Result<(City, Temperature), String>>::new()).boxed()
    }
}

#[tokio::test]
async fn get_or_enqueue_triggers_extra_fetch_and_fills_gap() {
    let api = MissApi {
        fetch_calls: Arc::new(AtomicUsize::new(0)),
    };
    // enable fetch-on-miss (default is true), keep other defaults
    let cache = StreamCache::with_config(api, Config::default());

    // Not present yet
    assert_eq!(cache.get("Rome"), None);

    // Hint a miss; returns None immediately
    assert_eq!(cache.get_or_enqueue("Rome"), None);

    // Allow bootstrap(empties) + extra fetch to run
    sleep(Duration::from_millis(200)).await;

    assert_eq!(cache.get("Rome"), Some(28));
}
