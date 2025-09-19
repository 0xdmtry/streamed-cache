use async_trait::async_trait;
use futures::{
    stream::{self, BoxStream},
    StreamExt,
};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use streamed_cache::{Api, City, StreamCache, Temperature};
use tokio::time::sleep;

struct FlakySubApi {
    sub_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Api for FlakySubApi {
    async fn fetch(&self) -> Result<HashMap<City, Temperature>, String> {
        // keep it empty; we're testing subscribe retry behavior
        Ok(HashMap::new())
    }

    async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>> {
        let n = self.sub_calls.fetch_add(1, Ordering::SeqCst);
        let v: Vec<Result<(City, Temperature), String>> = match n {
            0 => vec![Ok(("A".into(), 10)), Err("boom".into())], // first call errors
            1 => vec![Ok(("B".into(), 20))],                     // second call succeeds
            _ => vec![],                                         // afterwards quiet
        };
        stream::iter(v).boxed()
    }
}

#[tokio::test]
async fn resubscribes_after_error_and_applies_updates() {
    let api = FlakySubApi {
        sub_calls: Arc::new(AtomicUsize::new(0)),
    };
    let cache = StreamCache::new(api);
    sleep(Duration::from_millis(200)).await;

    // both A and B should be present
    assert_eq!(cache.get("A"), Some(10));
    assert_eq!(cache.get("B"), Some(20));
}
