use async_trait::async_trait;
use futures::{
    future,
    stream::select,
    stream::{self, BoxStream},
    FutureExt, StreamExt,
};
use maplit::hashmap;
use std::{collections::HashMap, sync::Arc, time::Duration};
use streamed_cache::{Api, City, StreamCache, Temperature};
use tokio::{sync::Notify, time::sleep};

#[derive(Default)]
struct TestApi {
    signal: Arc<Notify>,
}

#[async_trait]
impl Api for TestApi {
    async fn fetch(&self) -> Result<HashMap<City, Temperature>, String> {
        // unblock after subscribe started
        self.signal.notified().await;
        Ok(hashmap! { "Berlin".into() => 29, "Paris".into() => 31 })
    }

    async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>> {
        let updates = vec![Ok(("London".into(), 27)), Ok(("Paris".into(), 32))];
        let s = select(
            stream::iter(updates),
            async {
                self.signal.notify_one();
                future::pending().await
            }
            .into_stream(),
        );
        s.boxed()
    }
}

#[tokio::test]
async fn happy_path_subscribe_first_gap_fill_fetch() {
    let cache = StreamCache::new(TestApi::default());
    sleep(Duration::from_millis(150)).await;

    assert_eq!(cache.get("Berlin"), Some(29)); // from fetch
    assert_eq!(cache.get("London"), Some(27)); // from subscribe
    assert_eq!(cache.get("Paris"), Some(32)); // subscribe overwrote fetch(31)
}
