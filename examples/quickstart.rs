use std::{collections::HashMap, time::Duration};

use futures::{stream, StreamExt};
use tokio::time::sleep;

use futures::stream::BoxStream;
use streamed_cache::{Api, City, StreamCache, Temperature};

struct DemoApi;

#[async_trait::async_trait]
impl Api for DemoApi {
    // Simulate a slow snapshot: comes after the subscribe updates
    async fn fetch(&self) -> Result<HashMap<City, Temperature>, String> {
        sleep(Duration::from_millis(50)).await;
        let mut m = HashMap::new();
        m.insert("Berlin".to_string(), 29);
        m.insert("Paris".to_string(), 31);
        Ok(m)
    }

    // Emit a couple of updates quickly; stream can end after that for the demo
    async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>> {
        let updates = vec![
            Ok(("London".to_string(), 27)),
            Ok(("Paris".to_string(), 32)), // should overwrite over fetch's 31
        ];
        stream::iter(updates).chain(stream::pending()).boxed()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cache = StreamCache::new(DemoApi);

    // Giving the background worker a moment to apply subscribe + fetch
    sleep(Duration::from_millis(120)).await;

    println!("Berlin: {:?}", cache.get("Berlin")); // Some(29) <-- from fetch
    println!("London: {:?}", cache.get("London")); // Some(27) <-- from subscribe
    println!("Paris: {:?}", cache.get("Paris")); // Some(32) <-- subscribe overwrites
}
