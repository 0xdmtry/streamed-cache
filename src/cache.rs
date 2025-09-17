use futures::StreamExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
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
        let results = self.results.lock().expect("poisoned");
        results.get(key).copied()
    }

    pub fn update_in_background<T>(&self, api: T)
    where
        T: Api + Send + Sync + 'static,
    {
        let api = Arc::new(api);

        let results_for_sub = Arc::clone(&self.results);
        let results_for_fetch = Arc::clone(&self.results);

        // Consuming updates immidiatly
        {
            let api_sub = Arc::clone(&api);
            tokio::spawn(async move {
                let mut stream = api_sub.subscribe().await;
                while let Some(item) = stream.next().await {
                    match item {
                        Ok((city, temp)) => {
                            if let Ok(mut map) = results_for_sub.lock() {
                                map.insert(city, temp);
                            }
                        }
                        Err(e) => {
                            eprintln!("subscribe error: {e}");
                        }
                    }
                }
            });
        }

        // run concurrently; fill only missing keys
        {
            let api_fetch = Arc::clone(&api);

            tokio::spawn(async move {
                match api_fetch.fetch().await {
                    Ok(snapshot) => {
                        if let Ok(mut map) = results_for_fetch.lock() {
                            for (city, temp) in snapshot {
                                map.entry(city).or_insert(temp);
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("fetch error: {e}");
                    }
                }
            });
        }
    }
}
