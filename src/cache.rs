use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use std::sync::atomic::AtomicBool;
use tokio::sync::mpsc;

use crate::types::{City, RetryLimits, Temperature};
use crate::Api;
use std::time::Duration;

use crate::workers::{
    spawn_fetch_bootstrap, spawn_miss_aggregator, spawn_periodic_fetch, spawn_subscribe_worker,
};

pub struct StreamCache {
    pub(crate) results: Arc<Mutex<HashMap<City, Temperature>>>,
    retry_limits: RetryLimits,
    miss_tx: mpsc::Sender<City>,
}

impl StreamCache {
    pub fn new(api: impl Api) -> Self {
        let (miss_tx, miss_rx) = mpsc::channel(1024);

        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
            retry_limits: RetryLimits::infinite(), // default — no bounds
            miss_tx,
        };
        instance.update_in_background_with_rx(api, miss_rx);
        instance
    }

    // Constructor to set bounds for the retry
    pub fn with_retry_limits(api: impl Api, limits: RetryLimits) -> Self {
        let (miss_tx, miss_rx) = mpsc::channel(1024);
        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
            retry_limits: limits,
            miss_tx,
        };
        instance.update_in_background_with_rx(api, miss_rx);
        instance
    }

    pub fn get(&self, key: &str) -> Option<Temperature> {
        let map = self.results.lock().unwrap_or_else(|p| p.into_inner());
        map.get(key).copied()
    }

    pub fn get_or_enqueue(&self, city: &str) -> Result<Temperature, City> {
        if let Some(t) = self.get(city) {
            Ok(t)
        } else {
            let _ = self.request_city(city);
            Err(city.to_string())
        }
    }

    /// Legacy: spawns new workers. Prefer constructors; don't call twice
    pub fn update_in_background<T>(&self, api: T)
    where
        T: Api + Send + Sync + 'static,
    {
        // for back-compat: create a throwaway channel we won't expose
        let (_, rx) = mpsc::channel(1);
        self.update_in_background_with_rx(api, rx);
    }

    fn update_in_background_with_rx<T>(&self, api: T, miss_rx: mpsc::Receiver<City>)
    where
        T: Api + Send + Sync + 'static,
    {
        let limits = self.retry_limits;
        let api = Arc::new(api);

        let results_for_sub = Arc::clone(&self.results);
        let results_for_fetch = Arc::clone(&self.results);

        // shared flag to prevent parallel fetches (bootstrap or extra)
        let fetch_inflight = Arc::new(AtomicBool::new(false));

        spawn_subscribe_worker::<T>(Arc::clone(&api), results_for_sub, limits);
        spawn_fetch_bootstrap::<T>(
            Arc::clone(&api),
            Arc::clone(&results_for_fetch),
            limits,
            Arc::clone(&fetch_inflight),
        );
        spawn_miss_aggregator::<T>(
            Arc::clone(&api),
            Arc::clone(&results_for_fetch),
            limits,
            Arc::clone(&fetch_inflight),
            miss_rx,
        );

        spawn_periodic_fetch::<T>(
            Arc::clone(&api),
            Arc::clone(&results_for_fetch),
            limits,
            Arc::clone(&fetch_inflight),
            Duration::from_secs(60),
        );
    }

    pub fn request_city(&self, city: &str) -> bool {
        self.miss_tx.try_send(city.to_string()).is_ok()
    }
}
