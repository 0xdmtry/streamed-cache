use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use std::sync::atomic::AtomicBool;
use tokio::sync::mpsc;

use crate::types::{City, Config, Temperature};
use crate::Api;

use crate::workers::{
    spawn_fetch_bootstrap, spawn_miss_aggregator, spawn_periodic_fetch, spawn_subscribe_worker,
};

pub struct StreamCache {
    pub(crate) results: Arc<Mutex<HashMap<City, Temperature>>>,
    config: Config,
    miss_tx: mpsc::Sender<City>,
}

impl StreamCache {
    pub fn new(api: impl Api) -> Self {
        Self::with_config(api, Config::default())
    }

    pub fn with_config(api: impl Api, cfg: Config) -> Self {
        let (miss_tx, miss_rx) = mpsc::channel(cfg.miss_channel_bound);
        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
            config: cfg.clone(),
            miss_tx,
        };
        instance.update_in_background_with_rx_and_config(api, miss_rx, cfg);
        instance
    }

    fn update_in_background_with_rx_and_config<T>(
        &self,
        api: T,
        miss_rx: mpsc::Receiver<City>,
        cfg: Config,
    ) where
        T: Api + Send + Sync + 'static,
    {
        let limits = cfg.retry_limits;
        let api = Arc::new(api);

        let results_for_sub = Arc::clone(&self.results);
        let results_for_fetch = Arc::clone(&self.results);

        // shared flag to prevent parallel fetches (bootstrap or extra)
        let fetch_inflight = Arc::new(AtomicBool::new(false));

        spawn_subscribe_worker::<T>(Arc::clone(&api), results_for_sub, limits, cfg.clone());

        spawn_fetch_bootstrap::<T>(
            Arc::clone(&api),
            Arc::clone(&results_for_fetch),
            limits,
            Arc::clone(&fetch_inflight),
            cfg.clone(),
        );

        if cfg.fetch_on_miss_enabled {
            spawn_miss_aggregator::<T>(
                Arc::clone(&api),
                Arc::clone(&results_for_fetch),
                limits,
                Arc::clone(&fetch_inflight),
                miss_rx,
                cfg.clone(),
            );
        }

        if let Some(every) = cfg.periodic_fetch_interval {
            spawn_periodic_fetch::<T>(
                Arc::clone(&api),
                Arc::clone(&results_for_fetch),
                limits,
                fetch_inflight,
                every,
                cfg.clone(),
            );
        }
    }

    pub fn get(&self, key: &str) -> Option<Temperature> {
        let map = self.results.lock().unwrap_or_else(|p| p.into_inner());
        map.get(key).copied()
    }

    /// Returns the temperature if present; otherwise enqueues a miss-hint and returns None
    /// Non-blocking: miss hint is best-effort (`try_send`), ignored if the channel is full
    pub fn get_or_enqueue(&self, city: &str) -> Option<Temperature> {
        match self.get(city) {
            some @ Some(_) => some,
            None => {
                let _ = self.request_city(city); // fire-and-forget
                None
            }
        }
    }

    pub fn request_city(&self, city: &str) -> bool {
        self.miss_tx.try_send(city.to_string()).is_ok()
    }

    /// Legacy: spawns new workers. Prefer constructors; don't call twice
    pub fn update_in_background<T>(&self, api: T)
    where
        T: Api + Send + Sync + 'static,
    {
        // for back-compat: create a throwaway channel we won't expose
        let (_, rx) = mpsc::channel(1);
        self.update_in_background_with_rx_and_config(api, rx, self.config.clone());
    }
}
