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
    }
}
