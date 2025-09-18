pub type City = String;
pub type Temperature = u64;

#[derive(Clone, Copy, Debug)]
pub struct RetryLimits {
    pub max_fetch_retries: Option<u32>,
    pub max_subscribe_retries: Option<u32>,
}

impl RetryLimits {
    pub fn infinite() -> Self {
        Self {
            max_fetch_retries: None,
            max_subscribe_retries: None,
        }
    }
}
