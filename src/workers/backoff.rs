use std::time::Duration;

pub async fn do_backoff(
    attempt: &mut u32,
    retries: &mut u32,
    max_retries: Option<u32>,
    floor: Duration,
    ceil: Duration,
) -> bool {
    if let Some(max) = max_retries {
        if *retries >= max {
            return true;
        }
    }

    let a = *attempt;
    let factor = 1u32 << a.min(10);
    let mut delay = floor.saturating_mul(factor);
    if delay > ceil {
        delay = ceil;
    }

    tokio::time::sleep(delay).await;

    *attempt = attempt.saturating_add(1);
    *retries = retries.saturating_add(1);

    false
}
