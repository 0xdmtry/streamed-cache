# Streamed Cache

A highly configurable cache system that provides access to temperature data with advanced
coordination, reactive fetching, and comprehensive operational controls.

## Features

### Core Capabilities

- **Synchronous Access**: Get temperature data without async network calls
- **Multi-Worker Architecture**: Coordinated background processing with intelligent conflict resolution
- **Reactive Fetching**: Cache miss handling with request coalescing
- **Periodic Refresh**: Automatic discovery of new cities and data freshness maintenance
- **Comprehensive Configuration**: Fine-tune all aspects of cache behavior

### Advanced Workers

**Subscribe Worker**: Continuous live updates with reconnection and backoff
**Fetch Bootstrap**: Initial data population with retry logic
**Miss Aggregator**: Reactive fetching triggered by cache misses with intelligent batching
**Periodic Fetch**: Configurable background refresh for data discovery and staleness prevention

### Enterprise Features

- **Request Coalescing**: Multiple cache misses trigger single API call
- **Circuit Breaker Integration**: Intelligent failure detection and recovery
- **Atomic Coordination**: Prevents resource conflicts between workers
- **Graceful Degradation**: System continues operating even with worker failures

## Usage

### Basic Configuration

```text
use streamed_cache::{StreamCache, Config};

// Simple setup with defaults
let cache = StreamCache::new(api);

// Production setup with custom configuration
let config = Config {
    fetch_on_miss_enabled: true,
    periodic_fetch_interval: Some(Duration::from_secs(300)),
    retry_limits: RetryLimits {
        max_fetch_retries: Some(5),
        max_subscribe_retries: None, // infinite
    },
    backoff_floor: Duration::from_millis(100),
    backoff_ceil: Duration::from_secs(10),
    miss_channel_bound: 2048,
    ..Default::default ()
};

let cache = StreamCache::with_config(api, config);
```

### Reactive Fetching

```text
// Standard access
let temp = cache.get("Berlin"); // Option<u64>

// Cache miss handling - triggers background fetch
let temp = cache.get_or_enqueue("NewCity"); // Option<u64>

// Explicit prefetch request
cache.request_city("AnotherCity"); // bool
```

### Lifecycle Management

```text
// Wait for initial population
cache.wait_for_ready().await;

// Graceful shutdown
cache.shutdown().await;
```

## Configuration Reference

### Core Settings

- **`retry_limits`**: Configure max retries for fetch and subscribe operations
- **`backoff_floor/ceil`**: Control exponential backoff timing bounds
- **`miss_channel_bound`**: Set capacity for cache miss request queue

### Worker Control

- **`fetch_on_miss_enabled`**: Enable/disable reactive fetching worker
- **`periodic_fetch_interval`**: Configure background refresh frequency (None = disabled)
- **`extra_fetch_min_interval`**: Minimum time between triggered fetches

### Example Configurations

**High-Frequency Environment:**

```text
Config {
    fetch_on_miss_enabled: true,
    periodic_fetch_interval: Some(Duration::from_secs(60)),
    backoff_floor: Duration::from_millis(50),
    backoff_ceil: Duration::from_secs(2),
    miss_channel_bound: 10000,
    retry_limits: RetryLimits {
        max_fetch_retries: Some(3),
        max_subscribe_retries: Some(10),
    },
}
```

**Resource-Constrained Environment:**

```text
Config {
    fetch_on_miss_enabled: false,
    periodic_fetch_interval: None,
    backoff_ceil: Duration::from_secs(30),
    miss_channel_bound: 100,
    retry_limits: RetryLimits {
        max_fetch_retries: Some(2),
        max_subscribe_retries: Some(5),
    },
}
```

## Architecture

### Worker Coordination

- **Atomic Fetch Coordination**: Prevents multiple workers from calling expensive fetch simultaneously
- **Request Coalescing**: Batches multiple cache miss requests into single API calls
- **Intelligent Backoff**: Each worker maintains independent retry state with exponential backoff

### Data Flow

1. Subscribe worker provides real-time updates (highest priority)
2. Bootstrap fetch populates initial data (gap-fill only)
3. Miss aggregator handles reactive fetching (triggered by cache misses)
4. Periodic worker discovers new cities and refreshes stale data
5. All workers coordinate through atomic flags to prevent conflicts

### Error Handling

- **Per-Worker Retry Logic**: Independent failure handling with configurable limits
- **Graceful Degradation**: System continues operating with partial worker failures
- **Circuit Breaker Pattern**: Automatic failure detection and recovery coordination

## Performance Characteristics

### Throughput

- **Lock-Free Reads**: Optimized for high-frequency `get()` operations
- **Batched Writes**: Miss aggregation reduces API load
- **Coordinated Fetching**: Prevents resource conflicts and duplicate work

## Observability

Built-in hooks for monitoring and metrics:

- Worker state tracking through atomic flags
- Retry attempt counters
- Cache miss rates and fetch triggering
- Background worker health monitoring


## Commands

```bash
cargo check
```

```bash
cargo fmt -- --check
```

```bash
cargo clippy --all-targets --all-features -- -D warnings
```

```bash
cargo test -q
```

```bash
cargo run --example quickstart
```