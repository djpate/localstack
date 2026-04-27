# SQS Event Source Mapping Concurrent Polling

**Date:** 2026-04-27
**Issue:** #13328 — feature request: support concurrent execution of Lambdas with a SQS Event Source

## Problem

LocalStack's SQS-to-Lambda ESM poller is single-threaded. It polls one batch, invokes Lambda synchronously (`RequestResponse`), waits for completion, then polls again. A queue with thousands of messages drains at ~10 messages per cycle instead of scaling concurrently like AWS does.

## Solution

Spawn N independent poller threads per SQS event source mapping instead of 1. Each thread independently runs the existing poll-invoke-wait-poll loop. SQS visibility timeout prevents double-processing across threads.

## Concurrency Precedence

1. If the ESM has `ScalingConfig.MaximumConcurrency` set (>= 2), use that value
2. Otherwise fall back to the global config `LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY` (default: 1)
3. FIFO queues always get 1 thread regardless of configuration

Default=1 means zero behavior change for existing users. Concurrency is opt-in via the AWS API field or the internal env var.

## Changes

### 1. Config (`config.py`)

New variable after the existing `LAMBDA_EVENT_SOURCE_MAPPING_*` block:

```python
# INTERNAL: 1 (default)
LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY = int(
    os.environ.get("LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY") or 1
)
```

### 2. EsmWorker (`esm_worker.py`)

**A. `concurrency` property**

Encapsulates the precedence logic:

```python
@property
def concurrency(self) -> int:
    esm_max = self.esm_config.get("ScalingConfig", {}).get("MaximumConcurrency")
    if esm_max is not None and esm_max >= 2:
        return esm_max
    return max(1, LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY)
```

**B. Extract `_poll_loop` from `poller_loop`**

The existing while-loop body moves to a new `_poll_loop` method. `poller_loop` becomes:

```
poller_loop (thread 0 only):
    set state -> ENABLED
    call _poll_loop()        # blocks until shutdown
    poller.close()
    handle DELETING/DISABLING state transitions

_poll_loop (all threads):
    while not shutdown:
        poll_events()
        backoff on empty/error
        wait poll_interval
```

**C. `start()` spawns N threads**

- `_poller_thread` becomes `_poller_threads: list[FuncThread]`
- Thread 0 runs `poller_loop` (lifecycle + polling)
- Threads 1..N-1 run `_poll_loop` (polling only)
- FIFO guard: if `isinstance(self.poller, SqsPoller) and self.poller.is_fifo_queue`, cap at 1

**D. Shutdown unchanged**

`stop()`, `delete()`, and `stop_for_shutdown()` set `_shutdown_event`, which all threads watch. No changes needed.

### 3. FIFO Guard

Placed in `start()`:

```python
num_threads = self.concurrency
if num_threads > 1 and isinstance(self.poller, SqsPoller) and self.poller.is_fifo_queue:
    num_threads = 1
```

Requires importing `SqsPoller` in `esm_worker.py`. No circular import risk — `SqsPoller` does not import from `esm_worker`. The `is_fifo_queue` property is a `@cached_property` that makes one `get_queue_attributes` API call on first access.

## Testing

Unit tests in `tests/unit/services/lambda_/test_esm_worker.py`:

- `concurrency` property returns correct value for each precedence case (no config, global config, ScalingConfig, ScalingConfig overrides global)
- `start()` spawns the correct number of threads
- FIFO guard caps threads at 1

Constructor dependencies (`lambda_stores`, `get_function_version_from_arn`) are mocked.

No integration test — the existing SQS ESM suite validates that default concurrency=1 works. A concurrency-specific integration test would be timing-dependent and flaky.

## Out of Scope

- No changes to `SqsPoller` — each thread calls `poll_events()` independently
- No changes to `LambdaSender` — still `RequestResponse`, synchronous within each thread
- No changes to `poller_loop` lifecycle logic — state transitions, cleanup stay on thread 0
- No changes to Kinesis/DynamoDB pollers — shard-based parallelism is a different problem
- No auto-scaling — no queue depth monitoring, no dynamic thread count. Static at ESM start
- No changes to `EsmConfigFactory` — `ScalingConfig` already flows through via `merge_recursive`

## Files Modified

| File | Change |
|------|--------|
| `localstack-core/localstack/config.py` | Add `LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY` |
| `localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py` | Add `concurrency` property, extract `_poll_loop`, spawn N threads in `start()`, FIFO guard |
| `tests/unit/services/lambda_/test_esm_worker.py` | New unit tests |
