# ESM Concurrent Polling Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add concurrent poller threads to SQS event source mappings so queues with many messages drain faster, respecting `ScalingConfig.MaximumConcurrency` and falling back to a global config default.

**Architecture:** Each ESM worker spawns N independent `FuncThread`s. Thread 0 runs the existing `poller_loop` (lifecycle + polling). Threads 1..N-1 run a new `_poll_loop` (polling only). FIFO queues are capped at 1 thread. Default concurrency is 1 (opt-in).

**Tech Stack:** Python threading, `FuncThread`, `ExponentialBackoff`, `unittest.mock`

**Spec:** `docs/superpowers/specs/2026-04-27-esm-concurrent-polling-design.md`

---

## Chunk 1: Config and Concurrency Property

### Task 1: Add config variable

**Files:**
- Modify: `localstack-core/localstack/config.py:1119` (after `LAMBDA_EVENT_SOURCE_MAPPING_MAX_BACKOFF_ON_EMPTY_POLL_SEC`)

- [ ] **Step 1: Add `LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY` to config.py**

After line 1119 (the closing paren of `LAMBDA_EVENT_SOURCE_MAPPING_MAX_BACKOFF_ON_EMPTY_POLL_SEC`), add:

```python
# INTERNAL: 1 (default)
# Number of concurrent polling threads per SQS event source mapping. Each thread independently
# polls and invokes Lambda. If the ESM's ScalingConfig.MaximumConcurrency is set, it takes
# precedence over this global default.
LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY = int(
    os.environ.get("LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY") or 1
)
```

- [ ] **Step 2: Verify config loads without errors**

Run: `python -c "from localstack.config import LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY; print(LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY)"`
Expected: `1`

- [ ] **Step 3: Commit**

```bash
git add localstack-core/localstack/config.py
git commit -m "feat(lambda): add LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY config variable"
```

### Task 2: Add `concurrency` property and write tests

**Files:**
- Modify: `localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py:8-12` (imports), `:90` (after `uuid` property)
- Create: `tests/unit/services/lambda_/test_esm_worker.py`

- [ ] **Step 1: Write failing tests for `concurrency` property**

Create `tests/unit/services/lambda_/test_esm_worker.py`:

```python
from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture
def mock_esm_dependencies():
    """Mock the lambda_stores and get_function_version_from_arn used by EsmWorker constructor."""
    with patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.get_function_version_from_arn"
    ) as mock_get_fn, patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.lambda_stores"
    ) as mock_stores:
        mock_version = MagicMock()
        mock_version.id.account = "123456789012"
        mock_version.id.region = "us-east-1"
        mock_get_fn.return_value = mock_version
        mock_stores.__getitem__ = MagicMock(
            return_value=MagicMock(__getitem__=MagicMock(return_value=MagicMock()))
        )
        yield


def _make_esm_config(**overrides):
    base = {
        "UUID": "test-uuid-1234",
        "FunctionArn": "arn:aws:lambda:us-east-1:123456789012:function:my-func",
        "EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:my-queue",
    }
    base.update(overrides)
    return base


class TestEsmWorkerConcurrency:
    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        1,
    )
    def test_default_concurrency_is_one(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        assert worker.concurrency == 1

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_global_config_sets_concurrency(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        assert worker.concurrency == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        1,
    )
    def test_scaling_config_overrides_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={"MaximumConcurrency": 10})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 10

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_scaling_config_overrides_higher_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={"MaximumConcurrency": 3})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 3

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_scaling_config_below_two_uses_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={"MaximumConcurrency": 1})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_scaling_config_without_max_concurrency_uses_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        0,
    )
    def test_global_config_zero_floors_to_one(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        assert worker.concurrency == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `python -m pytest tests/unit/services/lambda_/test_esm_worker.py -v`
Expected: FAIL — `EsmWorker` has no `concurrency` attribute

- [ ] **Step 3: Add import and `concurrency` property to `EsmWorker`**

In `esm_worker.py`, add to the imports (line 8-12):

```python
from localstack.config import (
    LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY,
    LAMBDA_EVENT_SOURCE_MAPPING_MAX_BACKOFF_ON_EMPTY_POLL_SEC,
    LAMBDA_EVENT_SOURCE_MAPPING_MAX_BACKOFF_ON_ERROR_SEC,
    LAMBDA_EVENT_SOURCE_MAPPING_POLL_INTERVAL_SEC,
)
```

After the `uuid` property (after line 92), add:

```python
    @property
    def concurrency(self) -> int:
        esm_max = self.esm_config.get("ScalingConfig", {}).get("MaximumConcurrency")
        if esm_max is not None and esm_max >= 2:
            return esm_max
        return max(1, LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `python -m pytest tests/unit/services/lambda_/test_esm_worker.py -v`
Expected: All 6 tests PASS

- [ ] **Step 5: Commit**

```bash
git add localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py tests/unit/services/lambda_/test_esm_worker.py
git commit -m "feat(lambda): add concurrency property to EsmWorker with tests"
```

## Chunk 2: Extract `_poll_loop` and Spawn N Threads

### Task 3: Extract `_poll_loop` from `poller_loop`

**Files:**
- Modify: `localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py:143-193`

This is a pure refactor — extract the while-loop and backoff logic into `_poll_loop`, then call it from `poller_loop`. Behavior is identical.

- [ ] **Step 1: Extract `_poll_loop` method**

Replace the entire `poller_loop` method (lines 143-224) with the following two methods:

```python
    def _poll_loop(self, *args, **kwargs):
        """Core poll-invoke-backoff loop. Run by every poller thread independently.
        Thread-safe: each thread gets its own backoff state, and SQS visibility timeout
        prevents double-processing across concurrent threads."""
        error_boff = ExponentialBackoff(
            initial_interval=2, max_interval=LAMBDA_EVENT_SOURCE_MAPPING_MAX_BACKOFF_ON_ERROR_SEC
        )
        empty_boff = ExponentialBackoff(
            initial_interval=1,
            max_interval=LAMBDA_EVENT_SOURCE_MAPPING_MAX_BACKOFF_ON_EMPTY_POLL_SEC,
        )

        poll_interval_duration = LAMBDA_EVENT_SOURCE_MAPPING_POLL_INTERVAL_SEC

        while not self._shutdown_event.is_set():
            try:
                # TODO: update state transition reason?
                self.poller.poll_events()

                # If no exception encountered, reset the backoff
                error_boff.reset()
                empty_boff.reset()

                # Set the poll frequency back to the default
                poll_interval_duration = LAMBDA_EVENT_SOURCE_MAPPING_POLL_INTERVAL_SEC
            except EmptyPollResultsException as miss_ex:
                # If the event source is empty, backoff
                poll_interval_duration = empty_boff.next_backoff()
                LOG.debug(
                    "The event source %s is empty. Backing off for %.2f seconds until next request.",
                    miss_ex.source_arn,
                    poll_interval_duration,
                )
            except Exception as e:
                LOG.error(
                    "Error while polling messages for event source %s: %s",
                    self.esm_config.get("EventSourceArn")
                    or self.esm_config.get("SelfManagedEventSource"),
                    e,
                    exc_info=LOG.isEnabledFor(logging.DEBUG),
                )
                event_source = parse_arn(self.esm_config.get("EventSourceArn")).get("service")
                esm_counter.labels(
                    source=event_source, status=EsmExecutionStatus.source_poller_error
                ).increment()
                # Wait some time between retries to avoid running into the problem right again
                poll_interval_duration = error_boff.next_backoff()
            finally:
                self._shutdown_event.wait(poll_interval_duration)

    def poller_loop(self, *args, **kwargs):
        with self._state_lock:
            self.current_state = EsmState.ENABLED
            self.update_esm_state_in_store(EsmState.ENABLED)
            self.state_transition_reason = self.user_state_reason

        self._poll_loop()

        # Optionally closes internal components of Poller. This is a no-op for unimplemented pollers.
        self.poller.close()

        try:
            # Update state in store after async stop or delete
            if self.enabled and self.current_state == EsmState.DELETING:
                # TODO: we also need to remove the ESM worker reference from the Lambda provider to esm_worker
                # TODO: proper locking for store updates
                self.delete_esm_in_store()
            elif not self.enabled and self.current_state == EsmState.DISABLING:
                with self._state_lock:
                    self.current_state = EsmState.DISABLED
                    self.state_transition_reason = self.user_state_reason
                self.update_esm_state_in_store(EsmState.DISABLED)
            elif not self._graceful_shutdown_triggered:
                # HACK: If we reach this state and a graceful shutdown was not triggered, log a warning to indicate
                # an unexpected state.
                LOG.warning(
                    "Invalid state %s for event source mapping %s.",
                    self.current_state,
                    self.esm_config["UUID"],
                )
        except Exception as e:
            LOG.warning(
                "Failed to update state %s for event source mapping %s. Exception: %s ",
                self.current_state,
                self.esm_config["UUID"],
                e,
                exc_info=LOG.isEnabledFor(logging.DEBUG),
            )
```

- [ ] **Step 2: Run existing unit tests to verify refactor didn't break anything**

Run: `python -m pytest tests/unit/services/lambda_/test_esm_worker.py -v`
Expected: All tests PASS (the refactor doesn't change any behavior the tests observe)

- [ ] **Step 3: Commit**

```bash
git add localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py
git commit -m "refactor(lambda): extract _poll_loop from poller_loop in EsmWorker"
```

### Task 4: Change `start()` to spawn N threads and add FIFO guard

**Files:**
- Modify: `localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py` (imports, `__init__`, `start()`, `poller_loop()`)

- [ ] **Step 1: Write failing tests for multi-thread spawning and FIFO guard**

Append to `tests/unit/services/lambda_/test_esm_worker.py`:

```python
class TestEsmWorkerThreadSpawning:
    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        1,
    )
    def test_start_spawns_single_thread_by_default(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        worker._shutdown_event = MagicMock()
        with patch.object(worker, "poller_loop"), patch.object(worker, "_poll_loop"):
            with patch(
                "localstack.services.lambda_.event_source_mapping.esm_worker.FuncThread"
            ) as MockThread:
                mock_thread = MagicMock()
                MockThread.return_value = mock_thread
                worker.start()
                assert MockThread.call_count == 1
                assert mock_thread.start.call_count == 1

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        3,
    )
    def test_start_spawns_n_threads(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        worker._shutdown_event = MagicMock()
        with patch.object(worker, "poller_loop"), patch.object(worker, "_poll_loop"):
            with patch(
                "localstack.services.lambda_.event_source_mapping.esm_worker.FuncThread"
            ) as MockThread:
                mock_thread = MagicMock()
                MockThread.return_value = mock_thread
                worker.start()
                assert MockThread.call_count == 3
                assert mock_thread.start.call_count == 3

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_fifo_queue_caps_at_one_thread(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker
        from localstack.services.lambda_.event_source_mapping.pollers.sqs_poller import SqsPoller

        poller = MagicMock(spec=SqsPoller)
        poller.is_fifo_queue = True
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        worker._shutdown_event = MagicMock()
        with patch.object(worker, "poller_loop"), patch.object(worker, "_poll_loop"):
            with patch(
                "localstack.services.lambda_.event_source_mapping.esm_worker.FuncThread"
            ) as MockThread:
                mock_thread = MagicMock()
                MockThread.return_value = mock_thread
                worker.start()
                assert MockThread.call_count == 1

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_non_fifo_sqs_spawns_n_threads(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker
        from localstack.services.lambda_.event_source_mapping.pollers.sqs_poller import SqsPoller

        poller = MagicMock(spec=SqsPoller)
        poller.is_fifo_queue = False
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        worker._shutdown_event = MagicMock()
        with patch.object(worker, "poller_loop"), patch.object(worker, "_poll_loop"):
            with patch(
                "localstack.services.lambda_.event_source_mapping.esm_worker.FuncThread"
            ) as MockThread:
                mock_thread = MagicMock()
                MockThread.return_value = mock_thread
                worker.start()
                assert MockThread.call_count == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        3,
    )
    def test_start_raises_if_already_started(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        worker._shutdown_event = MagicMock()
        with patch.object(worker, "poller_loop"), patch.object(worker, "_poll_loop"):
            with patch(
                "localstack.services.lambda_.event_source_mapping.esm_worker.FuncThread"
            ) as MockThread:
                mock_thread = MagicMock()
                MockThread.return_value = mock_thread
                worker.start()
                with pytest.raises(RuntimeError):
                    worker.start()

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        3,
    )
    def test_thread_names_include_index(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        worker._shutdown_event = MagicMock()
        with patch.object(worker, "poller_loop"), patch.object(worker, "_poll_loop"):
            with patch(
                "localstack.services.lambda_.event_source_mapping.esm_worker.FuncThread"
            ) as MockThread:
                mock_thread = MagicMock()
                MockThread.return_value = mock_thread
                worker.start()
                names = [call.kwargs["name"] for call in MockThread.call_args_list]
                for i, name in enumerate(names):
                    assert f"-{i}" in name
```

- [ ] **Step 2: Run new tests to verify they fail**

Run: `python -m pytest tests/unit/services/lambda_/test_esm_worker.py::TestEsmWorkerThreadSpawning -v`
Expected: FAIL — `start()` still spawns one thread, no FIFO guard, no RuntimeError

- [ ] **Step 3: Implement multi-thread `start()` with FIFO guard**

In `esm_worker.py`, add import at the top (after the existing poller imports):

```python
from localstack.services.lambda_.event_source_mapping.pollers.sqs_poller import SqsPoller
```

Change `_poller_thread: FuncThread | None` (line 62) to:

```python
    _poller_threads: list[FuncThread]
```

In `__init__`, change `self._poller_thread = None` (line 82) to:

```python
        self._poller_threads = []
```

Replace the `start()` method with:

```python
    def start(self):
        if self._poller_threads:
            raise RuntimeError(
                f"start() called on already-started EsmWorker {self.uuid}"
            )
        with self._state_lock:
            self.enabled = True
            if self.current_state != EsmState.CREATING:
                self.current_state = EsmState.ENABLING
                self.state_transition_reason = self.user_state_reason
        # Reset the shutdown event such that we don't stop immediately after a restart
        self._shutdown_event.clear()
        num_threads = self.concurrency
        if num_threads > 1 and isinstance(self.poller, SqsPoller) and self.poller.is_fifo_queue:
            num_threads = 1
        self._poller_threads = []
        for i in range(num_threads):
            target = self.poller_loop if i == 0 else self._poll_loop
            thread = FuncThread(
                target,
                name=f"event-source-mapping-poller-{self.uuid}-{i}",
            )
            self._poller_threads.append(thread)
        for thread in self._poller_threads:
            thread.start()
```

- [ ] **Step 4: Run all tests**

Run: `python -m pytest tests/unit/services/lambda_/test_esm_worker.py -v`
Expected: All tests PASS (both `TestEsmWorkerConcurrency` and `TestEsmWorkerThreadSpawning`)

- [ ] **Step 5: Commit**

```bash
git add localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py tests/unit/services/lambda_/test_esm_worker.py
git commit -m "feat(lambda): spawn N concurrent poller threads per ESM with FIFO guard"
```

### Task 5: Add thread joining on shutdown in `poller_loop`

**Files:**
- Modify: `localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py` (`poller_loop`)

- [ ] **Step 1: Add join logic in `poller_loop` between `_poll_loop()` and `poller.close()`**

In the `poller_loop` method, after `self._poll_loop()` returns and before `self.poller.close()`, add:

```python
        self._poll_loop()

        for thread in self._poller_threads[1:]:
            thread.join(timeout=10)

        self.poller.close()
```

This ensures thread 0 waits for all auxiliary threads to finish before performing cleanup. The 10-second timeout prevents indefinite blocking if a thread is stuck in a long-poll.

- [ ] **Step 2: Run all tests**

Run: `python -m pytest tests/unit/services/lambda_/test_esm_worker.py -v`
Expected: All tests PASS

- [ ] **Step 3: Commit**

```bash
git add localstack-core/localstack/services/lambda_/event_source_mapping/esm_worker.py
git commit -m "feat(lambda): join auxiliary poller threads before cleanup on shutdown"
```

### Task 6: Final verification

- [ ] **Step 1: Run full unit test suite to check for regressions**

Run: `python -m pytest tests/unit/ -v --timeout=60`
Expected: All tests PASS

- [ ] **Step 2: Verify the complete `esm_worker.py` reads cleanly**

Read through the final file and verify:
- Imports are clean (no unused imports, no circular deps)
- `_poll_loop` contains the while-loop with backoff
- `poller_loop` does lifecycle → `_poll_loop()` → join → close → state cleanup
- `start()` has the FIFO guard and spawns N threads
- `concurrency` property has correct precedence logic
- `_poller_threads` replaces `_poller_thread` everywhere

- [ ] **Step 3: Final commit if any cleanup needed, then done**
