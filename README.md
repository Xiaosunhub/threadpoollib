# threadpoollib

A header-driven C++17 thread pool: a small static library with a rich
task API. Tasks are submitted through templates in the header; the
scheduler, worker management and diagnostics live in a single
translation unit.

- Version: 5.4.0
- Language: C++17
- License: see [LICENSE](LICENSE)
- Repository: https://github.com/Xiaosunhub/threadpoollib

## Features

- Priority queue with stable FIFO ordering within a priority, and a
  work-stealing deque per worker for nested fork-join workloads.
- Dynamic sizing (`resize`), idle worker reaping, pause / resume,
  bounded queue with configurable reject policy.
- Cooperative cancellation tokens with lazy deadlines: no timer
  thread, cancellation is observed when a task asks for it.
- Futures for every submission plus `TaskHandle` for cancel / state.
- Deferred scheduling (`submit_after`, `submit_at`), periodic tasks
  (`schedule_at_fixed_rate`, `schedule_with_fixed_delay`).
- Structured concurrency (`TaskGroup`), continuations (`then`),
  composition (`when_all`, `when_any`), parallel algorithms
  (`parallel_for`, `parallel_reduce`).
- Failure retry with backoff policies (5.4.0), dependency DAGs
  (`submit_after` over futures) and lifecycle observers (5.4.0).
- Generic result adapters for non-movable types (`submit_discard`,
  `submit_shared`).
- Compile-time configuration macros and runtime `PoolMetrics`.
- Modular headers (5.5.0): each shared type lives in its own includable
  header; auxiliary headers add parallel algorithms, an MPMC channel and
  a serial executor.

## Build

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
cmake --install build --prefix /your/prefix
```

Build the regression tests with `-DTHREADPOOL_BUILD_TESTS=ON`, and the
small example with `-DTHREADPOOL_BUILD_EXAMPLE=ON`.

Consume from CMake:

```cmake
find_package(threadpool CONFIG REQUIRED)
target_link_libraries(your_app PRIVATE threadpool::threadpool)
```

The vcpkg port lives in `ports/threadpool`; install it from a vcpkg
overlay or a registry that carries this repository.

## Quick start

```cpp
#include <threadpool.hpp>

ThreadPool pool;

auto f = pool.submit([](int a, int b) { return a + b; }, 2, 3);
int sum = f.get();   // 5

pool.wait();         // drain before shutdown (the destructor also drains)
```

Everything lives in the global namespace except the implementation
helpers under `threadpool_detail`. A `ThreadPool::Config` can be passed
to the constructor to set thread counts, queue size, idle timeout,
reject policy and a worker initialization hook.

## Submission and futures

```cpp
auto f1 = pool.submit([] { /* ... */ });          // std::future<void>
auto f2 = pool.submit_priority(10, [] { return 42; });
auto h  = pool.submit_cancellable([] { /* ... */ }); // TaskResult: future + handle

h.handle.cancel();
bool done = h.handle.is_cancelled();

auto maybe = pool.try_submit([] { /* ... */ });   // std::optional<TaskResult<...>>
```

`submit_batch` submits a callable `count` times with an index.
`submit_discard` calls any callable and drops its result (including
non-movable types); `submit_shared<T>` constructs `T` on the worker and
returns `std::future<std::shared_ptr<T>>`.

## Cancellation

```cpp
CancellationSource src;
auto result = pool.submit_cancellable_token(
    0,
    src.token(),
    [] {
        for(;;) ThreadPool::current_token()
            .throw_if_cancelled();
    }
);

src.cancel_after(std::chrono::milliseconds(50));
```

Cancellation is cooperative: a task observes it via
`ThreadPool::current_token()` or the token captured from the source.
`submit_with_timeout` / `submit_with_deadline` are shortcuts that build
a source with a deadline. A cancelled task delivers `TaskCancelled`
through its future.

## Deferred and periodic tasks

```cpp
auto once = pool.submit_after(std::chrono::milliseconds(100),
                              [] { return 7; });

auto handle = pool.schedule_at_fixed_rate(
    std::chrono::milliseconds(0),
    std::chrono::milliseconds(200),
    [] { /* tick */ }
);

handle.cancel();
std::size_t runs = handle.runs();
std::exception_ptr err = handle.last_error();
```

Fixed rate follows an arithmetic schedule anchored at the first start
and catches up after overruns; fixed delay restarts the clock after
each execution. A periodic chain is a series of deferred one-shot
tasks, so it does not occupy a worker between periods.

## Composition

```cpp
auto all = pool.when_all(std::move(futures));    // future<vector<T>>
auto first = pool.when_any(std::move(futures));  // future<pair<index, T>>
auto chained = pool.then(std::move(f), [](int v) { return v * 2; });
```

A composition waiter blocks on a worker while it aggregates. When the
inputs are produced by the same pool, keep at least one spare worker.

## Failure retry (5.4.0)

```cpp
threadpool_detail::RetryPolicy policy;
policy.max_attempts = 4;
policy.backoff = threadpool_detail::RetryBackoff::EXPONENTIAL;
policy.initial_delay = std::chrono::milliseconds(10);
policy.max_delay = std::chrono::milliseconds(200);
policy.retry_if = [](std::exception_ptr e) {
    try { std::rethrow_exception(e); }
    catch(const std::runtime_error&) { return true; }
    catch(...) { return false; }
};

auto f = pool.submit_with_retry(
    policy,
    [] { return flaky_operation(); }
);
```

The entire retry loop runs inside one task on one worker. The future
carries the final success value, or the last exception when all
attempts fail. A cancellation token stops retries immediately, including
during backoff. Arguments are reused as lvalues across attempts, so a
move-only argument should be held in a `shared_ptr` by the caller.

## Dependency DAG (5.4.0)

```cpp
auto a = pool.submit([] { return 1; });
auto b = pool.submit([] { return 2; });

std::vector<std::future<int>> deps;
deps.push_back(std::move(a));
deps.push_back(std::move(b));

auto combined = pool.submit_after(
    std::move(deps),
    [](int factor) { return 3 * factor; },
    7   // arguments are bound here, NOT taken from the dependencies
);
// combined.get() == 21
```

`submit_after` waits for every dependency with `get()` and then calls
the callable with the arguments you supply; the dependency values are
consumed by the waiter and are not forwarded to the callable. Use
`then()` to feed a single predecessor's value into a continuation. If
any dependency fails or is cancelled, its exception is propagated to
the returned future and the callable is not called. If the waiter is
discarded or rejected, the future completes with `std::runtime_error`
instead of hanging.

A `submit_after_priority` variant accepts an explicit priority, just
like the rest of the submit family.

## Lifecycle observers (5.4.0)

```cpp
class MetricsObserver : public PoolObserver {
public:
    void on_start(const TaskMeta&) override { ++started_; }
    void on_failure(const TaskMeta& m) override {
        if(m.error) { /* inspect exception_ptr */ }
    }
    std::atomic<int> started_{0};
};

auto observer = std::make_shared<MetricsObserver>();
pool.add_observer(observer);
// ... pool.remove_observer(observer.get());
```

`PoolObserver` has six hooks: `on_submit`, `on_start`, `on_success`,
`on_failure`, `on_cancel` and `on_discard`. Each receives a `TaskMeta`
snapshot with the task sequence, priority, worker id, token, duration
(for success/failure) and the exception (for failure). Callbacks run on
the worker thread outside the pool lock, and an exception thrown by a
callback is swallowed so it cannot break a task or the pool. Observers
that keep shared state must synchronize it themselves.

Define `THREADPOOL_CFG_ENABLE_OBSERVERS=0` before including the header
to compile out all notification sites; `add_observer` then becomes a
no-op.

## Header layout and auxiliary headers (5.5.0)

`#include <threadpool.hpp>` still exposes the whole library, unchanged.
The shared types now also live in focused headers that can be included
on their own, which keeps compile times down when only part of the API
is needed:

| Header | Contents |
|---|---|
| `threadpool_config.hpp` | `THREADPOOL_CFG_*` macros and version macros |
| `threadpool_fwd.hpp` | enums, detail traits, forward declarations |
| `threadpool_cancel.hpp` | `CancellationToken` / `CancellationSource` / `TaskCancelled` |
| `threadpool_observer.hpp` | `TaskMeta` / `PoolObserver` |
| `threadpool_retry.hpp` | `RetryPolicy` and backoff helper |
| `threadpool_periodic.hpp` | periodic chain and `PeriodicTaskHandle` |
| `threadpool_handle.hpp` | `TaskHandle` / `TaskResult` / `PoolMetrics` |

Three optional headers add new capabilities. Each includes its
dependencies, so include it after `threadpool.hpp`:

```cpp
#include <threadpool.hpp>
#include <threadpool_algorithms.hpp>
#include <threadpool_channel.hpp>
#include <threadpool_executors.hpp>
```

**`threadpool_algorithms.hpp`** — parallel, index-based STL algorithms
built on `parallel_for`. They return `std::future<void>`; wait on it
before reading the output. All take random-access iterators:

- `parallel_fill(pool, first, last, value, grainsize = 0)`
- `parallel_iota(pool, first, last, start, grainsize = 0)`
- `parallel_transform(pool, first, last, out, op, grainsize = 0)`
- `parallel_sort(pool, first, last, comp = {}, grainsize = 0)` — sort
  chunks in parallel, then k-way merge on the caller thread.
- `parallel_inclusive_scan(pool, first, last, out, op = {}, grainsize = 0)`

**`threadpool_channel.hpp`** — `Channel<T>`, a bounded MPMC value
channel with `push` / `pop` / `try_push` / `try_pop`, `close`, `size`.
A capacity of 0 is unbounded. Blocking calls accept a
`CancellationToken` and return `false` / `nullopt` on cancellation.
A closed channel refuses new values but still drains buffered ones.

```cpp
Channel<int> ch(64);

ch.push(1);

auto value = ch.pop();   // std::optional<int>
```

**`threadpool_executors.hpp`** — `serial_executor`, which posts tasks to
a pool in strict submission order, one at a time, without dedicating a
worker thread. A failing task does not stall the chain. It occupies a
worker while waiting for its predecessor, so keep a spare worker.

```cpp
ThreadPool pool;

serial_executor exec(pool);

auto f = exec.post([](int x) { return x + 1; }, 41);

exec.drain();            // wait for all posted tasks
```

## Compile-time configuration

The header accepts the following macros, all with defaults. Define
them identically in every translation unit that includes the header.

| Macro | Default | Meaning |
|---|---|---|
| `THREADPOOL_CFG_MIN_THREADS` | 2 | Default `Config::min_threads` |
| `THREADPOOL_CFG_MAX_THREADS` | 8 | Default `Config::max_threads` |
| `THREADPOOL_CFG_MAX_QUEUE` | 256 | Default queue capacity |
| `THREADPOOL_CFG_IDLE_TIMEOUT_MS` | 2000 | Idle worker timeout |
| `THREADPOOL_CFG_BATCH_SIZE` | 1 | Tasks popped per critical section |
| `THREADPOOL_CFG_REJECT_POLICY` | 0 | Reject policy enum value |
| `THREADPOOL_CFG_ENABLE_METRICS` | 1 | Collect `PoolMetrics` counters |
| `THREADPOOL_CFG_ENABLE_WORK_STEALING` | 1 | Allow idle workers to steal |
| `THREADPOOL_CFG_ENABLE_OBSERVERS` | 1 | Lifecycle observer callbacks |

Runtime `Config` members override the parameter defaults per pool.

## Diagnostics and control

```cpp
PoolMetrics m = pool.get_metrics();
std::size_t q = pool.queue_size();
std::size_t workers = pool.worker_count();

pool.pause();
pool.resume();
pool.resize(2, 16);
pool.set_reject_policy(RejectPolicy::BLOCK);
pool.wait();                       // wait for all in-flight work
bool drained = pool.wait_for(std::chrono::seconds(1));
```

`PoolMetrics` reports submitted / completed / failed / cancelled /
rejected / stolen / timed_out counters, active tasks, peak queue length
and worker statistics. All counters are compile-time selectable.

## Version history

The header documents each release in its leading comment: 4.0.0
(work-stealing scheduler), 5.0.0 (execution context and cancellation),
5.0.1 (abandon hooks), 5.1.0 (lazy deadlines), 5.1.1 (composition
hardening), 5.2.0 (periodic tasks), 5.3.0 (configuration macros and
generic adapters), 5.4.0 (retry, dependency DAG and observers),
5.5.0 (modular headers, parallel algorithms, channel, serial executor).
