/*
 * Compile-time configuration macros and version.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_CONFIG_HPP
#define THREADPOOL_CONFIG_HPP

/*
 * ============================================================
 * Compile-time configuration (5.3.0)
 * ============================================================
 *
 * Every option below is a plain macro with a default defined via
 * #ifndef. Define any of them before including this header to
 * customize the pool at compile time; no source change is needed.
 *
 * Two groups are provided:
 *
 *   THREADPOOL_CFG_* defaults  - initial values of ThreadPool::Config
 *                                (callers can still override at runtime)
 *   THREADPOOL_CFG_ENABLE_*    - feature switches; setting one to 0
 *                                compiles that feature out entirely
 *
 * All switches default to 1, so the default build is behaviorally
 * identical to 5.2.0. Turning one off removes its work from the hot
 * path; see each switch's documentation for the exact trade-off.
 *
 * NOTE: these are process-wide compile-time settings. Every
 * translation unit that includes this header must see the same
 * values, otherwise the class layout (metric counters, Worker
 * fields) would differ across TUs.
 */

/* ---- Config defaults ------------------------------------------------ */

#ifndef THREADPOOL_CFG_MIN_THREADS
#define THREADPOOL_CFG_MIN_THREADS 2
#endif

#ifndef THREADPOOL_CFG_MAX_THREADS
#define THREADPOOL_CFG_MAX_THREADS 8
#endif

#ifndef THREADPOOL_CFG_MAX_QUEUE
#define THREADPOOL_CFG_MAX_QUEUE 256
#endif

#ifndef THREADPOOL_CFG_IDLE_TIMEOUT_MS
#define THREADPOOL_CFG_IDLE_TIMEOUT_MS 2000
#endif

#ifndef THREADPOOL_CFG_BATCH_SIZE
#define THREADPOOL_CFG_BATCH_SIZE 1
#endif

/* RejectPolicy: 0 = BLOCK, 1 = DISCARD, 2 = CALLER_RUNS */
#ifndef THREADPOOL_CFG_REJECT_POLICY
#define THREADPOOL_CFG_REJECT_POLICY 0
#endif


/* ---- Feature switches ---------------------------------------------- */

/*
 * Collect PoolMetrics (submitted/completed/failed/stolen/...).
 *
 * Set to 0 to remove every metric increment from the hot path.
 * get_metrics() still compiles and returns zero-filled data, so
 * callers need no #ifdef. Saves one atomic RMW per task transition.
 */
#ifndef THREADPOOL_CFG_ENABLE_METRICS
#define THREADPOOL_CFG_ENABLE_METRICS 1
#endif

/*
 * Work stealing: an idle worker may take tasks from a peer's deque.
 *
 * Set to 0 for strict owner-only deques. Saves the snapshot/lock
 * probe in the worker's idle path; useful for pipelines where tasks
 * are never nested and each producer strictly owns its deque.
 */
#ifndef THREADPOOL_CFG_ENABLE_WORK_STEALING
#define THREADPOOL_CFG_ENABLE_WORK_STEALING 1
#endif

/*
 * Lifecycle observers (PoolObserver / add_observer).
 *
 * Set to 0 to compile out every observer notification site. The API
 * still compiles (add_observer becomes a no-op) so callers need no
 * #ifdef. Saves a shared_ptr snapshot and callback walk per event.
 */
#ifndef THREADPOOL_CFG_ENABLE_OBSERVERS
#define THREADPOOL_CFG_ENABLE_OBSERVERS 1
#endif


/* ============================================================ */


/*
 * Keep these in sync with project(VERSION ...) in CMakeLists.txt.
 *
 * Consumers need a compile-time way to detect the API level: batch_size,
 * wait_until() and the expanded PoolMetrics only exist from 2.1.0 on;
 * scheduling (submit_at / submit_after), parallel_for / parallel_reduce
 * and per-worker local queues arrive with 3.0.0.
 *
 * 4.0.0 is a scheduler rewrite: each worker owns a work-stealing deque, so
 * fork-join backlogs (nested submit / parallel_for / parallel_reduce tails)
 * are balanced across idle workers instead of being pinned to the producer.
 * It also adds future composition (when_all / when_any) and a process-wide
 * default_pool() for fire-and-forget use. The stolen counter in
 * PoolMetrics is new in 4.0.0.
 *
 * 5.0.0 turns the task into an execution context: every Task carries a
 * cooperative cancellation token, and every execution path installs that
 * context (token, worker id, owning pool) in thread-local storage before
 * invoking the callable. On top of that it adds cooperative cancellation
 * (submit_token and friends), structured concurrency (TaskGroup),
 * non-blocking future continuations (then), submit_batch and the
 * failed / token_cancelled counters.
 *
 * 5.0.1 adds a task lifecycle hook (Task::on_abandon): discard paths
 * (clear, stop(IMMEDIATE), handle.cancel) now release TaskGroup
 * bookkeeping and fulfil its futures instead of hanging wait(). Group
 * tasks also see their token through ThreadPool::current_token().
 *
 * 5.1.0 adds lazy deadlines to cancellation domains (cancel_after /
 * cancel_at, no timer thread), deadline-bound submissions
 * (submit_with_timeout / submit_with_deadline and priority variants),
 * TaskGroup::cancel_after / cancel_at, and the PoolMetrics.timed_out
 * counter.
 *
 * 5.1.1 hardens future composition: discarded or rejected when_any
 * waiters still release their ticket, so the returned future never
 * hangs; when_all() short-circuits empty input without occupying a
 * worker.
 *
 * 5.2.0 adds periodic scheduling: schedule_at_fixed_rate() and
 * schedule_with_fixed_delay() build a self-rescheduling chain of
 * deferred submissions controlled by a PeriodicTaskHandle (cancel(),
 * is_cancelled(), runs(), last_error()). Fixed-rate runs follow an
 * arithmetic sequence anchored at the first scheduled start, so an
 * overrunning callable catches up; fixed-delay waits for the previous
 * execution to finish before counting the next interval. Any exception
 * from the callable ends the chain and is observable through
 * last_error(); cancel() ends the chain once the current period
 * returns; the callable sees the chain's token through
 * ThreadPool::current_token().
 *
 * 5.3.0 adds compile-time configuration: THREADPOOL_CFG_* macros set
 * Config defaults and switch optional machinery (metrics, work
 * stealing) on/off at build time. It also widens the type contract:
 * submit_discard() runs any callable and discards its result, so even
 * non-movable return types are accepted; submit_shared() carries the
 * result in a shared_ptr for the same reason. References, move-only
 * arguments and function objects are explicitly supported throughout.
 *
 * 5.4.0 adds failure retry (submit_with_retry and friends: bounded
 * attempts with fixed / linear / exponential backoff and a predicate),
 * dependency DAGs (submit_after: run a callable once all dependency
 * futures are ready, with exception and cancellation propagation), and
 * lifecycle observers (PoolObserver: submit / start / success / failure
 * / cancel / discard callbacks over a TaskMeta snapshot). Observers can
 * be compiled out with THREADPOOL_CFG_ENABLE_OBSERVERS=0.
 *
 * 5.5.0 splits the shared types into focused, independently includable
 * headers (threadpool_config/fwd/cancel/observer/retry/periodic/handle)
 * while keeping threadpool.hpp as a compatible umbrella. It also adds
 * three auxiliary headers: threadpool_algorithms.hpp (parallel fill,
 * iota, transform, sort, inclusive scan), threadpool_channel.hpp (a
 * bounded MPMC value channel) and threadpool_executors.hpp (a
 * serial_executor adapter).
 */
#define THREADPOOL_VERSION_MAJOR 5
#define THREADPOOL_VERSION_MINOR 5
#define THREADPOOL_VERSION_PATCH 0

#define THREADPOOL_VERSION_STRING "5.5.0"


#endif
