/*
 * TaskHandle, TaskResult and PoolMetrics.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_HANDLE_HPP
#define THREADPOOL_HANDLE_HPP

#include "threadpool_fwd.hpp"

/**
 * Task cancellation control handle.
 *
 * Note:
 * cancel() can only cancel a task that has not started running yet.
 * A task that is already RUNNING will not be forcibly terminated.
 */
class TaskHandle
{
public:
    TaskHandle() = default;

    bool cancel()
    {
        if(!state_)
            return false;


        TaskState expected = TaskState::WAITING;

        return state_->compare_exchange_strong(
            expected,
            TaskState::CANCELLED,
            std::memory_order_acq_rel
        );
    }

    bool is_cancelled() const
    {
        if(!state_)
            return false;


        return state_->load(std::memory_order_acquire)
            == TaskState::CANCELLED;
    }

    TaskState state() const
    {
        if(!state_)
            return TaskState::WAITING;


        return state_->load(std::memory_order_acquire);
    }

    bool valid() const
    {
        return static_cast<bool>(state_);
    }

private:
    explicit TaskHandle(
        std::shared_ptr<std::atomic<TaskState>> state)
        : state_(std::move(state))
    {
    }

private:
    /*
     * A default-constructed handle is not attached to any task: it owns no
     * state, and cancel() / is_cancelled() / state() are no-ops on it.
     *
     * Previously this allocated a fresh atomic, which made valid() report
     * true for a handle that could never control anything.
     */
    std::shared_ptr<std::atomic<TaskState>> state_;

    friend class ThreadPool;
};


template <class T>
struct TaskResult
{
    std::future<T> future;
    TaskHandle handle;
};


struct PoolMetrics
{
    std::size_t worker_count = 0;
    std::size_t idle_count = 0;
    std::size_t queue_size = 0;

    std::size_t min_threads = 0;
    std::size_t max_threads = 0;

    /*
     * active = queue_size + tasks already picked up by a worker but not
     * finished yet.
     */
    std::size_t active = 0;

    /*
     * Diagnostics for capacity tuning.
     */
    std::size_t peak_queue = 0;

    std::uint64_t workers_created = 0;

    /*
     * Worker entries currently held, including threads that exited but
     * have not been joined yet.
     *
     * slots == worker_count means every exited worker was reclaimed.
     */
    std::size_t slots = 0;

    std::uint64_t submitted = 0;
    std::uint64_t completed = 0;
    std::uint64_t cancelled = 0;
    std::uint64_t rejected = 0;
    std::uint64_t running = 0;

    /*
     * Tasks taken by an idle worker from a peer's deque.
     *
     * A non-zero value shows the 4.0.0 work-stealing scheduler is actually
     * load-balancing fork-join work rather than leaving it on the producer.
     */
    std::uint64_t stolen = 0;

    /*
     * 5.0.0 diagnostics.
     *
     * failed counts user callables that threw; the exception is still
     * delivered through the task's future as before. A task cancelled
     * through a CancellationToken is not a failure - it is counted by
     * token_cancelled instead - because cancellation is a requested
     * outcome, not an error.
     */
    std::uint64_t failed = 0;

    std::uint64_t token_cancelled = 0;


    /*
     * 5.1.0 diagnostic: tasks that were already expired by their
     * cancellation deadline when the worker picked them up. A subset of
     * token_cancelled, not an additional total.
     */
    std::uint64_t timed_out = 0;


    /*
     * Tasks currently held for a future execution time, i.e. deferred by
     * submit_after() / submit_at(). They are not yet in the runnable queue.
     */
    std::size_t scheduled = 0;
};


#endif
