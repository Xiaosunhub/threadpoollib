/*
 * Lifecycle observer interface.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_OBSERVER_HPP
#define THREADPOOL_OBSERVER_HPP

#include "threadpool_cancel.hpp"

/*
 * Snapshot handed to observers for one lifecycle event (5.4.0).
 *
 * It carries identity, not the callable or its result: an observer must
 * never keep the task alive or mutate its state. The duration is filled
 * for success/failure events and is zero elsewhere.
 */
struct TaskMeta
{
    std::uint64_t sequence = 0;
    int priority = 0;
    std::size_t worker_id = 0;

    CancellationToken token;

    std::chrono::nanoseconds duration{0};
    std::exception_ptr error;
};


/**
 * Lifecycle observer interface (5.4.0).
 *
 * Every method has a default no-op implementation, so a derived class
 * only overrides the events it cares about. Callbacks run on the worker
 * thread that executes the task (on_submit runs on the submitting
 * thread), outside of the pool's internal lock. An exception thrown by
 * any callback is swallowed - an observer can never break a task.
 *
 * Observers are not themselves synchronized: implementations that keep
 * shared state must provide their own locking.
 */
class PoolObserver
{
public:
    virtual ~PoolObserver() = default;

    virtual void on_submit(const TaskMeta&) {}

    virtual void on_start(const TaskMeta&) {}

    virtual void on_success(const TaskMeta&) {}

    virtual void on_failure(const TaskMeta&) {}

    virtual void on_cancel(const TaskMeta&) {}

    virtual void on_discard(const TaskMeta&) {}
};


#endif
