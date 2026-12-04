/*
 * Shared enums, detail traits and forward declarations.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_FWD_HPP
#define THREADPOOL_FWD_HPP

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "threadpool_config.hpp"

enum class PoolStopMode
{
    GRACEFUL,   // Finish all remaining queued tasks before stopping
    IMMEDIATE   // Discard tasks that have not started yet
};


enum class RejectPolicy
{
    BLOCK,      // Block submit() when the queue is full
    DISCARD,    // Reject the task immediately when the queue is full

    /*
     * Execute the rejected task directly in the submitting thread.
     *
     * This keeps latency bounded for the producer and guarantees the task
     * eventually runs, but it makes the caller block for the whole task.
     */
    CALLER_RUNS
};


enum class TaskState
{
    WAITING,
    RUNNING,
    COMPLETED,
    CANCELLED
};


/*
 * State and packaged_task of one submission share a single heap block.
 *
 * They used to be two independent allocations. The task state is reached
 * through the aliasing shared_ptr constructor, so pointing at it costs no
 * control block either.
 */
namespace threadpool_detail
{
    /*
     * Compile-time selectable metric counter (5.3.0).
     *
     * With THREADPOOL_CFG_ENABLE_METRICS=1 this is a thin wrapper over
     * std::atomic<T>; with 0 every operation is a no-op and load()
     * always returns 0. Keeping the same interface means the ~30
     * increment sites in the pool need no #ifdef noise, while the
     * compiler still eliminates all counter work in the disabled
     * build.
     */
    template <class T, bool Enabled = (THREADPOOL_CFG_ENABLE_METRICS != 0)>
    struct metric_counter;


    template <class T>
    struct metric_counter<T, true>
    {
        metric_counter() = default;


        explicit metric_counter(T initial)
            : value(initial)
        {
        }


        T fetch_add(
            T delta,
            std::memory_order order = std::memory_order_relaxed
        )
        {
            return value.fetch_add(
                delta,
                order
            );
        }


        T fetch_sub(
            T delta,
            std::memory_order order = std::memory_order_relaxed
        )
        {
            return value.fetch_sub(
                delta,
                order
            );
        }


        T load(
            std::memory_order order = std::memory_order_relaxed
        ) const
        {
            return value.load(order);
        }


        void store(
            T desired,
            std::memory_order order = std::memory_order_relaxed
        )
        {
            value.store(
                desired,
                order
            );
        }


    private:
        std::atomic<T> value{0};
    };


    template <class T>
    struct metric_counter<T, false>
    {
        metric_counter() = default;


        explicit metric_counter(T)
        {
        }


        T fetch_add(
            T,
            std::memory_order = std::memory_order_relaxed
        )
        {
            return 0;
        }


        T fetch_sub(
            T,
            std::memory_order = std::memory_order_relaxed
        )
        {
            return 0;
        }


        T load(
            std::memory_order = std::memory_order_relaxed
        ) const
        {
            return 0;
        }


        void store(
            T,
            std::memory_order = std::memory_order_relaxed
        )
        {
        }
    };


    template <class T>
    struct TaskBody
    {
        template <class Fn>
        explicit TaskBody(Fn&& fn)
            : task(std::forward<Fn>(fn))
        {
        }

        std::atomic<TaskState> state{
            TaskState::WAITING
        };

        std::packaged_task<T()> task;
    };


    /*
     * Shared flag behind CancellationToken / CancellationSource.
     *
     * A separate heap block is deliberate: a token is copied into every
     * task that belongs to a cancellation domain, and cancelling the
     * source must be visible to all of them at once without any registry
     * or callback list to maintain.
     */
    struct CancellationState
    {
        std::atomic<bool> flag{false};


        /*
         * Deadline expressed in steady_clock ticks since its epoch; 0
         * means "no deadline".
         *
         * A deadline is evaluated lazily by whoever asks is_cancelled().
         * No timer thread, no callbacks and no cleanup are needed: the
         * state is kept alive by the tokens themselves, so a task that
         * starts after its deadline simply observes it.
         */
        std::atomic<
            std::chrono::steady_clock::rep
        > deadline{0};
    };


    /*
     * Returns true only when a deadline exists and has passed.
     *
     * The zero check happens before reading the clock, so domains with no
     * deadline never pay for a steady_clock::now() call.
     */
    inline bool deadline_reached(
        const CancellationState& state
    )
    {
        const std::chrono::steady_clock::rep ticks =
            state.deadline.load(
                std::memory_order_acquire
            );


        if(ticks == 0)
            return false;


        return std::chrono::steady_clock::now()
            .time_since_epoch()
            .count()
            >= ticks;
    }


    /*
     * Result type of then(): a void predecessor passes no argument to the
     * continuation, a value predecessor passes its result.
     *
     * The specialization keeps std::invoke_result_t<F, void> from ever
     * being formed - that instantiation is ill-formed for a void-only
     * callable and would break the whole overload.
     */
    template <class T, class F, bool = std::is_void_v<T>>
    struct ThenResult;

    template <class T, class F>
    struct ThenResult<T, F, false>
    {
        using type =
            std::invoke_result_t<F, T>;
    };

    template <class T, class F>
    struct ThenResult<T, F, true>
    {
        using type =
            std::invoke_result_t<F>;
    };
}


class TaskGroup;


#endif
