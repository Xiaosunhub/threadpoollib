/*
 * Periodic chain state, callable binder and handle.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_PERIODIC_HPP
#define THREADPOOL_PERIODIC_HPP

#include "threadpool_cancel.hpp"
#include "threadpool_retry.hpp"

namespace threadpool_detail
{

/*
 * Shared state of one periodic chain (5.2.0).
 *
 * A periodic task is not a single queued task but a chain of deferred
 * submissions: every period, once its callable returns, submits the next
 * one. PeriodicChain is the anchor every link captures, so the handle
 * can steer the whole chain and the runners can find the next deadline.
 *
 * Ownership is a plain shared_ptr held by both the handle and every
 * queued runner; there is no cycle, because the chain never holds a
 * reference to any runner.
 */
struct PeriodicChain
{
    /*
     * Guards error only; everything else is atomic or written once
     * before the first period is submitted.
     */
    std::mutex mtx;


    /*
     * The user exception that ended the chain, if the chain ended by
     * an exception rather than by cancel() or pool shutdown.
     */
    std::exception_ptr error;


    /*
     * The writable side of the chain's cancellation domain. Every
     * period's queued task carries source.token(), so request_cancel()
     * skips any not-yet-started period and lets a running one observe
     * the cancellation through ThreadPool::current_token().
     */
    CancellationSource source;


    /*
     * The user callable with its bound arguments, shared by every
     * runner: one callable object serves the whole chain, so mutable
     * state inside it persists across periods instead of being copied
     * per run.
     */
    std::function<void()> user;


    /*
     * Completed executions so far.
     */
    std::atomic<std::uint64_t> runs{0};


    /*
     * Set once the chain will not schedule another period. Written by
     * the runner on cancellation or failure; read before scheduling.
     */
    std::atomic<bool> dead{false};


    /*
     * Deadline of period 0. For fixed-rate chains every later period is
     * first + n * period, which keeps the schedule anchored to the
     * originally intended start times; written once below and only read
     * afterwards, so it needs no synchronization.
     */
    std::chrono::steady_clock::time_point first;
};


/*
 * Binds a user callable and its arguments into a zero-argument,
 * result-discarding std::function for use inside a periodic chain.
 *
 * Arguments are held by value and passed as lvalues on EVERY
 * invocation: the same function object serves the whole chain, so
 * std::apply must not move out of the bound state on the first run.
 *
 * The result is discarded because a periodic chain has no per-run
 * consumer for it; the runs() counter and last_error() are the
 * observable outcome.
 */
template <class F, class... Args>
std::function<void()> make_periodic_callable(
    F&& f,
    Args&&... args
)
{
    using Callable =
        std::decay_t<F>;

    using ArgsTuple =
        std::tuple<std::decay_t<Args>...>;


    return [
        callable = Callable(
            std::forward<F>(f)
        ),
        bound = ArgsTuple(
            std::forward<Args>(args)...
        )
    ]() mutable
    {
        if constexpr(
            std::is_void_v<
                std::invoke_result_t<
                    Callable&,
                    std::decay_t<Args>...
                >
            >
        )
        {
            std::apply(
                callable,
                bound
            );
        }
        else
        {
            (void)std::apply(
                callable,
                bound
            );
        }
    };
}


}

/**
 * Control handle for a periodic task (5.2.0).
 *
 * A periodic task keeps submitting itself until it is stopped, so the
 * classic future/handle pair does not fit: there is one future per
 * period, endlessly. PeriodicTaskHandle is the single control surface
 * for the whole chain instead.
 */
class PeriodicTaskHandle
{
public:
    PeriodicTaskHandle() = default;


    /*
     * Stop the chain after the current period returns.
     *
     * A period that is still queued is skipped outright (its token is
     * already cancelled when the worker picks it up); a period that is
     * running runs to completion, cooperatively - the callable may
     * observe ThreadPool::current_token() and bail out early, but it is
     * never terminated forcibly.
     *
     * Idempotent and thread-safe.
     */
    void cancel()
    {
        if(state_)
            state_->source.request_cancel();
    }


    bool is_cancelled() const
    {
        return state_
            && state_->source.is_cancelled();
    }


    /*
     * How many periods completed successfully so far. Note that a
     * running period is not counted until its callable returns.
     */
    std::uint64_t runs() const
    {
        return state_
            ? state_->runs.load(std::memory_order_relaxed)
            : 0;
    }


    /*
     * The exception that ended the chain, if any.
     *
     * A chain ended by cancel() or by pool shutdown carries no error;
     * a chain ended by a throwing callable stores that exception here.
     * The exception is still delivered to nothing else - a periodic
     * chain has no single future to carry it - so callers that care
     * about per-period failures should catch inside the callable.
     */
    std::exception_ptr last_error() const
    {
        if(!state_)
            return nullptr;


        std::lock_guard<std::mutex> lock(state_->mtx);


        return state_->error;
    }


    bool valid() const
    {
        return static_cast<bool>(state_);
    }


    explicit operator bool() const
    {
        return valid();
    }


private:
    explicit PeriodicTaskHandle(
        std::shared_ptr<threadpool_detail::PeriodicChain> state
    )
        : state_(std::move(state))
    {
    }


private:
    /*
     * A default-constructed handle controls nothing: cancel() and
     * is_cancelled() are no-ops, runs() is 0.
     */
    std::shared_ptr<threadpool_detail::PeriodicChain> state_;


    friend class ThreadPool;
};


#endif
