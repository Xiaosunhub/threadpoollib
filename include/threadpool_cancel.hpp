/*
 * Cancellation token, source and the TaskCancelled exception.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_CANCEL_HPP
#define THREADPOOL_CANCEL_HPP

#include "threadpool_fwd.hpp"

/**
 * Thrown when a task observes a cancellation request.
 *
 * A task submitted through submit_token() receives this exception in its
 * future if the token was cancelled before the task started. Long-running
 * tasks can also receive it by calling token.throw_if_cancelled() (or
 * ThreadPool::current_token().throw_if_cancelled()) themselves.
 */
class TaskCancelled : public std::runtime_error
{
public:
    TaskCancelled()
        : std::runtime_error(
            "ThreadPool: task cancelled"
        )
    {
    }

    explicit TaskCancelled(
        const char* what
    )
        : std::runtime_error(what)
    {
    }
};


/**
 * A cheap, copyable view of a cancellation flag.
 *
 * A default-constructed token is never cancellable: cancellable() is
 * false and every check is a single pointer test. Tokens are obtained
 * from CancellationSource::token() or TaskGroup::token().
 *
 * A cancellation domain can also carry a deadline (5.1.0). Deadlines are
 * evaluated lazily at each check, so passing time cancels the domain
 * without any timer thread; timed_out() tells a deadline apart from an
 * explicit request_cancel().
 *
 * This is cooperative cancellation, not thread termination: a task that
 * never checks its token will run to completion even after a request or
 * a deadline.
 */
class CancellationToken
{
public:
    CancellationToken() = default;


    bool is_cancelled() const
    {
        return state_
            &&
            (state_->flag.load(
                std::memory_order_acquire
            )
                ||
                threadpool_detail::deadline_reached(
                    *state_
                ));
    }


    /*
     * True only when the domain was cancelled by its deadline rather than
     * by an explicit request_cancel().
     */
    bool timed_out() const
    {
        return state_
            &&
            !state_->flag.load(
                std::memory_order_acquire
            )
            &&
            threadpool_detail::deadline_reached(
                *state_
            );
    }


    /*
     * Returns the domain's deadline, or a default-constructed time_point
     * when there is none.
     */
    std::chrono::steady_clock::time_point deadline() const
    {
        if(!state_)
            return std::chrono::steady_clock::time_point{};


        const std::chrono::steady_clock::rep ticks =
            state_->deadline.load(
                std::memory_order_acquire
            );


        if(ticks == 0)
            return std::chrono::steady_clock::time_point{};


        return std::chrono::steady_clock::time_point{
            std::chrono::steady_clock::duration{ticks}
        };
    }


    void throw_if_cancelled() const
    {
        if(!is_cancelled())
            return;


        if(timed_out())
        {
            throw TaskCancelled(
                "ThreadPool: task timed out"
            );
        }


        throw TaskCancelled();
    }


    bool cancellable() const
    {
        return static_cast<bool>(state_);
    }


    explicit operator bool() const
    {
        return cancellable();
    }


private:
    explicit CancellationToken(
        std::shared_ptr<
            threadpool_detail::CancellationState
        > state
    )
        : state_(std::move(state))
    {
    }


private:
    std::shared_ptr<
        threadpool_detail::CancellationState
    > state_;


    friend class CancellationSource;
};


/**
 * The writable side of a cancellation domain.
 *
 * request_cancel() is idempotent and thread-safe; it returns true only
 * for the caller that actually flipped the flag from false to true.
 *
 * Since 5.1.0 a domain can also be given a deadline with cancel_after()
 * or cancel_at(). No timer thread is involved: is_cancelled() compares
 * the clock lazily, so a task that has not started yet sees the expiry
 * the moment its wrapper checks the token.
 */
class CancellationSource
{
public:
    CancellationSource()
        : state_(
            std::make_shared<
                threadpool_detail::CancellationState
            >()
        )
    {
    }


    CancellationToken token() const
    {
        return CancellationToken(state_);
    }


    bool request_cancel()
    {
        bool expected = false;

        return state_->flag.compare_exchange_strong(
            expected,
            true,
            std::memory_order_acq_rel
        );
    }


    /*
     * Arm a deadline relative to now. Repeated calls keep the earliest
     * deadline, which is the only update that cannot weaken a guarantee
     * already promised to a token holder.
     */
    template <class Rep, class Period>
    void cancel_after(
        const std::chrono::duration<Rep, Period>& delay
    )
    {
        const auto ticks =
            std::chrono::duration_cast<
                std::chrono::steady_clock::duration
            >(delay).count();


        set_deadline_ticks(
            std::chrono::steady_clock::now()
                .time_since_epoch()
                .count()
            + ticks
        );
    }


    void cancel_at(
        std::chrono::steady_clock::time_point at
    )
    {
        set_deadline_ticks(
            at.time_since_epoch().count()
        );
    }


    bool is_cancelled() const
    {
        return state_->flag.load(
                std::memory_order_acquire
            )
            ||
            threadpool_detail::deadline_reached(
                *state_
            );
    }


    /*
     * True only when a deadline, rather than request_cancel(), cancelled
     * this domain.
     */
    bool timed_out() const
    {
        return !state_->flag.load(
                std::memory_order_acquire
            )
            &&
            threadpool_detail::deadline_reached(
                *state_
            );
    }


    void throw_if_cancelled() const
    {
        if(!is_cancelled())
            return;


        if(timed_out())
        {
            throw TaskCancelled(
                "ThreadPool: task timed out"
            );
        }


        throw TaskCancelled();
    }


private:
    /*
     * Compare-and-swap loop: an existing earlier deadline always wins.
     */
    void set_deadline_ticks(
        std::chrono::steady_clock::rep ticks
    )
    {
        /*
         * Zero is reserved for "no deadline". A non-positive deadline
         * means "already expired", so clamp it to the first tick of the
         * epoch instead of accidentally disarming the domain.
         */
        if(ticks < 1)
            ticks = 1;


        std::chrono::steady_clock::rep current =
            state_->deadline.load(
                std::memory_order_relaxed
            );


        while((current == 0
                ||
                ticks < current)
            &&
            !state_->deadline.compare_exchange_weak(
                current,
                ticks,
                std::memory_order_acq_rel,
                std::memory_order_relaxed
            ))
        {
        }
    }


private:
    std::shared_ptr<
        threadpool_detail::CancellationState
    > state_;
};


#endif
