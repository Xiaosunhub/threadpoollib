/*
 * Retry policy and backoff helper.
 *
 * Split out of threadpool.hpp in 5.5.0. The umbrella header still
 * includes every one of these, so existing single-include code is
 * unaffected; each header also stands on its own.
 */

#ifndef THREADPOOL_RETRY_HPP
#define THREADPOOL_RETRY_HPP

#include "threadpool_fwd.hpp"

namespace threadpool_detail
{

/*
 * Retry policy (5.4.0).
 *
 * The whole retry loop lives inside the packaged_task callable, so a
 * task with N attempts still occupies one worker, not N submissions.
 * Bound arguments are reused across attempts, so they must be safe to
 * pass as lvalues more than once (a move-only argument is consumed by
 * the first attempt - use submit_shared / a shared_ptr in that case).
 */
enum class RetryBackoff
{
    NONE,
    FIXED,
    LINEAR,
    EXPONENTIAL
};


struct RetryPolicy
{
    /* Total attempts, including the first one. Values below 1 clamp to 1. */
    std::size_t max_attempts = 3;

    RetryBackoff backoff = RetryBackoff::NONE;

    std::chrono::milliseconds initial_delay{1};

    /* Exponential / linear growth is capped here. */
    std::chrono::milliseconds max_delay{1000};

    /*
     * Optional predicate over the last exception. Returning false stops
     * retrying and rethrows that exception. An empty predicate retries
     * every exception except TaskCancelled (cancellation is a request,
     * not a failure worth repeating).
     */
    std::function<bool(std::exception_ptr)> retry_if;
};


/*
 * Delay before attempt number 'completed' (1-based count of attempts
 * already made). Kept as a plain inline helper so the retry loop in the
 * header has no state of its own.
 */
inline std::chrono::milliseconds retry_backoff_delay(
    const RetryPolicy& policy,
    std::size_t completed
)
{
    if(policy.backoff == RetryBackoff::NONE)
        return std::chrono::milliseconds{0};


    /*
     * Saturating multiplier: an exponential policy with a large attempt
     * count must not overflow before it reaches max_delay.
     */
    const std::uint64_t cap =
        policy.max_delay.count() > 0
            ? static_cast<std::uint64_t>(
                policy.max_delay.count()
            )
            : 0;

    if(cap == 0)
        return std::chrono::milliseconds{0};


    const std::uint64_t initial =
        policy.initial_delay.count() > 0
            ? static_cast<std::uint64_t>(
                policy.initial_delay.count()
            )
            : 0;

    if(initial == 0)
        return std::chrono::milliseconds{0};


    /*
     * Saturating growth: stop as soon as the next step would pass the
     * cap, so a large attempt count never overflows before clamping.
     * FIXED keeps delay == initial; LINEAR adds initial each time;
     * EXPONENTIAL doubles the previous delay.
     */
    if(policy.backoff == RetryBackoff::FIXED)
    {
        return std::chrono::milliseconds(
            static_cast<std::chrono::milliseconds::rep>(
                initial < cap ? initial : cap
            )
        );
    }


    std::uint64_t delay = initial;

    for(std::size_t i = 1; i < completed; ++i)
    {
        const std::uint64_t step =
            policy.backoff == RetryBackoff::LINEAR
                ? initial
                : delay;

        if(delay >= cap || step >= cap - delay)
        {
            return std::chrono::milliseconds(
                static_cast<std::chrono::milliseconds::rep>(cap)
            );
        }

        delay += step;
    }


    const std::uint64_t ms = delay;


    return std::chrono::milliseconds(
        static_cast<std::chrono::milliseconds::rep>(ms)
    );
}

}




#endif
