/*
 * A bounded MPMC channel (5.5.0).
 *
 * ThreadPool's queue is optimized for fire-and-forget tasks, not for
 * passing values between producers and consumers. Channel<T> fills that
 * gap: any number of threads may push and pop concurrently, and a bounded
 * capacity gives back-pressure when producers outrun consumers.
 *
 * The channel depends only on <threadpool_fwd.hpp> (for CancellationToken),
 * so it can be used without pulling in the whole pool implementation.
 */

#ifndef THREADPOOL_CHANNEL_HPP
#define THREADPOOL_CHANNEL_HPP

#include "threadpool_cancel.hpp"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>


/**
 * Thrown when an operation is attempted on a closed channel.
 */
class ChannelClosed : public std::runtime_error
{
public:
    ChannelClosed()
        : std::runtime_error("Channel: closed")
    {
    }
};


/**
 * A bounded multi-producer / multi-consumer value channel.
 *
 * capacity 0 means unbounded. push() blocks when full, pop() blocks when
 * empty. close() wakes every waiter and makes subsequent operations fail
 * immediately; pending elements can still be drained with try_pop().
 *
 * A CancellationToken can be supplied to push/pop to make a blocked call
 * return an empty optional instead of waiting. Cancellation is polled at
 * each wake-up, so it is prompt under normal contention.
 */
template <class T>
class Channel
{
public:
    explicit Channel(std::size_t capacity = 0)
        : capacity_(capacity)
        , closed_(false)
    {
    }

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;


    /* True when capacity_ == 0 (no upper bound). */
    bool unbounded() const
    {
        return capacity_ == 0;
    }


    std::size_t capacity() const
    {
        return capacity_;
    }


    /**
     * Push a value. Blocks while the channel is full.
     * Returns false if the channel was closed or the token was cancelled.
     */
    bool push(T value, CancellationToken token = {})
    {
        std::unique_lock<std::mutex> lock(mtx_);

        for(;;)
        {
            if(closed_)
                return false;

            if(token.is_cancelled())
                return false;

            if(!full_locked())
            {
                queue_.push_back(std::move(value));

                lock.unlock();

                not_empty_.notify_one();

                return true;
            }

            not_full_.wait_for(
                lock,
                std::chrono::milliseconds(10)
            );
        }
    }


    /**
     * Pop a value. Blocks while the channel is empty.
     * Returns an empty optional if closed or cancelled.
     */
    std::optional<T> pop(
        CancellationToken token = {}
    )
    {
        std::unique_lock<std::mutex> lock(mtx_);

        for(;;)
        {
            if(token.is_cancelled())
                return std::nullopt;

            if(!queue_.empty())
            {
                T value =
                    std::move(queue_.front());

                queue_.pop_front();

                lock.unlock();

                not_full_.notify_one();

                return value;
            }

            if(closed_)
                return std::nullopt;

            not_empty_.wait_for(
                lock,
                std::chrono::milliseconds(10)
            );
        }
    }


    /* Non-blocking variants. */

    bool try_push(T value)
    {
        std::lock_guard<std::mutex> lock(mtx_);

        if(closed_ || full_locked())
            return false;

        queue_.push_back(std::move(value));

        not_empty_.notify_one();

        return true;
    }


    std::optional<T> try_pop()
    {
        std::lock_guard<std::mutex> lock(mtx_);

        if(queue_.empty())
            return std::nullopt;

        T value = std::move(queue_.front());

        queue_.pop_front();

        not_full_.notify_one();

        return value;
    }


    /**
     * Stop accepting new values and wake all waiters.
     * Idempotent and thread-safe.
     */
    void close()
    {
        {
            std::lock_guard<std::mutex> lock(mtx_);

            closed_ = true;
        }

        not_empty_.notify_all();

        not_full_.notify_all();
    }


    bool is_closed() const
    {
        std::lock_guard<std::mutex> lock(mtx_);

        return closed_;
    }


    bool empty() const
    {
        std::lock_guard<std::mutex> lock(mtx_);

        return queue_.empty();
    }


    std::size_t size() const
    {
        std::lock_guard<std::mutex> lock(mtx_);

        return queue_.size();
    }


private:
    bool full_locked() const
    {
        return capacity_ != 0
            && queue_.size() >= capacity_;
    }


private:
    const std::size_t capacity_;

    mutable std::mutex mtx_;

    std::condition_variable not_empty_;
    std::condition_variable not_full_;

    std::deque<T> queue_;

    bool closed_;
};


#endif
