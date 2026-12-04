/*
 * Executor adapters (5.5.0).
 *
 * ThreadPool deliberately runs tasks concurrently. Some workloads need a
 * different guarantee: serial execution in submission order. A
 * serial_executor provides that without dedicating a worker thread - it
 * chains tasks through futures so at most one task of a given executor
 * runs at a time, while different executors still run in parallel on
 * the same pool.
 *
 * Only <threadpool.hpp> is required.
 */

#ifndef THREADPOOL_EXECUTORS_HPP
#define THREADPOOL_EXECUTORS_HPP

#include "threadpool.hpp"

#include <future>
#include <memory>
#include <mutex>
#include <utility>


/**
 * A serial execution context on top of a ThreadPool.
 *
 * post() returns a future carrying the callable's result. Tasks posted
 * to the same executor are executed in FIFO order, one at a time. A
 * throwing task does not stop subsequent tasks: its exception is stored
 * in its own future and the chain continues.
 *
 * Each post submits one waiter task that blocks on the previous tail
 * (a shared_future, so copying it does not consume the predecessor),
 * runs the callable, then fulfils a fresh promise that becomes the new
 * tail. A worker is occupied while a task waits for its predecessor, so
 * the pool needs a spare worker when several executors are used.
 */
class serial_executor
{
public:
    explicit serial_executor(ThreadPool& pool)
        : pool_(pool)
        , state_(
            std::make_shared<State>()
        )
    {
        /* A ready predecessor for the very first post(). */
        std::promise<void> ready;

        ready.set_value();

        state_->tail = ready.get_future().share();
    }


    /**
     * Post a callable to this executor. Returns its result future.
     */
    template <class F, class... Args>
    auto post(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>
    {
        using ReturnType =
            std::invoke_result_t<F, Args...>;

        auto callable =
            std::make_shared<
                std::decay_t<F>
            >(std::forward<F>(f));

        auto bound =
            std::make_shared<
                std::tuple<std::decay_t<Args>...>
            >(std::forward<Args>(args)...);

        auto result_promise =
            std::make_shared<std::promise<ReturnType>>();

        auto result_future =
            result_promise->get_future();

        auto chain_promise =
            std::make_shared<std::promise<void>>();

        auto chain_future =
            chain_promise->get_future().share();

        auto previous =
            std::make_shared<std::shared_future<void>>();

        auto state = state_;

        {
            std::lock_guard<std::mutex> lock(
                state->mtx
            );

            *previous = state->tail;

            state->tail = chain_future;
        }


        (void)pool_.submit(
            [previous, chain_promise, callable, bound,
             result_promise]()
            {
                try
                {
                    previous->wait();

                    if constexpr(
                        std::is_void_v<ReturnType>
                    )
                    {
                        std::apply(
                            *callable,
                            std::move(*bound)
                        );

                        result_promise->set_value();
                    }
                    else
                    {
                        result_promise->set_value(
                            std::apply(
                                *callable,
                                std::move(*bound)
                            )
                        );
                    }
                }
                catch(...)
                {
                    try
                    {
                        result_promise->set_exception(
                            std::current_exception()
                        );
                    }
                    catch(...)
                    {
                    }
                }

                /*
                 * Always release the next link, even when this task
                 * failed: one exception must not stall the executor.
                 */
                chain_promise->set_value();
            }
        );

        return result_future;
    }


    /* Wait until every posted task has finished. */
    void drain()
    {
        std::shared_future<void> tail;

        {
            std::lock_guard<std::mutex> lock(
                state_->mtx
            );

            tail = state_->tail;
        }

        if(tail.valid())
            tail.wait();
    }


private:
    struct State
    {
        std::mutex mtx;
        std::shared_future<void> tail;
    };


private:
    ThreadPool& pool_;
    std::shared_ptr<State> state_;
};


#endif
