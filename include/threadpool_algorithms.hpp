/*
 * Parallel STL-like algorithms built on ThreadPool::parallel_for (5.5.0).
 *
 * These are free functions, not members: they live in a separate header so
 * users who only need submit()/future composition do not have to compile
 * them. Include this header after <threadpool.hpp>.
 *
 * All algorithms partition an index range into grainsize chunks and run
 * them through the pool. They return std::future<void>, like parallel_for
 * itself: wait on it (or call pool.wait()) before reading the output.
 *
 * Each algorithm follows the STL convention of taking iterator pairs, so
 * it works with std::vector, std::array, raw arrays and any random-access
 * iterator. Only random-access iterators are supported - the index-based
 * partitioning needs O(1) arithmetic on them.
 */

#ifndef THREADPOOL_ALGORITHMS_HPP
#define THREADPOOL_ALGORITHMS_HPP

#include "threadpool.hpp"

#include <algorithm>
#include <cstddef>
#include <future>
#include <iterator>
#include <numeric>
#include <type_traits>
#include <utility>
#include <vector>


namespace threadpool_algorithms_detail
{
    /* Default grain: small enough to expose parallelism, large enough to
     * keep per-task overhead off the hot path. */
    inline std::size_t default_grainsize(
        std::size_t count,
        std::size_t workers
    )
    {
        if(count == 0)
            return 1;

        std::size_t w = workers > 0 ? workers : 1;

        const std::size_t grain =
            (count + w - 1) / w;

        return grain > 0 ? grain : 1;
    }


    template <class It>
    void require_random_access()
    {
        static_assert(
            std::is_base_of_v<
                std::random_access_iterator_tag,
                typename std::iterator_traits<It>::iterator_category
            >,
            "threadpool algorithms require random-access iterators"
        );
    }
}


/**
 * Parallel fill: assign 'value' to every element in [first, last).
 */
template <class It, class T>
std::future<void> parallel_fill(
    ThreadPool& pool,
    It first,
    It last,
    const T& value,
    std::size_t grainsize = 0
)
{
    using namespace threadpool_algorithms_detail;

    require_random_access<It>();

    const std::size_t count =
        static_cast<std::size_t>(last - first);

    if(grainsize == 0)
        grainsize =
            default_grainsize(
                count,
                pool.get_metrics().max_threads
            );

    return pool.parallel_for(
        0,
        count,
        grainsize,
        /*
         * Capture by value: parallel_for is asynchronous, so a reference
         * to this function's 'value' parameter would dangle by the time
         * a worker runs.
         */
        [first, value](std::size_t i)
        {
            first[static_cast<std::ptrdiff_t>(i)] = value;
        }
    );
}


/**
 * Parallel iota: write start, start+1, ... into [first, last).
 */
template <class It, class T>
std::future<void> parallel_iota(
    ThreadPool& pool,
    It first,
    It last,
    T start,
    std::size_t grainsize = 0
)
{
    using namespace threadpool_algorithms_detail;

    require_random_access<It>();

    const std::size_t count =
        static_cast<std::size_t>(last - first);

    if(grainsize == 0)
        grainsize =
            default_grainsize(
                count,
                pool.get_metrics().max_threads
            );

    return pool.parallel_for(
        0,
        count,
        grainsize,
        [first, start](std::size_t i)
        {
            first[static_cast<std::ptrdiff_t>(i)] =
                static_cast<T>(start + static_cast<T>(i));
        }
    );
}


/**
 * Parallel transform: apply 'op' to each element of [first, last) and
 * write the results to 'out'. Input and output ranges must not overlap
 * in a way that would create a data race.
 */
template <class InIt, class OutIt, class UnaryOp>
std::future<void> parallel_transform(
    ThreadPool& pool,
    InIt first,
    InIt last,
    OutIt out,
    UnaryOp op,
    std::size_t grainsize = 0
)
{
    using namespace threadpool_algorithms_detail;

    require_random_access<InIt>();
    require_random_access<OutIt>();

    const std::size_t count =
        static_cast<std::size_t>(last - first);

    if(grainsize == 0)
        grainsize =
            default_grainsize(
                count,
                pool.get_metrics().max_threads
            );

    return pool.parallel_for(
        0,
        count,
        grainsize,
        [first, out, op](std::size_t i)
        {
            out[static_cast<std::ptrdiff_t>(i)] =
                op(
                    first[static_cast<std::ptrdiff_t>(i)]
                );
        }
    );
}


/**
 * Parallel sort over random-access iterators.
 *
 * Split the range into chunks, sort each chunk on a worker, then do a
 * serial k-way merge on the calling thread. The merge is deliberately
 * serial: it avoids a large temporary allocation per worker and keeps
 * the implementation simple. For huge ranges the per-chunk sorting still
 * dominates, so the speed-up is close to linear in the worker count.
 */
template <class It, class Compare = std::less<
    typename std::iterator_traits<It>::value_type
>>
std::future<void> parallel_sort(
    ThreadPool& pool,
    It first,
    It last,
    Compare comp = Compare{},
    std::size_t grainsize = 0
)
{
    using namespace threadpool_algorithms_detail;

    require_random_access<It>();

    using Value =
        typename std::iterator_traits<It>::value_type;

    const std::size_t count =
        static_cast<std::size_t>(last - first);

    if(count < 2)
    {
        std::promise<void> done;

        done.set_value();

        return done.get_future();
    }

    if(grainsize == 0)
        grainsize =
            default_grainsize(
                count,
                pool.get_metrics().max_threads
            );

    if(grainsize >= count)
        grainsize = (count + 1) / 2;

    const std::size_t chunks =
        (count + grainsize - 1) / grainsize;

    auto parts =
        std::make_shared<std::vector<std::vector<Value>>>(
            chunks
        );

    auto boundaries =
        std::make_shared<std::vector<std::size_t>>(
            chunks + 1
        );

    for(std::size_t i = 0; i < chunks; ++i)
    {
        const std::size_t begin =
            i * grainsize;

        const std::size_t end =
            std::min(
                begin + grainsize,
                count
            );

        (*boundaries)[i] = begin;

        (*parts)[i].assign(
            first + static_cast<std::ptrdiff_t>(begin),
            first + static_cast<std::ptrdiff_t>(end)
        );
    }

    (*boundaries)[chunks] = count;

    auto sorted =
        pool.parallel_for(
            0,
            chunks,
            1,
            [parts, comp](std::size_t i)
            {
                std::sort(
                    (*parts)[i].begin(),
                    (*parts)[i].end(),
                    comp
                );
            }
        );

    return pool.then(
        std::move(sorted),
        [parts, boundaries, first, last, comp, chunks]()
        {
            /*
             * Serial k-way merge into a temporary, then copy back. The
             * merge is stable with respect to the chunk order.
             */
            std::vector<Value> merged;

            merged.reserve(
                static_cast<std::size_t>(last - first)
            );

            std::vector<std::size_t> cursor(chunks, 0);

            for(;;)
            {
                std::size_t best = chunks;

                for(std::size_t i = 0; i < chunks; ++i)
                {
                    if(cursor[i] >= (*parts)[i].size())
                        continue;

                    if(best == chunks
                        ||
                        comp(
                            (*parts)[i][cursor[i]],
                            (*parts)[best][cursor[best]]
                        ))
                    {
                        best = i;
                    }
                }

                if(best == chunks)
                    break;

                merged.push_back(
                    (*parts)[best][cursor[best]]
                );

                ++cursor[best];
            }

            std::copy(
                merged.begin(),
                merged.end(),
                first
            );
        }
    );
}


/**
 * Parallel inclusive scan (prefix sum).
 *
 * Phase 1 computes a local prefix sum for each chunk in parallel; phase 2
 * adds the exclusive prefix of preceding chunks to each element, also in
 * parallel. Work is O(n) overall with O(chunks) extra space.
 */
template <
    class InIt,
    class OutIt,
    class BinaryOp = std::plus<
        typename std::iterator_traits<InIt>::value_type
    >
>
std::future<void> parallel_inclusive_scan(
    ThreadPool& pool,
    InIt first,
    InIt last,
    OutIt out,
    BinaryOp op = BinaryOp{},
    std::size_t grainsize = 0
)
{
    using namespace threadpool_algorithms_detail;

    require_random_access<InIt>();
    require_random_access<OutIt>();

    using Value =
        typename std::iterator_traits<InIt>::value_type;

    const std::size_t count =
        static_cast<std::size_t>(last - first);

    if(count == 0)
    {
        std::promise<void> done;

        done.set_value();

        return done.get_future();
    }

    if(grainsize == 0)
        grainsize =
            default_grainsize(
                count,
                pool.get_metrics().max_threads
            );

    if(grainsize > count)
        grainsize = count;

    const std::size_t chunks =
        (count + grainsize - 1) / grainsize;

    auto offsets =
        std::make_shared<std::vector<Value>>(chunks);

    auto partials =
        pool.parallel_for(
            0,
            chunks,
            1,
            [first, out, op, offsets, grainsize, count]
            (std::size_t c)
            {
                const std::size_t begin = c * grainsize;

                const std::size_t end =
                    std::min(
                        begin + grainsize,
                        count
                    );

                Value acc{};

                for(std::size_t i = begin; i < end; ++i)
                {
                    const Value v =
                        first[static_cast<std::ptrdiff_t>(i)];

                    acc = op(acc, v);

                    out[static_cast<std::ptrdiff_t>(i)] = acc;
                }

                (*offsets)[c] = acc;
            }
        );

    return pool.then(
        std::move(partials),
        [out, op, offsets, grainsize, count, chunks]()
        {
            /*
             * Turn per-chunk totals into exclusive offsets. Done on the
             * caller thread: the number of chunks is small.
             */
            std::vector<Value> exclusive(chunks);

            Value running{};

            for(std::size_t c = 0; c < chunks; ++c)
            {
                exclusive[c] = running;

                running = op(
                    running,
                    (*offsets)[c]
                );
            }

            for(std::size_t c = 1; c < chunks; ++c)
            {
                const std::size_t begin = c * grainsize;

                const std::size_t end =
                    std::min(
                        begin + grainsize,
                        count
                    );

                for(std::size_t i = begin; i < end; ++i)
                {
                    out[static_cast<std::ptrdiff_t>(i)] =
                        op(
                            exclusive[c],
                            out[static_cast<std::ptrdiff_t>(i)]
                        );
                }
            }
        }
    );
}


#endif
