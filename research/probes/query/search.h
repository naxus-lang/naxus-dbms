#pragma once
#include <algorithm>
#include <array>
#include <chrono>
#include <vector>
#include <dispatch/dispatch.h>

using U = uint32_t;
using Plan = std::array<U, 10>;
using Clock = std::chrono::steady_clock;
inline double us(Clock::time_point t) {
    return std::chrono::duration<double, std::micro>(Clock::now() - t).count();
}

struct Query {
    U n, rows, permutations = 1;
    U edges[10]{}, shift[10]{}, weight[10]{};

    Query(U dims, U count, U graph) : n(dims), rows(count) {
        // Bit n represents the fact table. Dimensions have unique keys.
        for (U i = 0; i < n; ++i) {
            permutations *= i + 1;
            if (!i || graph == 1 || (graph == 2 && i == n - 1))
                edges[i] |= 1u << n;
            if (graph != 1 && i) {
                edges[i] |= 1u << (i - 1);
                edges[i - 1] |= 1u << i;
            }
            shift[i] = (2 * i + 1) % 3;
            weight[i] = 1 + (i * 3 + n) % 5;
        }
    }
};
static_assert(sizeof(Query) == 33 * sizeof(U));

struct Best {
    U cost = UINT32_MAX, rank = UINT32_MAX;
    void take(Best b) {
        if (b.cost < cost || (b.cost == cost && b.rank < rank))
            *this = b;
    }
};

// Least significant mixed-radix digit selects the first dimension.
static Best evaluate(const Query &q, U rank, Plan *order = nullptr) {
    U key = rank, mask = 1u << q.n, rows = q.rows, cost = 0;
    Plan pool{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (U left = q.n; left; --left) {
        U pos = key % left, i = pool[pos];
        if (!(mask & q.edges[i]))
            return {};
        if (order)
            (*order)[q.n - left] = i;
        pool[pos] = pool[left - 1];
        key /= left;
        cost += rows * q.weight[i];
        rows >>= q.shift[i];
        mask |= 1u << i;
    }
    return {cost, rank};
}

static Best parallelSearch(const Query &q) {
    U jobs = std::min(80u, q.permutations);
    Best results[80];
    Best *dst = results;
    dispatch_apply(jobs, DISPATCH_APPLY_AUTO, ^(size_t j) {
      Best b;
      for (U r = j * q.permutations / jobs; r < (j + 1) * q.permutations / jobs; ++r)
          b.take(evaluate(q, r));
      dst[j] = b;
    });
    Best b;
    for (U j = 0; j < jobs; ++j)
        b.take(results[j]);
    return b;
}

// Remaining pool order depends on the prefix. Store optimal suffix cost
// only, then reconstruct the lowest rank by tracing all equal minima.
static Best dynamicSearch(const Query &q) {
    U end = (1u << q.n) - 1, dp[1024];
    dp[end] = 0;
    for (U m = end; m--;) {
        U rows = q.rows;
        for (U bits = m; bits; bits &= bits - 1)
            rows >>= q.shift[__builtin_ctz(bits)];
        dp[m] = UINT32_MAX;
        for (U bits = end ^ m; bits; bits &= bits - 1) {
            U i = __builtin_ctz(bits);
            if (q.edges[i] & (m | (1u << q.n)))
                dp[m] = std::min(dp[m], rows * q.weight[i] + dp[m | (1u << i)]);
        }
    }
    auto trace = [&](auto &&self, Plan pool, U left, U m, U rows) -> U {
        if (!left)
            return 0;
        U rank = UINT32_MAX;
        for (U p = 0; p < left; ++p) {
            U i = pool[p], next = m | (1u << i);
            if (!(q.edges[i] & (m | (1u << q.n))) || dp[m] != rows * q.weight[i] + dp[next])
                continue;
            Plan rest = pool;
            rest[p] = pool[left - 1];
            rank = std::min(rank, p + left * self(self, rest, left - 1, next, rows >> q.shift[i]));
        }
        return rank;
    };
    return {dp[0], trace(trace, {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, q.n, 0, q.rows)};
}
