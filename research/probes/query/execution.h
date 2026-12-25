#pragma once
#include <mach/mach.h>

enum Op : U { Lookup, Filter, Sum, Join };
struct Task {
    U op, rows, n;
    Plan order;
};
static_assert(sizeof(Task) == 52 && sizeof(Best) == 8);
using Words = std::vector<U>;
constexpr U keys = 65536;

static Words fixture(const Query &q, bool empty) {
    Words in(q.rows + keys * q.n);
    for (U r = 0; r < q.rows; ++r)
        in[r] = empty ? 65539 : 65536 + ((r * 40503u + 65535) & 65535);
    U bit = 0;
    for (U i = 0; i < q.n; ++i) {
        for (U k = 0; k < keys; ++k)
            if (!((k >> bit) & ((1u << q.shift[i]) - 1)))
                in[q.rows + i * keys + k] = 1 + i + (k % 17);
        bit += q.shift[i];
    }
    return in;
}

// Zero marks a rejected row. Input position preserves identity and order.
struct Result {
    Words rows;
    uint64_t sum = 0;
    explicit Result(const Task &t) : rows(t.op == Sum ? 0 : t.rows) {}
    bool operator==(const Result &b) const { return sum == b.sum && rows == b.rows; }
};

// Scan every relation in table ID order, without interpreting the plan.
static Result reference(const Task &t, const Words &in) {
    Result expected(t);
    for (U r = 0; r < t.rows; ++r) {
        U v = in[t.op == Lookup ? in.size() - 1 : r];
        if (t.op == Sum) {
            if (v % 4 == 1)
                expected.sum += v;
        } else if (t.op == Join) {
            bool match = true;
            U total = v;
            for (U j = 0; j < t.n; ++j) {
                U p = in.at(t.rows + keys * j + v % keys);
                match &= p != 0;
                total += p;
            }
            if (match)
                expected.rows[r] = total;
        } else if (t.op == Lookup || v % 4 == 1)
            expected.rows[r] = v;
    }
    return expected;
}

static void cpu(const Task &t, const U *in, Result &result) {
    U jobs = t.rows < 65536 ? 1 : 40;
    U *out = result.rows.data();
    uint64_t partial[40]{};
    auto sums = partial;
    auto run = ^(size_t j) {
      U begin = t.rows * j / jobs, end = t.rows * (j + 1) / jobs;
      if (t.op == Sum) {
          uint64_t s = 0;
          for (U r = begin; r < end; ++r)
              s += (in[r] & 3) == 1 ? in[r] : 0;
          sums[j] = s;
      } else if (t.op == Join) {
          for (U r = begin; r < end; ++r) {
              U v = in[r], k = v & 65535;
              for (U i = 0; i < t.n; ++i) {
                  U p = in[t.rows + t.order[i] * keys + k];
                  if (!p) {
                      v = 0;
                      break;
                  }
                  v += p;
              }
              out[r] = v;
          }
      } else {
          for (U r = begin; r < end; ++r)
              out[r] = t.op == Lookup || (in[r] & 3) == 1 ? in[r] : 0;
      }
    };
    if (jobs == 1)
        run(0);
    else
        dispatch_apply(jobs, DISPATCH_APPLY_AUTO, run);
    for (auto s : partial)
        result.sum += s;
}

struct Metrics {
    double copyIn = 0, wait = 0, kernel = 0, fetch = 0;
    size_t metal = 0;
};

static bool gpu(Metal &m, const Task &t, const U *in, Result &result, Metrics &stats) {
    size_t bytes = (t.rows + keys * t.n) * sizeof(U);
    U groups = (t.rows + 255) / 256;
    U count = t.op == Sum ? groups * 256 / m.execute.threadExecutionWidth : t.rows;
    if (bytes + count * sizeof(U) > m.budget)
        return false;
    auto src = m.buffer(bytes), dst = m.buffer(count * sizeof(U));
    if (!src || !dst)
        return false;
    stats.metal = src.allocatedSize + dst.allocatedSize;
    auto start = Clock::now();
    memcpy(src.contents, in, bytes);
    stats.copyIn = us(start);
    start = Clock::now();
    auto cmd = [m.queue commandBuffer];
    auto enc = [cmd computeCommandEncoder];
    [enc setComputePipelineState:m.execute];
    [enc setBytes:&t length:sizeof(t) atIndex:0];
    [enc setBuffer:src offset:0 atIndex:1];
    [enc setBuffer:dst offset:0 atIndex:2];
    stats.kernel = m.submit(cmd, enc, groups);
    stats.wait = us(start);
    start = Clock::now();
    auto values = (U *)dst.contents;
    if (t.op == Sum) {
        for (U i = 0; i < count; ++i)
            result.sum += values[i];
    } else
        memcpy(result.rows.data(), values, count * sizeof(U));
    stats.fetch = us(start);
    return true;
}

static size_t resident() {
    mach_task_basic_info_data_t info{};
    mach_msg_type_number_t size = MACH_TASK_BASIC_INFO_COUNT;
    check(task_info(mach_task_self(), MACH_TASK_BASIC_INFO, (task_info_t)&info, &size) ==
              KERN_SUCCESS,
          "rss");
    return info.resident_size;
}
