#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include "search.h"

static void check(bool ok, const char *what, NSError *error = nil) {
    if (!ok) {
        fprintf(stderr, "%s %s\n", what, error ? error.localizedDescription.UTF8String : "");
        exit(1);
    }
}

struct Metal {
    id<MTLDevice> device = nil;
    id<MTLCommandQueue> queue = nil;
    id<MTLComputePipelineState> search = nil, execute = nil;
    size_t budget = 0;
    void setup(NSString *path) {
        device = MTLCreateSystemDefaultDevice();
        if (!device)
            return;
        budget = device.recommendedMaxWorkingSetSize;
        queue = [device newCommandQueue];
        NSError *error = nil;
        NSString *src = [NSString stringWithContentsOfFile:path
                                                  encoding:NSUTF8StringEncoding
                                                     error:&error];
        check(src != nil, "source", error);
        auto lib = [device newLibraryWithSource:src options:nil error:&error];
        check(lib != nil, "shader", error);
        search = [device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"search"]
                                                       error:&error];
        check(queue && search, "search pipeline", error);
        execute =
            [device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"executePlan"]
                                                  error:&error];
        check(execute != nil, "execute pipeline", error);
    }
    id<MTLBuffer> buffer(size_t bytes) {
        if (bytes > budget || bytes > device.maxBufferLength)
            return nil;
        return [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
    }
    double submit(id<MTLCommandBuffer> cmd, id<MTLComputeCommandEncoder> enc, U groups) {
        check(cmd && enc, "command");
        [enc dispatchThreadgroups:MTLSizeMake(groups, 1, 1)
            threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
        [enc endEncoding];
        [cmd commit];
        [cmd waitUntilCompleted];
        check(cmd.status == MTLCommandBufferStatusCompleted, "dispatch", cmd.error);
        return (cmd.GPUEndTime - cmd.GPUStartTime) * 1e6;
    }
    bool plan(const Query &q, Best &b, double &kernel) {
        U groups = (q.permutations + 255) / 256;
        U count = groups * 256 / search.threadExecutionWidth;
        auto out = buffer(count * sizeof(Best));
        if (!out)
            return false;
        auto cmd = [queue commandBuffer];
        auto enc = [cmd computeCommandEncoder];
        [enc setComputePipelineState:search];
        [enc setBytes:&q length:sizeof(q) atIndex:0];
        [enc setBuffer:out offset:0 atIndex:1];
        kernel = submit(cmd, enc, groups);
        auto data = (Best *)out.contents;
        for (U i = 0; i < count; ++i)
            b.take(data[i]);
        return true;
    }
};

#include "execution.h"

static void measure(Metal &m, U n, U graph, U rows, Op op, bool empty = false) {
    auto setup = Clock::now();
    Query q(n, rows, graph);
    auto in = fixture(q, empty);
    double prepare = us(setup);
    Task t{op, op == Lookup ? 1u : rows, n, {}};
    Result expected = reference(t, in);
    Best optimum = dynamicSearch(q);
    const char *name = empty ? (op == Join  ? "emptyJoin"
                                : op == Sum ? "emptySum"
                                            : "emptyFilter")
                             : (const char *[]){"point", "filter", "sum", "join"}[op];
    std::vector<const char *> modes = n ? std::vector<const char *>{"CC", "CG", "GC", "GG", "EC"}
                                        : std::vector<const char *>{"CC", "CG"};
    for (int trial = -1; trial < 7; ++trial) {
        std::rotate(modes.begin(), modes.begin() + 1, modes.end());
        for (auto mode : modes)
            @autoreleasepool {
                Metrics stats;
                double kernel = 0;
                char planner = mode[0], executor = mode[1];
                auto start = Clock::now();
                Best best;
                if (planner == 'G' && (!m.device || !m.plan(q, best, kernel)))
                    planner = 'C';
                if (planner == 'C')
                    best = dynamicSearch(q);
                if (planner == 'E')
                    best = parallelSearch(q);
                Best replay = evaluate(q, best.rank, &t.order);
                auto planned = Clock::now();
                Result result(t);
                const U *input = in.data() + (op == Lookup ? rows - 1 : 0);
                if (executor == 'G' && (!m.device || !gpu(m, t, input, result, stats)))
                    executor = 'C';
                if (executor == 'C')
                    cpu(t, input, result);
                auto done = Clock::now();
                double plan = std::chrono::duration<double, std::micro>(planned - start).count();
                double exec = std::chrono::duration<double, std::micro>(done - planned).count();
                check(best.cost == optimum.cost && best.rank == optimum.rank &&
                          replay.cost == best.cost,
                      "plan");
                check(result == expected, "result");
                size_t host = (in.size() + result.rows.size()) * sizeof(U) + sizeof(result.sum);
                printf("%s,%u,%u,%u,%d,%s,%c%c,%u,%u,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%"
                       "zu,%zu,%zu,%llu,%zu\n",
                       name, n, graph, rows, trial, mode, planner, executor, best.cost, best.rank,
                       prepare, plan, kernel, exec, stats.copyIn, stats.wait, stats.kernel,
                       stats.fetch, plan + exec, host, stats.metal, resident(), result.sum,
                       size_t(std::count_if(result.rows.begin(), result.rows.end(),
                                            [](U x) { return x != 0; })));
            }
    }
}

int main(int argc, char **argv) {
    @autoreleasepool {
        check(argc == 3 && (!strcmp(argv[2], "metal") || !strcmp(argv[2], "cpu") ||
                            !strcmp(argv[2], "limited") || !strcmp(argv[2], "auto")),
              "usage: probe query.metal metal|cpu|limited|auto");
        Metal m;
        auto start = Clock::now();
        if (strcmp(argv[2], "cpu"))
            m.setup([NSString stringWithUTF8String:argv[1]]);
        if (!strcmp(argv[2], "metal") || !strcmp(argv[2], "limited"))
            check(m.device != nil, "Metal required");
        if (!strcmp(argv[2], "limited"))
            m.budget = 1;
        fprintf(stderr, "device=%s budget=%zu setup_us=%.3f\n",
                m.device ? m.device.name.UTF8String : "none", m.budget, us(start));
        puts("op,n,graph,rows,trial,requested,actual,cost,rank,prepare,plan,search_gpu,exec,copy,"
             "submit_wait,gpu,fetch,total,host,metal,rss,sum,hits");
        for (U n : {3, 6, 9, 10})
            for (U g : {0, 1, 2})
                measure(m, n, g, 65536, Join);
        for (U rows : {31, 65536, 1048576, 8388608}) {
            for (Op op : {Lookup, Filter, Sum})
                measure(m, 0, 0, rows, op);
            if (rows != 65536)
                measure(m, 6, 1, rows, Join);
        }
        measure(m, 0, 0, 257, Filter, true);
        measure(m, 0, 0, 257, Sum, true);
        measure(m, 3, 1, 257, Join, true);
    }
}
