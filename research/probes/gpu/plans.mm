#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <dispatch/dispatch.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <vector>

using namespace std;
using Clock = chrono::steady_clock;
using U = uint32_t;
struct Stats { U weight, shift, discountMask; };
struct Best { U cost, rank; };
constexpr U MAX_DIM = 10, WIDTH = 256, INITIAL = 1u<<20;
static_assert(sizeof(Stats)==12 && sizeof(Best)==8);

// Each rank selects a distinct permutation by swapping the chosen table with
// the last remaining one. The low n nibbles encode the remaining table IDs.
static const char *source = R"MSL(
#include <metal_stdlib>
using namespace metal;
struct Stats { uint weight, shift, discountMask; };
kernel void plans(constant Stats *stats [[buffer(0)]],
                  constant uint2 &args [[buffer(1)]],
                  device uint2 *out [[buffer(2)]],
                  uint rank [[thread_position_in_grid]],
                  uint group [[threadgroup_position_in_grid]],
                  uint lane [[thread_index_in_threadgroup]],
                  uint sub [[simdgroup_index_in_threadgroup]],
                  uint sid [[thread_index_in_simdgroup]],
                  uint subCount [[simdgroups_per_threadgroup]]) {
    threadgroup uint2 partial[256];
    uint rows = 1u<<20, cost = 0, used = 0, key = rank;
    ulong pool = 0x9876543210ul;
    for (uint left = args.x; left; --left) {
        uint pos = 4 * (key % left);
        key /= left;
        uint id = uint((pool >> pos) & 15ul);
        ulong last = (pool >> (4*(left-1))) & 15ul;
        pool = (pool & ~(15ul << pos)) | (last << pos);
        Stats s = stats[id];
        cost += rows * (s.weight - ((s.discountMask & used) ? 3 : 0));
        rows >>= s.shift;
        used |= 1u << id;
    }
    if (rank >= args.y) cost = 0xffffffffu;
    uint best = simd_min(cost);
    uint tie = simd_min(cost == best ? rank : 0xffffffffu);
    if (!sid) partial[sub] = uint2(best, tie);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (!lane) {
        uint2 result = partial[0];
        for (uint i=1; i<subCount; ++i) {
            uint2 p = partial[i];
            if (p.x < result.x || (p.x == result.x && p.y < result.y)) result = p;
        }
        out[group] = result;
    }
}
)MSL";

static void check(bool ok, const char *what, NSError *err = nil) {
    if (!ok) {
        fprintf(stderr, "%s %s\n", what, err ? err.localizedDescription.UTF8String : "");
        exit(1);
    }
}

static Best better(Best a, Best b) {
    return a.cost < b.cost || (a.cost == b.cost && a.rank < b.rank) ? a : b;
}

static Best combine(const Best *v, U n) {
    Best result = {UINT32_MAX, UINT32_MAX};
    for (U i=0; i<n; ++i) result = better(result,v[i]);
    return result;
}

__attribute__((noinline)) static Best search(const Stats *stats, U n, U begin, U end) {
    Best best = {UINT32_MAX, UINT32_MAX};
    for (U rank=begin; rank<end; ++rank) {
        uint64_t pool = 0x9876543210ull;
        U rows = INITIAL, cost = 0, used = 0, key = rank;
        for (U left=n; left; --left) {
            U pos = 4*(key%left);
            key /= left;
            U id = (pool >> pos) & 15ull;
            uint64_t last = (pool >> (4*(left-1))) & 15ull;
            pool = (pool & ~(15ull << pos)) | (last << pos);
            Stats s = stats[id];
            cost += rows*(s.weight - ((s.discountMask & used) ? 3 : 0));
            rows >>= s.shift;
            used |= 1u << id;
        }
        best = better(best,{cost,rank});
    }
    return best;
}

// Rows depend only on the set of tables already joined. Reuse each subset.
// Reconstruct a minimizing order and encode its rank for independent replay.
__attribute__((noinline)) static Best subsets(const Stats *stats, U n) {
    U rows[1u<<MAX_DIM], cost[1u<<MAX_DIM], last[1u<<MAX_DIM];
    rows[0] = INITIAL;
    cost[0] = 0;
    U full = (1u<<n)-1;
    for (U mask=1; mask<=full; ++mask) {
        cost[mask] = UINT32_MAX;
        for (U bits=mask; bits; bits &= bits-1) {
            U id = __builtin_ctz(bits);
            U prev = mask ^ (1u << id);
            Stats s = stats[id];
            U v = cost[prev]+rows[prev]*(s.weight - ((s.discountMask & prev) ? 3 : 0));
            if (v < cost[mask]) {
                cost[mask] = v;
                rows[mask] = rows[prev] >> s.shift;
                last[mask] = id;
            }
        }
    }
    U seq[MAX_DIM], pool[MAX_DIM], mask = full, rank = 0, factor = 1;
    for (U j=n; j; --j) {
        seq[j-1] = last[mask];
        mask ^= 1u << last[mask];
        pool[j-1] = j-1;
    }
    for (U j=0; j<n; ++j) {
        U pos = 0;
        while (pool[pos] != seq[j]) ++pos;
        rank += pos*factor;
        factor *= (n-j);
        pool[pos] = pool[n-j-1];
    }
    return {cost[full],rank};
}

int main() {
  @autoreleasepool {
    const Stats data[MAX_DIM] = {
        {17,1,2}, {23,2,4}, {11,0,1}, {19,2,16}, {13,1,32},
        {22,1,8}, {15,2,128}, {9,1,256}, {10,0,512}, {14,1,64}
    };
    const Stats *stats = data;
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    check(device != nil, "Metal unavailable");
    id<MTLCommandQueue> q = [device newCommandQueue];
    NSError *err = nil;
    id<MTLLibrary> lib = [device newLibraryWithSource:@(source) options:nil error:&err];
    check(lib != nil, "shader compilation", err);
    id<MTLComputePipelineState> pipeline = [device newComputePipelineStateWithFunction:
        [lib newFunctionWithName:@"plans"] error:&err];
    check(q && pipeline.maxTotalThreadsPerThreadgroup >= WIDTH, "pipeline", err);
    U workers = (U)NSProcessInfo.processInfo.activeProcessorCount;
    check(workers > 0, "CPU partitions");
    puts("dimensions,candidates,method,sample,wall_ns,device_ns,cost,rank");
    for (U n : {5u,7u,8u,9u,10u}) {
        U candidates = 1;
        for (U j=2; j<=n; ++j) candidates *= j;
        U groups = (candidates+WIDTH-1)/WIDTH;
        vector<Best> scratch(workers);
        Best *parts = scratch.data();
        id<MTLBuffer> out = [device newBufferWithLength:groups*sizeof(Best) options:MTLResourceStorageModeShared];
        check(out != nil, "output allocation");
        Best expected = search(stats,n,0,candidates);
        const char *methods[] = {"cpu","parallel","metal","subsets"};
        for (int s=-2; s<8; ++s) {
            for (int j=0; j<4; ++j) {
              @autoreleasepool {
                int method = (s+j+4)%4;
                Best r;
                long long gpuNs = 0;
                auto start = Clock::now();
                if (method == 0) {
                    r = search(stats,n,0,candidates);
                } else if (method == 1) {
                    dispatch_apply(workers, DISPATCH_APPLY_AUTO, ^(size_t k) {
                        parts[k] = search(stats,n,k*candidates/workers,(k+1)*candidates/workers);
                    });
                    r = combine(parts,workers);
                } else if (method == 2) {
                    id<MTLCommandBuffer> cmd = [q commandBuffer];
                    id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
                    [enc setComputePipelineState:pipeline];
                    [enc setBytes:stats length:n*sizeof(Stats) atIndex:0];
                    U args[] = {n,candidates};
                    [enc setBytes:args length:sizeof(args) atIndex:1];
                    [enc setBuffer:out offset:0 atIndex:2];
                    [enc dispatchThreadgroups:MTLSizeMake(groups,1,1)
                        threadsPerThreadgroup:MTLSizeMake(WIDTH,1,1)];
                    [enc endEncoding];
                    [cmd commit];
                    [cmd waitUntilCompleted];
                    check(cmd.status == MTLCommandBufferStatusCompleted,"GPU error",cmd.error);
                    r = combine((const Best*)out.contents,groups);
                    gpuNs = (long long)((cmd.GPUEndTime-cmd.GPUStartTime)*1e9);
                } else {
                    r = subsets(stats,n);
                }
                auto ns = chrono::duration_cast<chrono::nanoseconds>(Clock::now()-start).count();
                check(r.cost == expected.cost && (method == 3 || r.rank == expected.rank), "wrong plan");
                if (s >= 0) printf("%u,%u,%s,%d,%lld,%lld,%u,%u\n", n,candidates,
                                   methods[method],s,(long long)ns,gpuNs,r.cost,r.rank);
              }
            }
        }
    }
  }
  return 0;
}
