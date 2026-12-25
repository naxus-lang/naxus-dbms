#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <dispatch/dispatch.h>
#include <algorithm>
#include <arm_neon.h>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

using namespace std;
using Clock = chrono::steady_clock;
using U = uint32_t;
struct Result { uint64_t count, sum; };
struct Partial { U count, sum; };
constexpr U SEED = 8192, WIDTH = 256, ITEMS = 8, BLOCK = WIDTH * ITEMS;

// At most 2048 values below 1,000,000 per group. Partial sums fit in uint32.
// Each group returns a pair. The host combines all pairs using uint64.
static const char *kernelSource = R"MSL(
#include <metal_stdlib>
using namespace metal;
constant uint mode [[function_constant(0)]];
kernel void aggregate(device const uint *amount [[buffer(0)]],
                      device const uint *category [[buffer(1)]],
                      device uint2 *out [[buffer(2)]],
                      constant uint &n [[buffer(3)]],
                      uint group [[threadgroup_position_in_grid]],
                      uint lane [[thread_index_in_threadgroup]],
                      uint sub [[simdgroup_index_in_threadgroup]],
                      uint sid [[thread_index_in_simdgroup]],
                      uint subCount [[simdgroups_per_threadgroup]]) {
    threadgroup uint2 partial[256];
    uint2 pair = uint2(0);
    for (uint k = 0; k < 2; ++k) {
        uint id = group * 2048 + lane * 4 + k * 1024;
        if (id + 3 < n) {
            uint4 v = ((device const uint4 *)amount)[id/4];
            uint4 matches = uint4(1);
            if (mode) {
                uint4 c = ((device const uint4 *)category)[id/4];
                matches = select(uint4(0), uint4(1), mode == 1 ? c == 7 : c < mode);
                v *= matches;
            }
            pair += uint2(matches.x + matches.y + matches.z + matches.w, v.x + v.y + v.z + v.w);
        } else {
            for (uint t = id; t < min(id + 4, n); ++t)
                if (!mode || (mode == 1 ? category[t] == 7 : category[t] < mode))
                    pair += uint2(1, amount[t]);
        }
    }
    uint2 combined = simd_sum(pair);
    if (sid == 0) partial[sub] = combined;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (lane == 0) {
        uint2 total = uint2(0);
        for (uint j = 0; j < subCount; ++j) total += partial[j];
        out[group] = total;
    }
}
)MSL";

static void require(bool ok, const char *why, NSError *err = nil) {
    if (!ok) {
        fprintf(stderr, "%s %s\n", why, err ? err.localizedDescription.UTF8String : "");
        exit(1);
    }
}

__attribute__((noinline)) static Result scan(const U *a, const U *c, U n, U limit) {
    uint64_t count = 0, sum = 0;
    if (limit) {
        // Use the same bounded partial sums as the GPU, then widen on the host.
        for (U lo = 0; lo < n; lo += BLOCK) {
            U end = min(n, lo + BLOCK);
            uint32x4_t hits = vdupq_n_u32(0), values = vdupq_n_u32(0);
            U i = lo;
            for (; i + 3 < end; i += 4) {
                auto group = vld1q_u32(c+i);
                auto mask = limit == 1 ? vceqq_u32(group, vdupq_n_u32(7))
                                       : vcltq_u32(group, vdupq_n_u32(limit));
                hits = vsubq_u32(hits, mask);
                values = vaddq_u32(values, vandq_u32(mask, vld1q_u32(a+i)));
            }
            count += vaddvq_u32(hits);
            sum += vaddvq_u32(values);
            for (; i < end; ++i) {
                bool hit = limit == 1 ? c[i] == 7 : c[i] < limit;
                count += hit;
                sum += hit ? a[i] : 0;
            }
        }
    } else {
        for (U i = 0; i < n; ++i) sum += a[i];
        count = n;
    }
    return {count, sum};
}

template<class T> static Result reducePairs(const T *pairs, U count) {
    Result r = {};
    for (U i = 0; i < count; ++i) {
        r.count += pairs[i].count;
        r.sum += pairs[i].sum;
    }
    return r;
}

int main(int argc, char **argv) {
  @autoreleasepool {
    require(argc == 2, "expected a column fixture");
    U seed[2][SEED];
    FILE *file = fopen(argv[1], "rb");
    require(file && fread(seed, 1, sizeof(seed), file) == sizeof(seed), "short input");
    fclose(file);
    for (U x : seed[1]) require(x < 1000000, "amount outside fixture bounds");
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    require(device != nil, "Metal device unavailable");
    id<MTLCommandQueue> q = [device newCommandQueue];
    NSError *err = nil;
    id<MTLLibrary> lib = [device newLibraryWithSource:@(kernelSource) options:nil error:&err];
    require(lib != nil, "Metal compile failed", err);
    id<MTLComputePipelineState> pipelines[65] = {};
    for (U limit : {0u, 1u, 32u, 64u}) {
        MTLFunctionConstantValues *constants = [MTLFunctionConstantValues new];
        [constants setConstantValue:&limit type:MTLDataTypeUInt atIndex:0];
        id<MTLFunction> fn = [lib newFunctionWithName:@"aggregate" constantValues:constants error:&err];
        require(fn != nil, "specialization failed", err);
        pipelines[limit] = [device newComputePipelineStateWithFunction:fn error:&err];
        require(q && pipelines[limit].maxTotalThreadsPerThreadgroup >= WIDTH, "pipeline unavailable", err);
    }
    U workers = (U)NSProcessInfo.processInfo.activeProcessorCount;
    require(workers > 0, "no active processors");
    fprintf(stderr, "%s unified=%d CPU partitions=%u\n", device.name.UTF8String,
            device.hasUnifiedMemory, workers);
    puts("rows,task,method,sample,wall_ns,device_ns,count,sum,copy_B");
    // Limits 1, 32, 64 select
    // category 7, the lower half, or all valid categories. Zero omits the filter.
    for (U n : {1u, 8192u, 524288u, 4194307u, 8388608u, 16777216u}) {
      @autoreleasepool {
        size_t bytes = n * sizeof(U);
        U groups = (n + BLOCK - 1) / BLOCK;
        vector<U> amount(n), category(n);
        for (U i = 0; i < n; ++i) {
            amount[i] = seed[1][i % SEED];
            category[i] = seed[0][i % SEED];
        }
        const U *a = amount.data(), *c = category.data();
        id<MTLBuffer> values = [device newBufferWithBytes:a length:bytes options:MTLResourceStorageModeShared];
        id<MTLBuffer> cats = [device newBufferWithBytes:c length:bytes options:MTLResourceStorageModeShared];
        id<MTLBuffer> out = [device newBufferWithLength:groups*sizeof(Partial) options:MTLResourceStorageModeShared];
        require(values && cats && out, "Metal buffer allocation failed");
        vector<Result> scratch(workers);
        Result *parts = scratch.data();
        const char *methods[] = {"cpu","parallel","shared","copy"};
        for (U limit : {0u, 1u, 32u, 64u}) {
            Result expected = scan(a, c, n, limit);
            for (int s = -4; s < 16; ++s) {
                for (int j = 0; j < 4; ++j) {
                  @autoreleasepool {
                    int method = (s+j+4)%4;
                    Result r;
                    long long deviceNs = 0;
                    size_t copied = 0;
                    auto start = Clock::now();
                    if (method == 0) {
                        r = scan(a, c, n, limit);
                    } else if (method == 1) {
                        dispatch_apply(workers, DISPATCH_APPLY_AUTO, ^(size_t k) {
                            U lo = k*n/workers, hi = (k+1)*n/workers;
                            parts[k] = scan(a+lo, c+lo, hi-lo, limit);
                        });
                        r = reducePairs(parts, workers);
                    } else {
                        if (method == 3) {
                            memcpy(values.contents, a, bytes);
                            if (limit) memcpy(cats.contents, c, bytes);
                            copied = bytes * (1+(limit != 0));
                        }
                        id<MTLCommandBuffer> cmd = [q commandBuffer];
                        id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
                        [enc setComputePipelineState:pipelines[limit]];
                        [enc setBuffer:values offset:0 atIndex:0];
                        [enc setBuffer:cats offset:0 atIndex:1];
                        [enc setBuffer:out offset:0 atIndex:2];
                        [enc setBytes:&n length:sizeof(n) atIndex:3];
                        [enc dispatchThreadgroups:MTLSizeMake(groups,1,1)
                            threadsPerThreadgroup:MTLSizeMake(WIDTH,1,1)];
                        [enc endEncoding];
                        [cmd commit];
                        [cmd waitUntilCompleted];
                        require(cmd.status == MTLCommandBufferStatusCompleted, "GPU command failed", cmd.error);
                        r = reducePairs((const Partial*)out.contents, groups);
                        deviceNs = (long long)((cmd.GPUEndTime-cmd.GPUStartTime)*1e9);
                    }
                    auto ns = chrono::duration_cast<chrono::nanoseconds>(Clock::now()-start).count();
                    require(r.sum == expected.sum && r.count == expected.count, "result mismatch");
                    if (s >= 0) printf("%u,%s,%s,%d,%lld,%lld,%llu,%llu,%zu\n",
                        n, limit == 0 ? "sum" : limit == 1 ? "filter_sum" : limit == 32 ? "half" : "all", methods[method], s, (long long)ns,
                        deviceNs, r.count, r.sum, copied);
                  }
                }
            }
        }
      }
    }
  }
  return 0;
}
