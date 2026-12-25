#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

// Trusted synthetic inputs only. The index contains a key, page and slot.
// Decode row fields bytewise since variable-length records can be unaligned.
static const char *source = R"MSL(
#include <metal_stdlib>
using namespace metal;
uint read32(device const uchar *p) {
    return uint(p[0]) | (uint(p[1])<<8) | (uint(p[2])<<16) | (uint(p[3])<<24);
}
kernel void scan(device const uint *idx [[buffer(0)]],
                 device const uchar *data [[buffer(1)]],
                 constant uint4 &cfg [[buffer(2)]],
                 device uint4 *out [[buffer(3)]],
                 uint i [[thread_position_in_grid]]) {
    out[i] = uint4(0);
    uint page = idx[3*i+1];
    if (page == 0xffffffffu) return;
    uint size = cfg.x, mode = cfg.y, n = cfg.z;
    uint offset = i * 16, stride = 4;
    if (mode == 0) {
        uint slot = idx[3*i+2];
        if (page >= cfg.w/size || slot >= (size-8)/4) return;
        uint loc = page*size + 8 + 4*slot;
        uint p = uint(data[loc]) | (uint(data[loc+1])<<8);
        if (p+20 > size || read32(data+page*size+p) != i) return;
        offset = page*size+p+4;
    } else if (mode == 2) {
        offset = i * 4;
        stride = 4*n;
    }
    uint group = read32(data+offset);
    uint amount = read32(data+offset+stride);
    uint counter = read32(data+offset+2*stride);
    out[i] = uint4(1, amount, counter, group == 7 ? amount : 0);
}
)MSL";

static void check(bool ok, const char *why) {
    if (!ok) { fprintf(stderr,"%s\n",why); exit(1); }
}

int main() {
  @autoreleasepool {
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    check(device != nil, "Metal unavailable");
    id<MTLCommandQueue> q = [device newCommandQueue];
    NSError *err = nil;
    id<MTLLibrary> lib = [device newLibraryWithSource:@(source) options:nil error:&err];
    if (!lib) { NSLog(@"%@",err); return 1; }
    id<MTLComputePipelineState> pipeline = [device newComputePipelineStateWithFunction:
        [lib newFunctionWithName:@"scan"] error:&err];
    check(q && pipeline.maxTotalThreadsPerThreadgroup >= 256, "pipeline");
    for (int test=0; test<36; ++test) {
      @autoreleasepool {
        uint32_t cfg[4];
        uint64_t expected[4], totals[4] = {};
        check(fread(cfg,sizeof(cfg),1,stdin)==1 && fread(expected,sizeof(expected),1,stdin)==1,"header");
        uint32_t n = cfg[2], len = cfg[3];
        check(n==8192 && cfg[1]<=2 && (cfg[0]==4096 || cfg[0]==8192 || cfg[0]==16384)
              && len>=n*16 && len<=64*1024*1024,"fixture dimensions");
        id<MTLBuffer> index = [device newBufferWithLength:n*12 options:MTLResourceStorageModeShared];
        id<MTLBuffer> data = [device newBufferWithLength:len options:MTLResourceStorageModeShared];
        id<MTLBuffer> out = [device newBufferWithLength:n*16 options:MTLResourceStorageModeShared];
        check(index && data && out, "allocation");
        check(fread(index.contents,n*12,1,stdin)==1 && fread(data.contents,len,1,stdin)==1,"fixture");
        id<MTLCommandBuffer> cmd = [q commandBuffer];
        id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
        [enc setComputePipelineState:pipeline];
        [enc setBuffer:index offset:0 atIndex:0];
        [enc setBuffer:data offset:0 atIndex:1];
        [enc setBytes:cfg length:sizeof(cfg) atIndex:2];
        [enc setBuffer:out offset:0 atIndex:3];
        [enc dispatchThreadgroups:MTLSizeMake(n/256,1,1) threadsPerThreadgroup:MTLSizeMake(256,1,1)];
        [enc endEncoding];
        [cmd commit];
        [cmd waitUntilCompleted];
        check(cmd.status==MTLCommandBufferStatusCompleted,"GPU operation");
        auto results = (const uint32_t*)out.contents;
        for (uint32_t i=0; i<n; ++i)
            for (int k=0; k<4; ++k) totals[k] += results[4*i+k];
        for (int k=0; k<4; ++k) check(totals[k]==expected[k],"aggregate mismatch");
      }
    }
    check(fgetc(stdin)==EOF && !ferror(stdin),"trailing bytes");
    puts("OK 36 Metal page scans, 144 aggregate checks");
  }
  return 0;
}
