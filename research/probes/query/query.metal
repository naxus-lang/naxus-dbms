#include <metal_stdlib>
using namespace metal;

struct Query {
    uint n, rows, permutations, edges[10], shift[10], weight[10];
};

kernel void search(constant Query &q [[buffer(0)]],
                   device uint2 *out [[buffer(1)]],
                   uint rank [[thread_position_in_grid]],
                   uint lane [[thread_index_in_simdgroup]],
                   uint group [[threadgroup_position_in_grid]],
                   uint sub [[simdgroup_index_in_threadgroup]],
                   uint groups [[simdgroups_per_threadgroup]]) {
    uint key=rank, mask=1u<<q.n, rows=q.rows, cost=0;
    ulong pool=0x9876543210ul;
    for (uint left=q.n; left; --left) {
        uint pos=4*(key%left), i=(pool>>pos)&15ul;
        if (!(mask&q.edges[i])) { cost=0xffffffffu; break; }
        pool=(pool&~(15ul<<pos)) | (((pool>>(4*(left-1)))&15ul)<<pos);
        key/=left;
        cost+=rows*q.weight[i];
        rows>>=q.shift[i];
        mask|=1u<<i;
    }
    if (rank>=q.permutations) cost=0xffffffffu;
    uint best=simd_min(cost);
    uint tie=simd_min(cost==best ? rank : 0xffffffffu);
    if (!lane) out[group*groups+sub]=uint2(best,tie);
}

struct Task { uint op, rows, n, order[10]; };
kernel void executePlan(constant Task &t [[buffer(0)]],
                        device const uint *input [[buffer(1)]],
                        device uint *out [[buffer(2)]],
                        uint row [[thread_position_in_grid]],
                        uint lane [[thread_index_in_simdgroup]],
                        uint group [[threadgroup_position_in_grid]],
                        uint sub [[simdgroup_index_in_threadgroup]],
                        uint groups [[simdgroups_per_threadgroup]]) {
    uint value=row<t.rows ? input[row] : 0;
    if (t.op==2) {
        uint total=simd_sum((value&3)==1 ? value : 0u);
        if (!lane) out[group*groups+sub]=total;
        return;
    }
    if (row>=t.rows) return;
    if (t.op==1 && (value&3)!=1) value=0;
    uint key=value&65535;
    for (uint j=0; j<t.n; ++j) {
        uint payload=input[t.rows+t.order[j]*65536+key];
        if (!payload) { value=0; break; }
        value+=payload;
    }
    out[row]=value;
}
