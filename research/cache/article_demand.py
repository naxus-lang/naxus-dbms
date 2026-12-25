"""No full-domain warmup. Compare the previous lazy worker with demand fills."""
from research.cache.article_read import optimize


def cluster_load(root,edit):
    edit("src/platform/common/io.c","void bk_replay(void) {",'''#include "research/cache/cluster-load.h"
void bk_replay(void) {
    finish_published();''')
    edit("src/platform/common/io.c","    if (wal_enabled) return wal_stage(data,reserve,together);",'''    if (!wal_enabled && !appending && article_index && s==36 && data[0]==1)
        return stage_published(data,reserve);
    if (wal_enabled) return wal_stage(data,reserve,together);''')
    edit("src/engine/index/index.h","    article_seal(h+3,ptr(h+3,0,bytes),bytes,h,n);",
         """    if (!h && published_size) resolve_published(ptr(3,0,bytes),n);
    article_seal(h+3,ptr(h+3,0,bytes),bytes,h,n);""")


def demand(root,edit):
    optimize(root,edit)
    cache = "research/cache/public-cache.h"
    output = "examples/articles/output.h"
    worker = "research/cache/read-workers.h"
    edit(cache,'#include "read-workers.h"','#include "demand.h"\n#include "read-workers.h"')
    edit(worker,"if (!visible) goto miss;","if (!visible || !covered(lo,hi)) goto miss;")
    edit(worker,"            public_change(v->id,v->bytes?v->data:NULL,v->bytes);",
         "            if (covered(v->id,v->id)) public_change(v->id,v->bytes?v->data:NULL,v->bytes);")
    edit(cache,"if (cache_state==COLD && lo==1 && hi==2147483647 && !score)",
         "if (cache_state==COLD && !score)")
    edit(cache,"""        cache_state = FILLING;
        return 0;
    }
    if (cache_state!=COMPLETE) return 0;""","""        cache_state = COMPLETE;
    }
    if (cache_state!=COMPLETE) return 0;
    if (!covered(lo,hi)) {
        if (!score) { fill_lo = lo; fill_hi = hi; }
        return 0;
    }""")
    edit(output,"    if (cache_state==FILLING) public_change(id,ptr(36,0,n),n);","""    if (fill_lo) {
        pthread_mutex_lock(&publication);
        public_change(id,ptr(36,0,n),n);
        if (cache_state==BYPASS) visible = 0;
        pthread_mutex_unlock(&publication);
    }""")
    edit(output,"    if (cache_state==FILLING) { cache_state=COMPLETE; publish_public(); }",
         """    if (fill_lo) {
        pthread_mutex_lock(&publication);
        if (cache_state==COMPLETE) add_range(fill_lo,fill_hi);
        published_sequence = seq;
        visible = cache_state==COMPLETE;
        fill_lo = 0;
        pthread_mutex_unlock(&publication);
    }""")


def prefix(root,edit):
    # Called after demand(). Reuse a known leading interval even when
    # the query extends beyond it. Append the suffix to the same score FIFOs.
    cache = "research/cache/public-cache.h"
    edit(cache,"U bk_public_range(void) {","""static U prefix_rows;
U bk_prefix_rows(void) { return prefix_rows; }
U bk_public_range(void) {
    prefix_rows = 0;""")
    edit(cache,"""    if (!covered(lo,hi)) {
        if (!score) { fill_lo = lo; fill_hi = hi; }
        return 0;
    }""","""    U end = hi;
    if (!covered(lo,hi)) {
        U i = first_range(lo);
        if (i==covered_count || ranges[i].lo>lo) {
            if (!score) { fill_lo = lo; fill_hi = hi; }
            return 0;
        }
        end = ranges[i].hi;
    }""")
    edit(cache,"if (v->id>hi) break;","if (v->id>end) break;")
    edit(cache,"    return result;","""    if (end<hi) {
        prefix_rows = result-1;
        // The framed input belongs to this query. Only the tree walk
        // still needs a lower bound. The original upper bound is unchanged.
        pack(ptr(0,6,4),4,end+1);
        if (!score) { fill_lo = end+1; fill_hi = hi; }
        return 0;
    }
    return result;""")
    edit("src/engine/index/io.nx",'extern "C" function bk_public_range',
         'extern "C" function bk_prefix_rows(): u64;\nextern "C" function bk_public_range')
    edit("src/engine/select/tree-reader.nx","import { bk_public_range }","import { bk_public_range, bk_prefix_rows }")
    edit("src/engine/select/tree-reader.nx","          stats[3] = 1;","          stats[2] = int(bk_prefix_rows());\n          stats[3] = 1;")
