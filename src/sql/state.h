#include "scanner.h"


typedef struct json_object Json;
#define put json_object_object_add
// Only for the first occurrence of a literal key on a fresh object.
// The value still transfers into the object with the usual ownership.
#define put_new(obj,key,value) json_object_object_add_ex((obj),"" key,(value), \
    JSON_C_OBJECT_ADD_CONSTANT_KEY|JSON_C_OBJECT_ADD_KEY_IS_NEW)
#define get json_object_object_get
#define str json_object_new_string
#define add json_object_array_add
#define item json_object_array_get_idx
enum { MAX_SQL=8192, MAX_FRAME=65536, KEY=32 };
static int role, statement, has_snapshot;
static Json *request, *columns, *row, *rows;

enum { IDLE, ACTIVE, FAILED };
static int tx,tx_protocol;
static uint64_t deadline, preview_deadline;
typedef struct {
    uint64_t ms;
#if defined(NX_SQL) && defined(__APPLE__)
    uint64_t ticks;
#endif
} QueryDeadline;
static QueryDeadline query_deadline;

static uint64_t now_ms(void);
#if defined(NX_SQL) && defined(__APPLE__)
#include <mach/mach_time.h>
// Start and test the local read deadline in the same sleep-inclusive
// timebase. Never export ticks to a writer or compare them with now_ms().
static uint64_t read_cutoff(uint64_t start,uint32_t numer,uint32_t denom,uint64_t ms) {
    if (!numer || !denom || !start) return 0;
    __uint128_t scale=(__uint128_t)denom*1000000;
    __uint128_t first=(__uint128_t)start*numer/scale;
    // Expire on the first tick in the target millisecond.
    __uint128_t limit=((first+ms)*scale+numer-1)/numer;
    return limit>UINT64_MAX ? 0 : (uint64_t)limit;
}
#endif
static QueryDeadline start_query_deadline(int local_read) {
    const uint64_t ms=300000;
#if defined(NX_SQL) && defined(__APPLE__)
    if (local_read) {
        mach_timebase_info_data_t base;
        if (mach_timebase_info(&base)==KERN_SUCCESS) {
            uint64_t t=read_cutoff(mach_continuous_time(),base.numer,base.denom,ms);
            if (t) return (QueryDeadline){.ticks=t};
        }
    }
#else
    (void)local_read;
#endif
    return (QueryDeadline){.ms=now_ms()+ms};
}
#if defined(NX_SQL) && defined(__APPLE__)
static inline int tick_limit_reached(void) {
    return mach_continuous_time()>=query_deadline.ticks;
}
#endif
static int expired(void) {
    if (preview_deadline && now_ms()>=preview_deadline) return 1;
    if (tx==ACTIVE) return now_ms()>=deadline;
#if defined(NX_SQL) && defined(__APPLE__)
    if (query_deadline.ticks) return tick_limit_reached();
#endif
    return query_deadline.ms && now_ms()>=query_deadline.ms;
}
static const char *string_field(Json *obj, const char *key) {
    Json *v=get(obj,key);
    if (!json_object_is_type(v,json_type_string)) return NULL;
    const char *s=json_object_get_string(v);
    return strlen(s)==(size_t)json_object_get_string_len(v) ? s : NULL;
}

// Transfer the ID reference into this response.
static Json *response_value(Json *id,const char *code) {
    Json *r=json_object_new_object();
    put_new(r,"v",json_object_new_int(protocol));
    if (id) put_new(r,"id",id);
    put_new(r,"ok",json_object_new_boolean(!code));
    if (code) {
        Json *e=json_object_new_object();
        put(e,"code",str(code));
        put(e,"retryable",json_object_new_boolean(!strcmp(code,"TRANSPORT_ERROR")));
        put(r,"error",e);
    }
    return r;
}
static Json *response(const char *id,const char *code) {
    return response_value(id ? str(id) : NULL,code);
}
