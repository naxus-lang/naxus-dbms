// Single-use hint for an authenticated worker's most recent successful
// scan. Never keep a plan, a result, a row or the request id.
enum { RANGE_NONE, RANGE_PROPOSED, RANGE_READY, RANGE_SENT };
// Offsets for the current statement and the last successful request are
// separate until the actual COPY request has been accepted.
static size_t range_lo_at,range_hi_at;
static int uncached_input;
enum { PRIMARY_FRAME=5+VIEW_POINT, CHAIN_FRAME=5+VIEW_CHAIN_BYTES, INDEX_FRAME=5+VIEW_FOLLOW_BYTES,
       LOW_DIGITS=5+25+5, HIGH_DIGITS=LOW_DIGITS+9+4,
       INDEX_LOW=5+25+6, INDEX_HIGH=INDEX_LOW+14+4 };
typedef struct { size_t lo,lo_end,hi,hi_end; } RangeDigits;
static struct {
    int phase, access;
    Word token, seq;
    pid_t worker;
    Json *text;
    RangeDigits digits;
    size_t length;
    unsigned char frame[INDEX_FRAME];
} ahead;

// Only the equality value may move. In particular, the index ID,
// NULL flag and both primary-key suffixes belong to the planned range.
static int index_equality(const unsigned char *buf,size_t length) {
    return length==INDEX_FRAME && buf[0]==VIEW_FOLLOW &&
        buf[5+VIEW_INTERVAL]==0x20 && number(buf+6+VIEW_INTERVAL,4) &&
        number(buf+5+21,4)==14 && number(buf+5+25+14,4)==14 &&
        buf[INDEX_LOW-6]==0x30 && !buf[INDEX_LOW-1] &&
        !memcmp(buf+INDEX_LOW-6,buf+INDEX_HIGH-6,10) &&
        number(buf+INDEX_LOW+4,4)==0 && number(buf+INDEX_HIGH+4,4)==UINT32_MAX;
}
// A join may begin with a point but needs the pin through its probe.
// A catalog lookup can also have nine-byte keys. Never hint that frame.
static int outer_point(const unsigned char *buf,size_t length) {
    return ((length==PRIMARY_FRAME && buf[0]==VIEW_RANGE) ||
            (length==CHAIN_FRAME && buf[0]==VIEW_CHAIN &&
             buf[PRIMARY_FRAME]==0x20 && number(buf+PRIMARY_FRAME+1,4))) &&
        number(buf+5+21,4)==9 && number(buf+5+25+9,4)==9 &&
        buf[LOW_DIGITS-5]==0x20 && number(buf+LOW_DIGITS-4,4) &&
        !memcmp(buf+LOW_DIGITS-5,buf+HIGH_DIGITS-5,9);
}
static int joining_point(void) {
    return ahead.phase==RANGE_PROPOSED &&
        ((ahead.length==PRIMARY_FRAME && ahead.frame[0]==VIEW_RANGE) ||
         (ahead.length==CHAIN_FRAME && ahead.frame[0]==VIEW_CHAIN));
}
static unsigned low_digits(void) { return ahead.length==INDEX_FRAME ? INDEX_LOW : LOW_DIGITS; }
static unsigned high_digits(void) { return ahead.length==INDEX_FRAME ? INDEX_HIGH : HIGH_DIGITS; }

// Share only a byte-identical string. The new object owns a reference
// even if the hint is later discarded during validation or rebinding.
static Json *matching_sql(const unsigned char *text,size_t n) {
    if (ahead.phase!=RANGE_READY || (size_t)json_object_get_string_len(ahead.text)!=n ||
        memcmp(json_object_get_string(ahead.text),text,n)) return NULL;
    return json_object_get(ahead.text);
}

static void forget_range(void) {
    json_object_put(ahead.text);
    ahead.text=NULL;
    ahead.digits=(RangeDigits){0};
    ahead.phase=RANGE_NONE;
}
static int same_reader(void) {
    return reusable_view && !writer_view && !isolated && !preview_deadline &&
        tx==IDLE && protocol==5 && statement==SELECT_K && role>=1 &&
        engine==ahead.worker && role==ahead.access && db_token==ahead.token &&
        base_seq==ahead.seq;
}
// An explicit writer already owns a validated pin. Never send an edit,
// just the previously bound point read, within this one transaction.
static int pinned_update(void) {
    return tx==ACTIVE && protocol==5 && statement==UPDATE_K && role>=2 &&
        writer_view && !parked_view && !isolated && !preview_deadline &&
        view_state==VIEW_DIRECT && writer_input>=0 && staged==visible &&
        (!visible || changes[edits[0].at]>=0x20);
}
static int same_writer(void) {
    return pinned_update() && ahead.length==PRIMARY_FRAME && ahead.frame[0]==4 &&
        engine==ahead.worker && role==ahead.access && db_token==ahead.token && base_seq==ahead.seq;
}
// A parked writer has released its pin. Only its last confirmed
// successor can name the next view. This does not prove freshness:
// the child still takes a new pin and may reject the entire binding.
static int auto_update(void) {
    return writer_view && !reusable_view && !isolated && !preview_deadline &&
        protocol==5 && tx==IDLE && statement==UPDATE_K && role>=2 && writer_input>=0;
}
static int same_update(void) {
    return auto_update() && ahead.length==PRIMARY_FRAME && ahead.frame[0]==VIEW_EDIT_RANGE &&
        ahead.digits.lo && engine==ahead.worker && role==ahead.access && db_token==ahead.token &&
        number(version,8)==db_token && number(version+8,8)==ahead.seq;
}
static int resume_update(void) {
    return parked_view && next_batch_event==VIEW_EDIT && view_state==VIEW_DIRECT &&
        !has_snapshot && !uncached_input && !staged && same_update();
}
// The planner selects one or two tokens. Examine only those spans with
// the normal lexer. Do not advance the statement scanner or use its value.
static int range_number(const char *sql,size_t n,size_t at,size_t *end,Word *biased) {
    if (at>=n || sql[at]<'0' || sql[at]>'9') return 0;
    struct scanner token={.s=sql,.at=at};
    if (lex(&token)!=NUMBER || token.start!=at || token.value>INT32_MAX) return 0;
    *end=token.at;
    *biased=token.value+2147483648ULL;
    return *end<=n;
}
static void mark_range_digits(void) {
    if (!range_lo_at) return;
    const char *sql=json_object_get_string(ahead.text);
    size_t n=json_object_get_string_len(ahead.text);
    Word low,high;
    RangeDigits d={.lo=range_lo_at,.hi=range_hi_at};
    if (!range_number(sql,n,d.lo,&d.lo_end,&low)) return;
    if (ahead.frame[0]!=VIEW_LAST_RANGE) {
        if (d.lo!=d.hi) return;
        high=low;
        d.hi_end=d.lo_end;
    } else if (d.lo_end>=d.hi || !range_number(sql,n,d.hi,&d.hi_end,&high)) return;
    if (low==number(ahead.frame+low_digits(),4) && high==number(ahead.frame+high_digits(),4))
        ahead.digits=d;
}
// Only decimal digits may differ. The rest includes every byte of the
// predicate, projection, names and comments. Keep the new text together
// with its updated offsets, including when the two numbers change width.
static int retarget_range(const char *sql,const char *previous) {
    RangeDigits d=ahead.digits;
    if (!d.lo || !request) return 0;
    Json *text=get(request,"sql");
    if (!json_object_is_type(text,json_type_string) || sql!=json_object_get_string(text)) return 0;
    size_t n=json_object_get_string_len(text),last=json_object_get_string_len(ahead.text);
    Word low,high;
    if (n<=d.lo || memcmp(sql,previous,d.lo) ||
        !range_number(sql,n,d.lo,&d.lo_end,&low)) return 0;
    if (ahead.frame[0]!=VIEW_LAST_RANGE) {
        high=low;
        d.hi_end=d.lo_end;
    } else {
        size_t gap=d.hi-ahead.digits.lo_end;
        if (gap>n-d.lo_end || memcmp(sql+d.lo_end,previous+ahead.digits.lo_end,gap)) return 0;
        d.hi=d.lo_end+gap;
        if (!range_number(sql,n,d.hi,&d.hi_end,&high) || low>high) return 0;
    }
    if (n-d.hi_end!=last-ahead.digits.hi_end ||
        memcmp(sql+d.hi_end,previous+ahead.digits.hi_end,n-d.hi_end)) return 0;
    encode(ahead.frame+low_digits(),4,low);
    encode(ahead.frame+high_digits(),4,high);
    json_object_put(ahead.text);
    ahead.text=json_object_get(text);
    ahead.digits=d;
    return 1;
}
// A single primary key replaces both identical bounds on the writer's
// private pipe only. Keep the full request for the plan comparison.
static int send_writer_point(const unsigned char *frame) {
    unsigned char point[10]={VIEW_WRITER_POINT};
    memcpy(point+1,frame+LOW_DIGITS-5,9);
    return transfer(writer_input,point,sizeof point,1);
}

// Called only after a complete v5 request and its deadline have been
// established. Parked views must validate and pin again. An explicit
// transaction keeps the pin it acquired at BEGIN.
// plain_execute already compared every byte for a potential match.
// In that case a distinct pointer implies different SQL text.
static void start_read_ahead(const char *sql,int compared) {
    if (ahead.phase!=RANGE_READY) return;
    const char *previous=json_object_get_string(ahead.text);
    int writer=same_writer();
    int resume=resume_update();
    if (!sql || (!writer && !resume && (!same_reader() || !parked_view || reader_input<0)) ||
        view_state!=VIEW_DIRECT || has_snapshot || link_fd<0 || range_at!=range_end ||
        (sql!=previous && (compared || strcmp(sql,previous)) && !retarget_range(sql,previous)) || expired()) {
        forget_range();
        return;
    }
    ahead.phase=RANGE_SENT;
    if (writer) offer_point();
    if (!((writer || resume) ? send_writer_point(ahead.frame) : transfer(reader_input,ahead.frame,ahead.length,1))) view_state=VIEW_BROKEN;
#ifdef NX_FAULTS
    const char *trace=getenv("NX_SQL_AHEAD_TRACE");
    if (trace && ahead.digits.lo && view_state!=VIEW_BROKEN) {
        FILE *f=fopen(trace,"a");
        if (!f || fprintf(f,"%llu %llu\n",number(ahead.frame+low_digits(),4),
                          number(ahead.frame+high_digits(),4))<0 || fclose(f)) _exit(7);
    }
#endif
}
// The actual first uncached frame must agree in every byte, including
// the event, both key bounds and the full COPY framing. Never send twice.
static int submit_range(const unsigned char *buf,size_t length,int combined) {
    if (ahead.phase==RANGE_SENT) {
        int valid=combined ? same_reader() : same_writer();
        if (combined && writer_view)
            valid=!parked_view && !next_batch_event && view_state==VIEW_BROKEN && !has_snapshot &&
                !uncached_input && !staged && same_update() &&
                range_lo_at==ahead.digits.lo && range_hi_at==range_lo_at;
        if (!valid || length!=ahead.length ||
            memcmp(buf,ahead.frame,length)) return 0;
        ahead.phase=RANGE_PROPOSED;
        uncached_input=1;
        return 1;
    }
    int resumed=combined && writer_view && writer_input>=0 && buf[0]==VIEW_EDIT_RANGE;
    int point=(resumed || (!combined && buf[0]==4 && pinned_update())) && length==PRIMARY_FRAME &&
        number(buf+5+21,4)==9 && number(buf+5+34,4)==9 &&
        buf[LOW_DIGITS-5]==0x20 && number(buf+LOW_DIGITS-4,4) &&
        !memcmp(buf+LOW_DIGITS-5,buf+HIGH_DIGITS-5,9);
    // With no early request the bound equality can use the same
    // reply slot. Never speculate on a key that has not been planned.
    if (point && !resumed && !uncached_input && range_lo_at && request &&
        json_object_is_type(get(request,"sql"),json_type_string)) offer_point();
    if (!(point ? send_writer_point(buf) : transfer(view_request_fd(),(void *)buf,length,1))) return 0;
    int primary=(length==PRIMARY_FRAME &&
        (buf[0]==VIEW_LAST_RANGE || (range_lo_at && buf[0]==VIEW_LAST_POINT))) ||
        (range_lo_at && outer_point(buf,length));
    int reader=combined && (primary || (range_lo_at && index_equality(buf,length))) &&
        role>=1 && reader_input>=0 && !preview_deadline;
    // Every preceding catalog lookup must have been a complete hit. A
    // constraint lookup later in this statement cannot replace the hint.
    int writer=point && !uncached_input && range_lo_at && (!resumed || auto_update());
    uncached_input=1;
    if ((reader || writer) && request) {
        Json *sql=get(request,"sql");
        if (json_object_is_type(sql,json_type_string)) {
            forget_range();
            ahead.phase=RANGE_PROPOSED;
            ahead.text=json_object_get(sql);
            ahead.worker=engine;
            ahead.access=role;
            ahead.token=db_token;
            ahead.seq=resumed ? number(version+8,8) : base_seq;
            ahead.length=length;
            memcpy(ahead.frame,buf,length);
            mark_range_digits();
        }
    }
    return 1;
}
static void complete_read_ahead(int ok) {
    if (ahead.phase==RANGE_PROPOSED && ok && view_state==VIEW_DIRECT && range_at==range_end &&
        ((same_reader() && parked_view && has_snapshot) || (same_writer() && ahead.digits.lo))) {
        ahead.phase=RANGE_READY;
    } else if (ahead.phase==RANGE_PROPOSED && ok && view_state==VIEW_DIRECT &&
               range_at==range_end && parked_view && next_batch_event==VIEW_EDIT &&
               auto_update() && ahead.frame[0]==VIEW_EDIT_RANGE && ahead.digits.lo &&
               has_snapshot && ahead.seq==base_seq && ahead.token==db_token &&
               number(version,8)==db_token && number(version+8,8)==base_seq+1) {
        ahead.seq=number(version+8,8);
        ahead.phase=RANGE_READY;
    } else if (ahead.phase!=RANGE_NONE) forget_range();
}
