// INTEGER stays a JSON number. BIGINT and NUMERIC are decimal text, never
// rounded through a double. Match PostgreSQL integer AVG's division scale
// using leading base-10000 digits and 16 significant decimal digits.
static Json *decimal_average(int64_t x,uint64_t den) {
    uint64_t u=magnitude(x), a=u, b=den;
    int weight=0;
    while (a>=10000) { a/=10000; ++weight; }
    while (b>=10000) { b/=10000; --weight; }
    if (a<=b) --weight;
    int digits=16-weight*4;
    char buf[96];
    int len=snprintf(buf,sizeof buf,"%s%llu.",x<0 ? "-" : "",(Word)(u/den));
    uint64_t rem=u%den;
    for (int i=0;i<digits;++i) {
        __uint128_t part=(__uint128_t)rem*10;
        buf[len++]=(char)('0'+part/den);
        rem=part%den;
    }
    if (rem>=den-rem) {
        for (int i=len-1;i>=0;--i) {
            if (buf[i]=='.') continue;
            if (buf[i]!='9') { ++buf[i]; break; }
            buf[i]='0';
            if (!i || buf[i-1]=='-') {
                memmove(buf+i+1,buf+i,len-i);
                buf[i]='1';
                ++len;
                break;
            }
        }
    }
    return json_object_new_string_len(buf,len);
}
void sql_label(uint64_t name,uint64_t type) {
    const char *types[]={"INTEGER","BIGINT","NUMERIC","BOOLEAN","INTEGER"};
    column(name ? names[name] : "?column?",types[type]);
}
// Exact number of bytes charged by append_row for a plain array of
// numbers, booleans and nulls. The whole response is still encoded and
// checked once before publication. A text value uses json-c as usual.
static size_t typed_bytes;
#ifdef NX_SQL
// Empty arrays only, owned by this statement until consumed or released.
static Json *range_arrays[31];
static size_t range_count;
#endif
static size_t integer_bytes(int64_t x) {
    uint64_t u=magnitude(x);
    size_t n=1+(x<0);
    while (u>=10000) { n+=4; u/=10000; }
    return n+(u>=10)+(u>=100)+(u>=1000);
}
#ifdef NX_SQL
// Private v5 rows stay typed arrays. Write the complete row to json-c in
// one piece. No identifiers, decimal strings or caller bytes enter this
// serializer. The largest signed value needs 20 bytes including its sign.
static int plain_row(Json *r,struct printbuf *out,int depth,int flags) {
    (void)depth;
    (void)flags;
    char buf[2+128*21];
    size_t n=json_object_array_length(r);
    if (n>128) return -1;
    char *p=buf;
    *p++='[';
    for (size_t i=0;i<n;i++) {
        if (i) *p++=',';
        Json *v=item(r,i);
        if (!v) { memcpy(p,"null",4); p+=4; }
        else if (json_object_is_type(v,json_type_boolean)) {
            if (json_object_get_boolean(v)) { memcpy(p,"true",4); p+=4; }
            else { memcpy(p,"false",5); p+=5; }
        } else {
            if (!json_object_is_type(v,json_type_int)) return -1;
            int64_t x=json_object_get_int64(v);
            char *end=p+integer_bytes(x);
            if (x<0) *p++='-';
            uint64_t u=magnitude(x);
            char *digit=end;
            do { *--digit=(char)('0'+u%10); u/=10; } while (u);
            p=end;
        }
    }
    *p++=']';
    return printbuf_memappend(out,buf,(int)(p-buf))<0 ? -1 : 0;
}
#endif
uint64_t sql_result(uint64_t kind,uint64_t x,uint64_t d) {
    if (!row) {
        size_t count=columns ? json_object_array_length(columns) : 0;
#ifdef NX_SQL
        if (range_count) row=range_arrays[--range_count];
        else
#endif
        row=json_object_new_array_ext(count && count<=128 ? (int)count : 4);
        if (!row) return INTERNAL;
        typed_bytes=2;
    }
    Json *v=NULL;
    if (d) {
        if (kind==1) {
            char buf[24];
            snprintf(buf,sizeof buf,"%lld",(long long)(int64_t)x);
            v=str(buf);
        } else if (kind==2) v=decimal_average((int64_t)x,d);
        else if (kind==3) v=json_object_new_boolean(x!=0);
        else v=json_object_new_int64((int64_t)x);
        if (!v) return INTERNAL;
    }
    if (typed_bytes) {
        // One comma per field, including the trailing byte of append_row.
        if (!v) typed_bytes+=5;
        else if (kind==1 || kind==2) typed_bytes=0;
        else if (kind==3) typed_bytes+=x ? 5 : 6;
        else typed_bytes+=integer_bytes((int64_t)x)+1;
    }
    if (add(row,v)) {
        json_object_put(v);
        return INTERNAL;
    }
    return 0;
}
uint64_t sql_output(uint64_t single) {
    Json *r=row;
    row=NULL;
    // A single typed aggregate row cannot reach the early byte limit.
    // Each field is a number, boolean, null or at most 96 decimal bytes.
    // Include two quotes, a separator and both brackets in the bound.
    // The final response (including column names) is still checked exactly.
    _Static_assert(128*(96+3)+2<MAX_FRAME,"scalar result bound");
    if (single && !result_bytes && !json_object_array_length(rows) &&
        json_object_array_length(r)<=128) return store_row(rows,r);
    if (typed_bytes && json_object_array_length(r)) {
        result_bytes+=typed_bytes;
        if (result_bytes>MAX_FRAME) { json_object_put(r); return LIMIT; }
#ifdef NX_SQL
        if (protocol==5 && !isolated && !preview_deadline && statement==SELECT_K &&
            tx==IDLE && json_object_array_length(r)<=128)
            json_object_set_serializer(r,plain_row,NULL,NULL);
#endif
        return store_row(rows,r);
    }
    return append_row(r);
}
