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
void sql_result(uint64_t kind,uint64_t x,uint64_t d) {
    if (!row) row=json_object_new_array();
    Json *v=NULL;
    if (d) {
        if (kind==1) {
            char buf[24];
            snprintf(buf,sizeof buf,"%lld",(long long)(int64_t)x);
            v=str(buf);
        } else if (kind==2) v=decimal_average((int64_t)x,d);
        else if (kind==3) v=json_object_new_boolean(x!=0);
        else v=json_object_new_int64((int64_t)x);
    }
    add(row,v);
}
uint64_t sql_output(void) {
    Json *r=row;
    row=NULL;
    return append_row(r);
}
