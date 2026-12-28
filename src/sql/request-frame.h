static Json *matching_sql(const unsigned char *text,size_t n);

static const unsigned char *space_after(const unsigned char *p,const unsigned char *end) {
    while (p!=end && (*p==' ' || *p=='\r' || *p=='\n' || *p=='\t')) ++p;
    return p;
}

// Recognize only a complete flat v5 execute object with plain ASCII
// strings, in any field order. All other input, including escapes, UTF-8,
// duplicate or unknown fields, goes to the original strict decoder.
// SQL and id are owned by json-c. Never retain slices of the current frame.
typedef struct {
    const char *id,*sql;
    size_t id_size,sql_size;
} PlainExecute;

static Json *plain_execute(const unsigned char *p,size_t n,PlainExecute *out) {
    static const char *const keys[]={"v","id","op","sql"};
    const unsigned char *end=p+n, *value[4]={0};
    size_t length[4]={0};
    for (unsigned field=0;field<4;++field) {
        p=space_after(p,end);
        if (p==end || *p++!=(field ? ',' : '{')) return NULL;
        p=space_after(p,end);
        if (end-p<3 || *p++!='"') return NULL;
        unsigned k;
        if (*p=='v') k=0;
        else if (!memcmp(p,"id",2)) k=1;
        else if (!memcmp(p,"op",2)) k=2;
        else if (end-p>=3 && !memcmp(p,"sql",3)) k=3;
        else return NULL;
        if (value[k]) return NULL;
        p+=k==0 ? 1 : k==3 ? 3 : 2;
        if (p==end || *p++!='"') return NULL;
        p=space_after(p,end);
        if (p==end || *p++!=':') return NULL;
        p=space_after(p,end);
        if (p==end) return NULL;
        if (!k) {
            value[0]=p;
            if (*p++!='5') return NULL;
        } else {
            if (*p++!='"') return NULL;
            value[k]=p;
            if (k==2) {
                if (end-p<8 || memcmp(p,"execute\"",8)) return NULL;
                length[k]=7;
                p+=8;
                continue;
            }
            while (p!=end && *p!='"') {
                if (*p<32 || *p>126 || *p=='\\') return NULL;
                ++p;
            }
            if (p==end) return NULL;
            length[k]=(size_t)(p-value[k]);
            ++p;
        }
    }
    p=space_after(p,end);
    if (p==end || *p++!='}' || space_after(p,end)!=end) return NULL;
    Json *obj=json_object_new_object();
    if (!obj) return NULL;
    Json *id=NULL,*text=NULL;
    for (unsigned k=0;k<4;++k) {
        // For dispatch inside an active v5 transaction, out already
        // conveys the validated version and operation. Only id and sql
        // need storage through execution. General callers get every key.
        if (out && tx==ACTIVE && (k==0 || k==2)) continue;
        Json *v=k==3 ? matching_sql(value[k],length[k]) : NULL;
        if (!v) v=k ? json_object_new_string_len((const char *)value[k],(int)length[k]) : json_object_new_int(5);
        if (!v || json_object_object_add_ex(obj,keys[k],v,
                JSON_C_OBJECT_ADD_CONSTANT_KEY|JSON_C_OBJECT_ADD_KEY_IS_NEW)) {
            json_object_put(v);
            json_object_put(obj);
            return NULL;
        }
        if (k==1) id=v;
        if (k==3) text=v;
    }
    // Borrow only from the returned object and only for this dispatch.
    if (out) *out=(PlainExecute){json_object_get_string(id),json_object_get_string(text),
                                 length[1],length[3]};
    return obj;
}
