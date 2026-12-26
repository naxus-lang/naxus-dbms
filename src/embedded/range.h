// Check the complete COPY result before publishing even the first key.
// The reader can still encounter a bad checksum after emitting earlier rows.
static U validate_rows(U single) {
    const unsigned char *p=call.response, *lower=call.request+25;
    U k=unpack(call.request+21,4), m=unpack(lower+k,4);
    const unsigned char *upper=lower+k+4;
    if (call.received<21 || memcmp(p,header,19)) return 2;
    U end=call.received-2;
    if (unpack(p+end,2)!=65535) return 2;
    const unsigned char *previous=NULL;
    U prior=0;
    for (U at=19;at<end;) {
        if (end-at<10 || unpack(p+at,2)!=2) return 2;
        U len=unpack(p+at+2,4);
        if (!len || len>256 || len>end-at-10) return 2;
        const unsigned char *key=p+at+6;
        U bytes=unpack(key+len,4);
        if (bytes>65536 || bytes>end-at-10-len ||
            key_order(key,len,lower,k)<0 || key_order(key,len,upper,m)>0 ||
            (previous && (single || key_order(previous,prior,key,len)>=0))) return 2;
        previous=key;
        prior=len;
        at+=10+len+bytes;
    }
    call.missing=single && !previous;
    return call.missing ? 11 : 0;
}

// Transfer the validated buffer out of the invocation's allocation list.
// Naxus copies the rows after releasing the engine lock, then frees the buffer.
static _Thread_local struct {
    unsigned char *data;
    U at,end,key,k,n;
} result;

void kv_release(void) {
    free(result.data);
    memset(&result,0,sizeof result);
}
U kv_result(U code,U single) {
    kv_release();
    if (!code && !call.error) code=validate_rows(single);
    if (!code && !call.error) {
        for (int i=0;i<32;i++) if (call.objects[i]==call.response) {
            call.objects[i]=NULL;
            result.data=call.response;
            break;
        }
        if (!result.data) code=7;
        result.at=19;
        result.end=call.received-2;
    }
    U status=kv_finish(code);
    if (status) kv_release();
    return status;
}
U kv_next(void) {
    if (result.at>=result.end) return 0;
    result.key=result.at+6;
    result.k=unpack(result.data+result.at+2,4);
    result.n=unpack(result.data+result.key+result.k,4);
    result.at+=10+result.k+result.n;
    return 1;
}
U kv_key_length(void) { return result.k; }
U kv_length(void) { return result.n; }
U kv_byte(U i) {
    if (i>=result.k+result.n) return 0;
    return result.data[result.key+i+(i<result.k ? 0 : 4)];
}
