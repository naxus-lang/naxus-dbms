static unsigned char *reply_data;
static U reply_length;

U db_receive(void) {
    unsigned char h[4];
    if (!db_transfer(channel,h,4,0)) return 0;
    U n=unpack(h,4);
    if (n>MAX_REPLY || !n) return 0;
    unsigned char *p=malloc(n);
    if (!p || !db_transfer(channel,p,n,0)) return 0;
    if (n==1 && p[0]==1) return 2;
    if (n<17 || p[0]) return 0;
    if (db_operation()!=5) {
        if (request_size<53 || n!=17) return 0;
    } else {
        for (U at=17;at<n;) {
            if (n-at<12) return 0;
            U size=unpack(p+at+10,2);
            if (size>512 || n-at<12+size) return 0;
            at+=12+size;
        }
    }
    reply_data=p+1;
    reply_length=n-1;
    return 1;
}

U db_expected_token(void) { return unpack(request+33,8); }
U db_expected_seq(void) { return unpack(request+41,8); }
U db_reply_token(void) { return unpack(reply_data,8); }
U db_reply_seq(void) { return unpack(reply_data+8,8); }
U db_output(void) { return db_transfer(1,reply_data,reply_length,1); }
