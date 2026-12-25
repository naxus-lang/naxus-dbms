static unsigned char keys[2][KEY_BYTES];

static int same_key(const unsigned char *a, const unsigned char *b) {
    volatile unsigned diff=0;
    for (int i=0;i<KEY_BYTES;i++) diff |= a[i]^b[i];
    return diff==0;
}

U db_role(void) {
    int reader=same_key(request,keys[0]), writer=same_key(request,keys[1]);
    return reader+2*writer;
}
