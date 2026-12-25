// Compare the complete canonical COPY result of one exact-key query.
// No hash or partial value can authorize an update.
static unsigned char expected_row[31+256+65536];
static U expected_bytes, compared;
static int comparing, different;

static U single_key(const unsigned char *p, U n) {
    if (n<32 || n>sizeof expected_row || memcmp(p,"PGCOPY\n\377\r\n\0\0\0\0\0\0\0\0\0",19) ||
        unpack(p+19,2)!=2 || unpack(p+n-2,2)!=65535) exit(2);
    U k = unpack(p+21,4);
    if (!k || k>256 || n<31+k || n-31-k>65536 || unpack(p+25+k,4)!=n-31-k) exit(2);
    return k;
}

static void compare_output(const unsigned char *p, U n) {
    if (different || n>expected_bytes-compared || memcmp(expected_row+compared,p,n)) {
        different = 1;
        return;
    }
    compared += n;
}

static void compare_query(void) {
    U k = single_key(expected_row,expected_bytes);
    memcpy(wire,expected_row,25+k);
    pack(wire+25+k,4,k);
    memcpy(wire+29+k,expected_row+25,k);
    pack(wire+29+2*k,2,65535);
    length = 31+2*k;
    comparing = 1;
    mode = 4;
}
