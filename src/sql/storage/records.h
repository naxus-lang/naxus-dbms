// SQL format 2 and the single-cursor view are common to both entry points.
typedef unsigned long long Word;
enum { LIMIT=3, INTERNAL=6, CONFLICT=7, BUSY=8, UNKNOWN=9, DUP_KEY=10,
       NO_TABLE=11, EXISTS=12, BAD_COLUMN=13, DUP_COLUMN=14, NOT_NULL=15,
       DENIED=16, BAD_DEFINITION=17, ARITY=18, CANCELLED=19,
       NO_TX=20, NESTED=21, ABORTED=22, TX_TIMEOUT=23 };
static Word db_token, base_seq;
static int format=2;
enum { META_SIZE=25 };
static int migration_fd=-1;
// Reserve the internal request header separately from the full SQL
// change budget. Staged offsets remain relative to the first operation count.
enum { SQL_CHANGE_BYTES=131072, COMMIT_EVENT=9, COMMIT_VERSION=20 };
static unsigned char commit_frame[COMMIT_EVENT+COMMIT_VERSION+SQL_CHANGE_BYTES];
static unsigned char *const changes=commit_frame+COMMIT_EVENT+COMMIT_VERSION;
static size_t used_change;
static unsigned operations;
static const unsigned char header[19]="PGCOPY\n\377\r\n";

static Word number(const unsigned char *p, size_t n) {
    Word x=0;
    while (n--) x=x*256+*p++;
    return x;
}
static void encode(unsigned char *p, size_t n, Word x) {
    while (n) { p[--n]=(unsigned char)x; x>>=8; }
}

static size_t tuple(unsigned char *p, const void *key, size_t k, const void *value, size_t v) {
    memcpy(p,header,19);
    encode(p+19,2,2);
    encode(p+21,4,k);
    memcpy(p+25,key,k);
    encode(p+25+k,4,v);
    memcpy(p+29+k,value,v);
    encode(p+29+k+v,2,65535);
    return 31+k+v;
}
#include "../transaction/changes.h"


static size_t initial_catalog(unsigned char *out) {
    unsigned char k=0x10, meta[META_SIZE]={2};
    return tuple(out,&k,1,meta,sizeof meta);
}

static unsigned char base_key[256], base_value[65536];
static size_t base_key_size, base_value_size;
static int base_range(const unsigned char *,size_t,const unsigned char *,size_t);
static int base_next(void);
static int admit(void);
#include "../transaction/view.h"

static int lookup(const unsigned char *k, size_t n, int absent) {
    if (range(k,n,k,n)) return INTERNAL;
    int found=next_pair();
    if (!found) return absent;
    if (found<0 || key_size!=n || memcmp(k,key,n) || next_pair()!=0) return INTERNAL;
    return 0;
}
