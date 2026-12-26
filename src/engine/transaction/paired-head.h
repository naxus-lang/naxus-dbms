// NXD1 is an opt-in container for indexed articles. The directory lock
// serializes selection and publication. A pinned view keeps its own root
// and the nodes lock, never a pointer into either reusable slot.
enum { PAIR_PAGE=16384, PAIR_TAG=16 };
static U pair_stride;
static int pair_fd = -1, pair_damaged;
static U write_at(int fd, const unsigned char *p, U n, U at);
static void read_at(int fd, unsigned char *p, U n, U at);

static U pair_offset(U stride, U index) {
    return PAIR_PAGE + stride*index;
}

typedef struct { U pos, bytes, seq; unsigned char *image; } HeadSlot;

// Both containers use a guarded variable length and a checksummed image.
static HeadSlot read_slot(int h, U stride, U pos, U id, int kv) {
    unsigned char tag[PAIR_TAG];
    read_at(h,tag,sizeof tag,pos);
    U bytes = unpack(tag,8);
    if (bytes<PREFIX || bytes>PREFIX+8+ENTRY*(1ULL<<26) || bytes>stride-PAIR_TAG || unpack(tag+8,8)!=~bytes)
        return (HeadSlot){0};
    unsigned char *p = malloc(bytes);
    if (!p) exit(7);
    read_at(h,p,bytes,pos+PAIR_TAG);
    int numbered = !memcmp(p,kv ? "NXH3" : "NXA3",4);
    U prefix = PREFIX+(numbered ? 8 : 0);
    if ((!numbered && (kv || memcmp(p,"NXA2",4))) || bytes<prefix || (bytes-prefix)%ENTRY ||
        (bytes-prefix)/ENTRY>(1ULL<<26) || unpack(p+4,8)!=id ||
        unpack(p+20,8)!=~unpack(p+12,8) || (numbered && !unpack(p+PREFIX,8)) ||
        unpack(p+28,4)!=crc32(crc32(0,p,28),p+HEAD,(uInt)(bytes-HEAD))) {
        free(p);
        return (HeadSlot){0};
    }
    return (HeadSlot){pos+PAIR_TAG,bytes,numbered ? unpack(p+PREFIX,8) : 0,p};
}

// A single valid slot is provisional until the WAL proves that the missing
// slot was the target of an interrupted commit (see check_pair_log).
static U select_pair(int h, struct stat *st, unsigned char *b, U *total) {
    U stride = unpack(b+12,8), id = unpack(b+4,8);
    if (st->st_nlink!=1 || stride<PAIR_PAGE || stride>(1ULL<<31) || (stride&(stride-1)) ||
        unpack(b+20,8)!=~stride || unpack(b+28,4)!=crc32(0,b,28) ||
        *total!=pair_offset(stride,2)) exit(2);
    HeadSlot a = read_slot(h,stride,pair_offset(stride,0),id,0);
    HeadSlot c = read_slot(h,stride,pair_offset(stride,1),id,0);
    if (!a.image && !c.image) exit(2);
    pair_damaged = !a.image || !c.image;
    HeadSlot best = !a.image || (c.image && c.seq>a.seq) ? c : a;
    if (!pair_damaged && a.seq==c.seq) {
        // Initial creation and capacity growth start with identical copies.
        if (a.bytes!=c.bytes || memcmp(a.image,c.image,a.bytes)) exit(2);
        best = (a.seq&1) ? c : a;
    } else {
        if ((best.seq&1)!=(best.pos==c.pos)) exit(2);
        if (!pair_damaged && best.seq-(best.pos==c.pos ? a.seq : c.seq)!=1) exit(2);
    }
    memcpy(b,best.image,HEAD);
    *total = best.bytes;
    free(a.image);
    free(c.image);
    pair_stride = stride;
    pair_fd = openat(dir,"tree.nxb",O_RDWR|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK);
    struct stat now;
    if (pair_fd<0 || fstat(pair_fd,&now) || now.st_dev!=st->st_dev ||
        now.st_ino!=st->st_ino || now.st_nlink!=1) exit(7);
    return best.pos;
}

// Only initial creation and capacity growth use a private new inode. Publish
// it with the existing sync/rename/directory-sync protocol.
static int initialize_pair(int h, const unsigned char *map, U bytes) {
    unsigned char anchor[HEAD] = "NXD1", tag[PAIR_TAG];
    unsigned char *initial = NULL;
    if (!map) map = initial = encode_extents(0,&bytes);
    U stride = PAIR_PAGE;
    while (stride<bytes+PAIR_TAG) stride *= 2;
    if (stride>(1ULL<<31) || ftruncate(h,(off_t)pair_offset(stride,2))) {
        free(initial);
        return 7;
    }
    pack(anchor+4,8,token);
    pack(anchor+12,8,stride);
    pack(anchor+20,8,~stride);
    pack(anchor+28,4,crc32(0,anchor,28));
    write_at(h,anchor,HEAD,0);
    pack(tag,8,bytes);
    pack(tag+8,8,~bytes);
    for (U i=0; i<2; ++i) {
        U pos = pair_offset(stride,i);
        write_at(h,tag,sizeof tag,pos);
        write_at(h,map,bytes,pos+PAIR_TAG);
    }
    free(initial);
    if (pair_fd>=0) {
        if (close(pair_fd)) return 7;
        pair_fd = dup(h);
        if (pair_fd<0) return 7;
    }
    pair_stride = stride;
    head_bytes = pair_offset(stride,2);
    return 0;
}

static int publish_pair(const unsigned char *map, U bytes, Pacer *p) {
    if (pair_fd<0 || bytes<PREFIX+8 || memcmp(map,"NXA3",4)) return 7;
    U pos = pair_offset(pair_stride,unpack(map+PREFIX,8)&1);
    unsigned char tag[PAIR_TAG];
    pack(tag,8,bytes);
    pack(tag+8,8,~bytes);
    write_paced(p,pair_fd,tag,sizeof tag,pos);
    boundary("slot-tag");
#ifdef NX_FAULTS
    if (getenv("NX_BULK_KILL")) {
        write_at(pair_fd,map,bytes/2,pos+PAIR_TAG);
        boundary("slot-half");
    }
#endif
    write_paced(p,pair_fd,map,bytes,pos+PAIR_TAG);
    boundary("slot-written");
    if (HEAD_SYNC(pair_fd)) return 7;
    boundary("head");
    if (syncfd(dir)) return 8;
    boundary("published");
    return 0;
}
