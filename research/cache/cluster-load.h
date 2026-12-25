// Temporary stream during a fresh import only. Public references in the
// private staging stream are relative until the value area is complete.
static FILE *published_load;
static U published_size, published_base;
static U stage_published(unsigned char *data, U bytes) {
    if (!published_load) {
        published_load = tmpfile();
        if (!published_load || setvbuf(published_load,NULL,_IOFBF,CHUNK)) exit(7);
    }
    U start = published_size;
    if (fwrite(data,1,bytes,published_load)!=bytes) exit(7);
    published_size += bytes;
    return start;
}
static void finish_published(void) {
    if (!published_load) return;
    if (fflush(published_load) || fseeko(published_load,0,SEEK_SET)) exit(7);
    published_base = size;
    unsigned char block[65536];
    for (U i=0; i<published_size;) {
        U n = published_size-i;
        if (n>sizeof block) n=sizeof block;
        if (fread(block,1,n,published_load)!=n || allocate(block,n)!=published_base+i) exit(7);
        i += n;
    }
    if (fclose(published_load)) exit(7);
    published_load = NULL;
}

static void resolve_published(unsigned char *page, U n) {
    for (U i=0; i<n; ++i) {
        unsigned char *ref = page+16+26*i+14;
        if (ref[9]<128) continue;
        U start = unpack(ref,8), bytes = unpack(ref+10,2)+4;
        if (start>published_size || bytes>published_size-start) exit(2);
        pack(ref,8,published_base+start);
    }
}
