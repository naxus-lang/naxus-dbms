// Rebase a run of big-endian offsets. The insert and delete callers
// have already checked the destination page size.
U bk_rebase_offsets(U src, U at, U target, U count, U from, U limit, U pos) {
    if (src < 3 || src > 18 || count > 128 || limit > CAP || pos > 16384) return 0;
    const unsigned char *in = ptr(src,at,count*4);
    unsigned char *out = ptr(src+16,target,count*4);
    for (U i=0; i<count; ++i) {
        U old = unpack(in+i*4,4);
        if (old < from || old >= limit) return 0;
        pack(out+i*4,4,pos+(old-from));
    }
    return 1;
}
