#include <sys/mman.h>

// The batch producer must not truncate or modify the file until the reply.
// Copy before parsing so the checksum, tree and WAL see identical bytes.
static void insert_input(int fd, unsigned char *dst, U n) {
    if (!n) return;
    void *view = mmap(NULL,n,PROT_READ,MAP_PRIVATE,fd,0);
    if (view == MAP_FAILED) {
        read_at(fd,dst,n,0);
        return;
    }
    memcpy(dst,view,n);
    if (munmap(view,n)) exit(7);
}
