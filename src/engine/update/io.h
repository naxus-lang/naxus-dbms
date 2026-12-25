#include <sys/mman.h>

// The producer owns batch until the command and must leave it intact until
// the reply. Parsing and redo operate on the same private snapshot.
static void update_input(int fd, unsigned char *dst, U n) {
    if (!n) return;
    void *view = mmap(NULL,n,PROT_READ,MAP_PRIVATE,fd,0);
    if (view == MAP_FAILED) {
        read_at(fd,dst,n,0);
        return;
    }
    memcpy(dst,view,n);
    if (munmap(view,n)) exit(7);
}

// The payload already follows RECORD bytes of reserved space.
static U append_update(int fd, U offset, const unsigned char *header) {
    memcpy(wire-RECORD,header,RECORD);
    return write_at(fd,wire-RECORD,RECORD+length,offset);
}
