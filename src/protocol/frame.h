#include <signal.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <sys/time.h>

enum { KEY_BYTES=32, MAX_REQUEST=32+1+16+10+512, MAX_REPLY=17+64*CHUNK };
static int channel=-1;
static unsigned char request[MAX_REQUEST+1];
static U request_size;
static int db_transfer(int fd, unsigned char *p, size_t n, int sending) {
    while (n) {
        ssize_t k=sending ? write(fd,p,n) : read(fd,p,n);
        if (k<0 && errno==EINTR) continue;
        if (k<=0) return 0;
        n-=k;
        p+=k;
    }
    return 1;
}

U db_operation(void) { return request[32]; }
