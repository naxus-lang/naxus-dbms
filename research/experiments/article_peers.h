// Private benchmark adapter. A request owns the foreground until its
// response is flushed. Only the checkpoint worker runs concurrently.
#include <poll.h>
static int request_fd, writer_out = -1;
static struct pollfd peers[3];

static void select_peer(void) {
    static int next;
    if (writer_out<0) {
        writer_out = dup(STDOUT_FILENO);
        if (writer_out<0) exit(7);
        peers[0].fd = STDIN_FILENO;
        peers[1].fd = setting("NX_READER_A",0,65535);
        peers[2].fd = setting("NX_READER_B",0,65535);
        if (!peers[1].fd || !peers[2].fd) exit(2);
        for (int i=0; i<3; ++i) peers[i].events = POLLIN;
    }
    for (;;) {
        if (poll(peers,3,-1)<0) {
            if (errno==EINTR) continue;
            exit(7);
        }
        for (int j=0; j<3; ++j) {
            int i = (next+j)%3;
            if (!peers[i].revents) continue;
            if (i && !(peers[i].revents&POLLIN)) {
                peers[i].fd = -1;
                continue;
            }
            next = (i+1)%3;
            request_fd = peers[i].fd;
            if (dup2(i ? request_fd : writer_out,STDOUT_FILENO)<0) exit(7);
            return;
        }
    }
}
