// Half-close only the request direction so a late commit can still reply.
static volatile sig_atomic_t cancel_fd;
static void cancel_request(int sig) {
    (void)sig;
    int saved=errno;
    shutdown(cancel_fd,SHUT_WR);
    errno=saved;
}
