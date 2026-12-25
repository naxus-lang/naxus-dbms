static int logging_started;

static int interrupted(void) {
    unsigned char c;
    ssize_t n;
    do n=recv(channel,&c,1,MSG_DONTWAIT); while (n<0 && errno==EINTR);
    // EOF, cancel, or unexpected extra input all veto admission.
    return n>=0 || (errno!=EAGAIN && errno!=EWOULDBLOCK);
}

static void before_article_log(void) {
    if (channel<0) return;
    if (interrupted()) exit(1);
    logging_started=1;
}
