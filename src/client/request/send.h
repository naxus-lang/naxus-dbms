U db_send(void) {
    while (request_size<sizeof request) {
        ssize_t k=read(0,request+request_size,sizeof request-request_size);
        if (k<0 && errno==EINTR) continue;
        if (k<0) return 0;
        if (!k) break;
        request_size+=k;
    }
    if (request_size<33 || request_size>MAX_REQUEST ||
        db_operation()<5 || db_operation()>8) return 0;
    struct sockaddr_un a={0};
    channel=local_endpoint(&a);
    if (channel<0 || !deadlines(channel) || connect(channel,(struct sockaddr *)&a,sizeof a)) return 0;
    cancel_fd=channel;
    if (signal(SIGINT,cancel_request)==SIG_ERR) return 0;
    unsigned char h[4];
    pack(h,4,request_size);
    if (!db_transfer(channel,h,4,1) || !db_transfer(channel,request,request_size,1)) return 0;
    return db_operation();
}
