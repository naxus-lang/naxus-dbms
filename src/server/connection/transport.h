// Local, one-shot sessions. The listener never opens engine files. Only a
// fresh worker enters the synchronous engine (which can exit on errors).
static void reject_pending(void) {
    if (channel>=0 && !logging_started) {
        unsigned char rejected[]={0,0,0,1,1};
        db_transfer(channel,rejected,sizeof rejected,1);
    }
}

U db_accept(void) {
    struct sockaddr_un a={0};
    int listener=local_endpoint(&a);
    if (listener<0 || !db_transfer(0,(unsigned char *)keys,sizeof keys,0) ||
        same_key(keys[0],keys[1])) return 0;
    int lock=open(".article.lock",O_CREAT|O_RDWR|O_NOFOLLOW,0600);
    if (lock<0 || flock(lock,LOCK_EX|LOCK_NB)) return 0;
    struct stat st;
    if (!lstat(a.sun_path,&st) && S_ISSOCK(st.st_mode)) unlink(a.sun_path);
    umask(077);
    if (bind(listener,(struct sockaddr *)&a,sizeof a) || listen(listener,16)) return 0;
    int children=0;
    for (;;) {
        while (children) {
            pid_t done=waitpid(-1,NULL,children>=8 ? 0 : WNOHANG);
            if (!done) break;
            if (done<0 && errno==EINTR) continue;
            if (done<0) return 0;
            --children;
        }
        int fd=accept(listener,NULL,NULL);
        if (fd<0 && errno==EINTR) continue;
        if (fd<0) return 0;
        pid_t child=fork();
        if (!child) {
            close(listener);
            close(lock);
            channel=fd;
            break;
        }
        close(fd);
        if (child>0) ++children;
    }
    unsigned char h[4];
    alarm(15);
    if (!deadlines(channel) || atexit(reject_pending) || !db_transfer(channel,h,4,0)) return 0;
    request_size=unpack(h,4);
    if (request_size<33 || request_size>MAX_REQUEST ||
        !db_transfer(channel,request,request_size,0)) return 0;
    alarm(0);
    return 1;
}
