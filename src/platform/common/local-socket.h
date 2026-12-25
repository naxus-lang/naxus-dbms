static int deadlines(int fd) {
    struct timeval t={10,0};
    return !setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&t,sizeof t) &&
           !setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&t,sizeof t);
}

static int local_endpoint(struct sockaddr_un *a) {
    struct stat st;
    if (stat(".",&st) || st.st_uid!=geteuid() || (st.st_mode&077)) return -1;
    signal(SIGPIPE,SIG_IGN);
    a->sun_family=AF_UNIX;
    strcpy(a->sun_path,"article.sock");
    return socket(AF_UNIX,SOCK_STREAM,0);
}
