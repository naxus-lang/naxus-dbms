static U result_size;
static unsigned char *result_rows;

// Adapt one typed request to the existing engine's private input format.
U db_prepare(void) {
    unsigned char buf[640]={0}, *p=request+33;
    U n=request_size-33, op=db_operation(), bytes;
    if (interrupted()) return 0;
    if (op==5) {
        if (n!=10) return 0;
        buf[0]=5;
        memcpy(buf+2,p,10);
        bytes=12;
    } else {
        if (op==8 ? n!=20 : n<26) return 0;
        U value=n-20;
        memcpy(buf,p,16);
        pack(buf+16,4,9+35+value);
        pack(buf+20,4,1);
        buf[24]=op;
        pack(buf+25,4,35+value);
        memcpy(buf+29,"PGCOPY\n\xff\r\n",10);
        pack(buf+48,2,2);
        pack(buf+50,4,4);
        memcpy(buf+54,p+16,4);
        pack(buf+58,4,value);
        memcpy(buf+62,p+20,value);
        pack(buf+62+value,2,65535);
        bytes=64+value;
    }
    int fds[2];
    if (pipe(fds) || !db_transfer(fds[1],buf,bytes,1) || close(fds[1]) ||
        dup2(fds[0],0)<0 || close(fds[0]) || !freopen("/dev/null","w",stdout)) return 0;
    return 1;
}

// Strip COPY tuple metadata, preserving the ordering chosen by Article.emit.
static void collect_reply(unsigned char *p,U n) {
    unsigned char *rows=realloc(result_rows,result_size+n);
    if (!rows) exit(7);
    result_rows=rows;
    while (n) {
        if (n<20) exit(2);
        U len=unpack(p+10,4);
        if (len<6 || len>518 || n<14+len) exit(2);
        unsigned char *dst=rows+result_size;
        memcpy(dst,p+6,4);
        memcpy(dst+4,p+14,6);
        pack(dst+10,2,len-6);
        memcpy(dst+12,p+20,len-6);
        result_size+=6+len;
        p+=14+len;
        n-=14+len;
    }
}
