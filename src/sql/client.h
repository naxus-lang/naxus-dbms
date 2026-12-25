static int machine;
static int display(Json *r) {
    if (!r) r=response(NULL,"TRANSPORT_ERROR");
    int ok=json_object_get_boolean(get(r,"ok"));
    if (machine) puts(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN));
    else if (!ok) {
        Json *e=get(r,"error");
        const char *code=e ? string_field(e,"code") : NULL;
        fprintf(stderr,"%s\n",code ? code : "TRANSPORT_ERROR");
    } else {
        Json *cols=get(r,"columns"), *rows=get(r,"rows");
        if (!json_object_is_type(cols,json_type_array) || !json_object_is_type(rows,json_type_array)
            || !json_object_is_type(item(rows,0),json_type_array)) {
            json_object_put(r);
            return 1;
        }
        for (size_t i=0;i<json_object_array_length(cols);++i)
            printf("%s%s",i ? " | " : "",string_field(item(cols,i),"name"));
        puts("");
        for (size_t i=0;i<json_object_array_length(cols);++i)
            printf("%s%s",i ? " | " : "",json_object_get_string(item(item(rows,0),i)));
        puts("\n(1 row)");
    }
    json_object_put(r);
    return fflush(stdout) || !ok;
}

static int execute(const char *sql) {
    static unsigned count;
    char id[24];
    snprintf(id,sizeof id,"%u",++count);
    if (strlen(sql)>MAX_SQL) return display(response(id,"LIMIT_EXCEEDED"));
    Json *q=json_object_new_object();
    put(q,"v",json_object_new_int(1));
    put(q,"id",str(id));
    put(q,"op",str("execute"));
    put(q,"sql",str(sql));
    int sent=send_json(q);
    json_object_put(q);
    Json *r=sent ? receive_json() : NULL;
    if (r) {
        const char *rid=string_field(r,"id");
        Json *e=get(r,"error");
        const char *code=e ? string_field(e,"code") : NULL;
        if (json_object_get_int(get(r,"v"))!=1 || !json_object_is_type(get(r,"ok"),json_type_boolean)
            || ((!rid || strcmp(id,rid)) && (!code || strcmp(code,"AUTH_FAILED")))) {
            json_object_put(r);
            r=NULL;
        }
    }
    return display(r);
}

static volatile sig_atomic_t cancelled;
static void interrupt(int n) { (void)n; cancelled=1; }

static int interactive(void) {
    char text[MAX_SQL+2]={0};
    size_t used=0;
    int status=0;
    struct sigaction action={0};
    action.sa_handler=interrupt;
    sigemptyset(&action.sa_mask);
    sigaction(SIGINT,&action,NULL);
    for (;;) {
        if (isatty(0)) {
            fprintf(stderr,"%s",used ? "...> " : "sql> ");
            fflush(stderr);
        }
        if (!fgets(text+used,sizeof text-used,stdin)) {
            if (cancelled) {
                clearerr(stdin);
                cancelled=0;
                used=0;
                continue;
            }
            if (used) status|=execute(text);
            return status;
        }
        if (!used && (!strcmp(text,"\\q\n") || !strcmp(text,"\\q"))) return status;
        used=strlen(text);
        if (used>MAX_SQL) return display(response(NULL,"LIMIT_EXCEEDED"));
        struct scanner p={.s=text};
        int kind, pending=0;
        size_t start=0;
        while ((kind=lex(&p))!=0 && kind!=BAD) {
            pending=1;
            if (kind==';') {
                pending=0;
                char saved=text[p.at];
                text[p.at]=0;
                status|=execute(text+start);
                text[p.at]=saved;
                start=p.at;
            }
        }
        if (!kind && !pending) start=used;
        memmove(text,text+start,used-start+1);
        used-=start;
    }
}

static const char *arg(int i) { return nx_process_arg(i)->data; }

uint64_t sql_start(uint64_t count) {
    int server=0, keyfd=0, argc=(int)count;
    const char *dir=".", *sql=NULL;
    for (int i=0;i<argc;++i) {
        const char *a=arg(i);
        if (!strcmp(a,"serve")) server=1;
        else if (!strcmp(a,"--json")) machine=1;
        else if (!strcmp(a,"-d") && i+1<argc) dir=arg(++i);
        else if (!strcmp(a,"-c") && !sql && i+1<argc) sql=arg(++i);
        else if (!strcmp(a,"--key-fd") && i+1<argc) {
            char *end;
            const char *value=arg(++i);
            long k=strtol(value,&end,10);
            if (!*value || *end || k<0 || k>INT32_MAX) return 1;
            keyfd=(int)k;
        } else {
            fprintf(stderr,"usage: naxus-dbms [serve] [-d directory] [--key-fd fd] [--json] [-c SQL]\n");
            return 1;
        }
    }
    if (server && (sql || machine)) return 1;
    if (isatty(keyfd) || !transfer(keyfd,secret,KEY,0)) return display(response(NULL,"AUTH_FAILED"));
    struct stat st;
    if (chdir(dir) || stat(".",&st) || st.st_uid!=geteuid() || (st.st_mode&077))
        return display(response(NULL,"INVALID_DIRECTORY"));
    signal(SIGPIPE,SIG_IGN);
    int fd=socket(AF_UNIX,SOCK_STREAM,0);
    if (fd<0) return display(NULL);
    struct sockaddr_un addr={.sun_family=AF_UNIX,.sun_path="sql.sock"};
    if (server) return serve(fd,&addr);
    channel=fd;
    struct timeval timeout={10,0};
    if (setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout) ||
        setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout) ||
        connect(fd,(struct sockaddr *)&addr,sizeof addr) || !transfer(fd,secret,KEY,1))
        return display(NULL);
    Json *hello=receive_json();
    if (!hello || !json_object_get_boolean(get(hello,"ok"))) return display(hello);
    json_object_put(hello);
    return sql ? execute(sql) : interactive();
}
