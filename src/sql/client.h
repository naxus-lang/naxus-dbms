static int machine, disconnected;

static int display(Json *r) {
    if (!r) r=response(NULL,"TRANSPORT_ERROR");
    int ok=json_object_get_boolean(get(r,"ok"));
    Json *e=get(r,"error");
    const char *code=e ? string_field(e,"code") : NULL;
    int unknown=code && !strcmp(code,"OUTCOME_UNKNOWN");
    if (machine) puts(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN));
    else if (!ok) fprintf(stderr,"%s\n",code ? code : "TRANSPORT_ERROR");
    else if (get(r,"command")) {
        printf("%s",string_field(r,"command"));
        if (get(r,"affected")) printf(" %d",json_object_get_int(get(r,"affected")));
        puts("");
    } else {
        Json *cols=get(r,"columns"), *data=get(r,"rows");
        size_t n=json_object_array_length(data);
        for (size_t i=0;i<json_object_array_length(cols);++i)
            printf("%s%s",i ? " | " : "",string_field(item(cols,i),"name"));
        puts("");
        for (size_t j=0;j<n;++j) {
            Json *values=item(data,j);
            for (size_t i=0;i<json_object_array_length(cols);++i) {
                Json *v=item(values,i);
                printf("%s%s",i ? " | " : "",v ? json_object_get_string(v) : "NULL");
            }
            puts("");
        }
        printf("(%zu row%s)\n",n,n==1 ? "" : "s");
    }
    json_object_put(r);
    int failed=fflush(stdout);
    return unknown ? 2 : (failed || !ok);
}

static int decimal(Json *obj, const char *field, Word *v) {
    const char *s=string_field(obj,field);
    if (!s || !*s || (*s=='0' && s[1]) || strspn(s,"0123456789")!=strlen(s)) return 0;
    errno=0;
    *v=strtoull(s,NULL,10);
    return !errno;
}
static int valid_response(Json *r, const char *id, int kind) {
    const char *rid=string_field(r,"id");
    if (!rid || strcmp(id,rid) || !json_object_is_type(get(r,"v"),json_type_int) ||
        json_object_get_int64(get(r,"v"))!=2 ||
        !json_object_is_type(get(r,"ok"),json_type_boolean)) return 0;
    if (!json_object_get_boolean(get(r,"ok"))) {
        Json *e=get(r,"error");
        const char *code=string_field(e,"code");
        if (!code || !*code || !json_object_is_type(get(e,"retryable"),json_type_boolean) ||
            get(r,"command") || get(r,"generation")) return 0;
        if (!mutating(kind)) return 1;
        const char *outcome=string_field(r,"outcome");
        return outcome && !json_object_get_boolean(get(e,"retryable")) &&
            !strcmp(outcome,!strcmp(code,"OUTCOME_UNKNOWN") ? "unknown" : "not_committed");
    }
    const char *tx=string_field(r,"tx");
    if (get(r,"error") || !tx || strcmp(tx,"idle")) return 0;
    if (mutating(kind)) {
        Json *before=get(r,"before"), *after=get(r,"generation");
        const char *cmd=string_field(r,"command");
        Word a,b,x,y;
        return cmd && !strcmp(cmd,kind==CREATE_K ? "CREATE TABLE" : "INSERT") &&
            (kind==CREATE_K ? !get(r,"affected") :
             json_object_is_type(get(r,"affected"),json_type_int) &&
             json_object_get_int64(get(r,"affected"))==1) &&
            decimal(before,"token",&a) && decimal(after,"token",&b) && a==b &&
            decimal(before,"seq",&x) && decimal(after,"seq",&y) && x<ULLONG_MAX && y==x+1;
    }
    Json *cols=get(r,"columns"), *data=get(r,"rows");
    if (get(r,"command") || !json_object_is_type(cols,json_type_array) ||
        !json_object_is_type(data,json_type_array)) return 0;
    size_t width=json_object_array_length(cols);
    if (!width || width>128) return 0;
    for (size_t i=0;i<width;++i)
        if (!string_field(item(cols,i),"name") || !string_field(item(cols,i),"type")) return 0;
    for (size_t j=0;j<json_object_array_length(data);++j)
        if (!json_object_is_type(item(data,j),json_type_array) ||
            json_object_array_length(item(data,j))!=width) return 0;
    return 1;
}

static int execute(const char *sql) {
    static unsigned count;
    char id[24];
    snprintf(id,sizeof id,"%u",++count);
    if (strlen(sql)>MAX_SQL) return display(response(id,"LIMIT_EXCEEDED"));
    struct scanner p={.s=sql};
    int kind=lex(&p);
    Json *q=json_object_new_object();
    put(q,"v",json_object_new_int(2));
    put(q,"id",str(id));
    if (!strcmp(sql,"\\dt") || !strncmp(sql,"\\d ",3)) {
        put(q,"op",str("inspect"));
        if (sql[2]==' ') put(q,"table",str(sql+3));
    } else {
        put(q,"op",str("execute"));
        put(q,"sql",str(sql));
    }
    int sent=send_json(q);
    json_object_put(q);
    Json *r=sent ? receive_json() : NULL;
    if (!r || !valid_response(r,id,kind)) {
        json_object_put(r);
        disconnected=1;
        if (sent && mutating(kind)) {
            Json *lost=response(id,"OUTCOME_UNKNOWN");
            put(lost,"outcome",str("unknown"));
            return display(lost);
        }
        return display(response(id,"TRANSPORT_ERROR"));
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
            int result=used ? execute(text) : 0;
            return result ? result : status;
        }
        if (!used && text[0]=='\\') {
            text[strcspn(text,"\r\n")]=0;
            if (!strcmp(text,"\\q")) return status;
            int result=execute(text);
            if (result==2 || disconnected) return result;
            if (result) status=1;
            continue;
        }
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
                int result=execute(text+start);
                if (result==2 || disconnected) return result;
                if (result) status=1;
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
    int server=0, init=0, keyfd[3]={0,-1,-1}, argc=(int)count;
    const char *dir=".", *sql=NULL;
    for (int i=0;i<argc;++i) {
        const char *a=arg(i);
        if (!strcmp(a,"serve")) server=1;
        else if (!strcmp(a,"init")) init=1;
        else if (!strcmp(a,"--json")) machine=1;
        else if (!strcmp(a,"-d") && i+1<argc) dir=arg(++i);
        else if (!strcmp(a,"-c") && !sql && i+1<argc) sql=arg(++i);
        else if ((!strcmp(a,"--key-fd") || !strcmp(a,"--write-key-fd") ||
                  !strcmp(a,"--admin-key-fd")) && i+1<argc) {
            int index=!strcmp(a,"--key-fd") ? 0 : !strcmp(a,"--write-key-fd") ? 1 : 2;
            char *end;
            const char *value=arg(++i);
            long k=strtol(value,&end,10);
            if (!*value || *end || k<0 || k>INT32_MAX) return 1;
            keyfd[index]=(int)k;
            enabled[index]=1;
        } else {
            fprintf(stderr,"usage: naxus-dbms [init|serve] [-d directory] [--key-fd fd] "
                    "[--write-key-fd fd] [--admin-key-fd fd] [--json] [-c SQL]\n");
            return 1;
        }
    }
    if (((server || init) && (sql || machine)) || (server && init) ||
        (!server && (enabled[1] || enabled[2]))) return 1;
    signal(SIGPIPE,SIG_IGN);
    umask(077);
    if (!init) {
        for (int i=0;i<3;i++) if (enabled[i]) {
            if (isatty(keyfd[i]) || !transfer(keyfd[i],secret[i],KEY,0))
                return display(response(NULL,"AUTH_FAILED"));
            for (int j=0;j<i;++j) if (enabled[j] && !memcmp(secret[i],secret[j],KEY))
                return display(response(NULL,"DUPLICATE_KEY_MATERIAL"));
        }
    }
    if (server || init) {
        int result=database(dir,init);
        if (result<=0) return display(response(NULL,result<0 ? "BUSY" : "INVALID_DIRECTORY"));
        return init ? 100 : 101;
    }
    struct stat st;
    if (chdir(dir) || stat(".",&st) || st.st_uid!=geteuid() || (st.st_mode&077))
        return display(response(NULL,"INVALID_DIRECTORY"));
    channel=socket(AF_UNIX,SOCK_STREAM,0);
    if (channel<0) return display(NULL);
    struct sockaddr_un addr={.sun_family=AF_UNIX,.sun_path="sql.sock"};
    struct timeval timeout={10,0};
    if (setsockopt(channel,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout) ||
        setsockopt(channel,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout) ||
        connect(channel,(struct sockaddr *)&addr,sizeof addr) || !transfer(channel,secret[0],KEY,1))
        return display(NULL);
    Json *hello=receive_json();
    if (!hello) return display(NULL);
    if (!json_object_is_type(get(hello,"ok"),json_type_boolean) ||
        !json_object_get_boolean(get(hello,"ok"))) {
        json_object_put(hello);
        return display(response(NULL,"AUTH_FAILED"));
    }
    int compatible=json_object_is_type(get(hello,"v"),json_type_int) &&
        json_object_get_int64(get(hello,"v"))==1 &&
        json_object_is_type(get(hello,"maxVersion"),json_type_int) &&
        json_object_get_int64(get(hello,"maxVersion"))>=2;
    json_object_put(hello);
    if (!compatible) return display(response(NULL,"UNSUPPORTED"));
    return sql ? execute(sql) : interactive();
}
