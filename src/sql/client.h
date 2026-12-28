static int machine, disconnected, file_mode, implicit;
static unsigned file_statement, confirmed;

static void show_definition(Json *m) {
    const char *keys[]={"columns","constraints","indexes","dependencies"};
    for (unsigned i=0;i<4;++i) {
        Json *a=get(m,keys[i]);
        if (!json_object_is_type(a,json_type_array)) continue;
        for (size_t j=0;j<json_object_array_length(a);++j) {
            Json *r=item(a,j),*value;
            if (!json_object_is_type(r,json_type_object)) continue;
            if (!i) {
                if (json_object_object_get_ex(r,"default",&value))
                    printf("DEFAULT column %lld = %s\n",json_object_get_int64(get(r,"id")),
                           value ? json_object_get_string(value) : "NULL");
            } else {
                printf("%s",keys[i]);
                json_object_object_foreach(r,key,v) {
                    printf("  %s=%s",key,v ? json_object_get_string(v) : "NULL");
                }
                puts("");
            }
        }
    }
}

static int display(Json *r) {
    if (!r) r=response(NULL,"TRANSPORT_ERROR");
    int ok=json_object_get_boolean(get(r,"ok"));
    Json *e=get(r,"error");
    const char *code=e ? string_field(e,"code") : NULL;
    int unknown=code && !strcmp(code,"OUTCOME_UNKNOWN");
    if (file_mode) {
        if (ok && string_field(r,"outcome") && !strcmp(string_field(r,"outcome"),"committed"))
            ++confirmed;
        put(r,"statement",json_object_new_int64(file_statement));
        put(r,"confirmedCommits",json_object_new_int64(confirmed));
        if (implicit) put(r,"implicit",json_object_new_boolean(1));
        if (!machine && !ok) fprintf(stderr,"statement %u, %u confirmed commits: ",file_statement,confirmed);
    }
    if (machine) puts(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN));
    else if (!ok) fprintf(stderr,"%s\n",code ? code : "TRANSPORT_ERROR");
    else {
      if (get(r,"command")) {
        printf("%s",string_field(r,"command"));
        if (get(r,"affected")) printf(" %d",json_object_get_int(get(r,"affected")));
        const char *outcome=string_field(r,"outcome");
        if (outcome && !strcmp(outcome,"pending")) printf(" (pending)");
        puts("");
      }
      if (get(r,"plan")) puts(json_object_to_json_string_ext(get(r,"plan"),JSON_C_TO_STRING_PRETTY));
      if (get(r,"columns")) {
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
    }
    if (!machine && ok && get(r,"metadata"))
        show_definition(get(r,"metadata"));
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
#include "response.h"

static int execute(const char *sql) {
    static unsigned count;
    char id[24];
    snprintf(id,sizeof id,"%u",++count);
    if (strlen(sql)>MAX_SQL) return display(response(id,"LIMIT_EXCEEDED"));
    struct scanner p={.s=sql};
    p.kind=lex(&p);
    int kind=command_kind(p);
    // Continuing on a v2 connection after a rejected BEGIN could publish
    // the following statements independently.
    if (protocol<3 && kind==OTHER_SQL &&
        (word(&p,"begin") || word(&p,"commit") || word(&p,"rollback"))) {
        disconnected=1;
        return display(response(id,"UNSUPPORTED"));
    }
    Json *q=json_object_new_object();
    put(q,"v",json_object_new_int(protocol));
    put(q,"id",str(id));
    if (!strcmp(sql,"\\di")) {
        if (protocol<4) { json_object_put(q); return display(response(id,"UNSUPPORTED")); }
        put(q,"op",str("inspect"));
        Json *include=json_object_new_array();
        add(include,str("indexes"));
        put(q,"include",include);
    } else if (!strcmp(sql,"\\dt") || !strncmp(sql,"\\d ",3)) {
        put(q,"op",str("inspect"));
        if (sql[2]==' ') put(q,"table",str(sql+3));
    } else {
        put(q,"op",str("execute"));
        put(q,"sql",str(sql));
    }
    if (!fits(q)) {
        json_object_put(q);
        return display(response(id,"LIMIT_EXCEEDED"));
    }
    int sent=send_json(q);
    json_object_put(q);
    Json *r=sent ? receive_json() : NULL;
    if (!r || !valid_response(r,id,kind,p)) {
        json_object_put(r);
        disconnected=1;
        if (sent && (kind==COMMIT_K || (mutating(kind) && client_tx==IDLE))) {
            Json *lost=response(id,"OUTCOME_UNKNOWN");
            put(lost,"outcome",str("unknown"));
            return display(lost);
        }
        Json *failure=response(id,"TRANSPORT_ERROR");
        if (client_tx!=IDLE) put(get(failure,"error"),"retryable",json_object_new_boolean(0));
        return display(failure);
    }
    if (is_text(get(r,"error"),"code","OUTCOME_UNKNOWN")) disconnected=1;
    return display(r);
}

#include "file.h"
#include "preview/client.h"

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
            fprintf(stderr,"%s",used ? "...> " : client_tx==FAILED ? "failed> " : client_tx==ACTIVE ? "tx> " : "sql> ");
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
    const char *dir=".", *sql=NULL, *file=NULL;
    const char *dest=NULL;
    int migrate=0, single=0, sandbox=0, diff=0;
    for (int i=0;i<argc;++i) {
        const char *a=arg(i);
        if (!strcmp(a,"serve")) server=1;
        else if (!strcmp(a,"init")) init=1;
        else if (!strcmp(a,"migrate")) migrate=1;
        else if (!strcmp(a,"--to") && !dest && i+1<argc) dest=arg(++i);
        else if (!strcmp(a,"--json")) machine=1;
        else if (!strcmp(a,"--single-transaction")) single=1;
        else if (!strcmp(a,"--sandbox") && !sandbox) sandbox=1;
        else if (!strcmp(a,"--diff") && !diff) diff=1;
        else if (!strcmp(a,"--max-bytes") && i+1<argc) {
            if (!preview_limit(arg(++i),&requested_bytes,BRANCH_BYTES)) return 1;
        }
        else if (!strcmp(a,"--timeout-ms") && i+1<argc) {
            if (!preview_limit(arg(++i),&requested_ms,PREVIEW_MS)) return 1;
        }
        else if (!strcmp(a,"--compare") && i+1<argc) {
            if (probes.count==MAX_COMPARE) return display(response(NULL,"LIMIT_EXCEEDED"));
            if (!probes.queries) probes.queries=json_object_new_array();
            add(probes.queries,str(arg(++i)));
            ++probes.count;
        }
        else if (!strcmp(a,"-f") && !file && i+1<argc) file=arg(++i);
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
            fprintf(stderr,"usage: naxus-dbms [init|serve|migrate --to new-directory] [-d directory] [--key-fd fd] "
                    "[--write-key-fd fd] [--admin-key-fd fd] [--json] [-c SQL | -f FILE [--single-transaction] [--sandbox [--max-bytes N] [--timeout-ms N] [--diff [--compare SELECT]...]]]\n");
            return 1;
        }
    }
    if (((requested_bytes || requested_ms) && !sandbox) ||
        (probes.count && !diff) || (sandbox && !file) || (diff && !sandbox) || (file && sql) || (single && !file) ||
        (file && !strcmp(file,"-") && !keyfd[0]) ||
        ((server || init) && (sql || machine || file)) || (server && init) ||
        (!server && (enabled[1] || enabled[2]))) return 1;
    signal(SIGPIPE,SIG_IGN);
    umask(077);
    if (migrate || dest) {
        if (!migrate || !dest || server || init || sql || machine || file) return 1;
        int result=prepare_migration(dir,dest);
        if (result<=0) return display(response(NULL,result<0 ? "BUSY" : "INVALID_DIRECTORY"));
        return 102;
    }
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
    // Resolve relative paths in the caller's directory, before entering the DB.
    int too_big=0;
    char *script=file ? read_script(file,sandbox,&too_big) : NULL;
    if (too_big) return display(response(NULL,"LIMIT_EXCEEDED"));
    if (file && !script) return display(response(NULL,"INVALID_FILE"));
    struct stat st;
    if (chdir(dir) || stat(".",&st) || st.st_uid!=geteuid() || (st.st_mode&077))
        return display(response(NULL,"INVALID_DIRECTORY"));
    channel=socket(AF_UNIX,SOCK_STREAM,0);
    if (channel<0) return display(NULL);
    struct sockaddr_un addr={.sun_family=AF_UNIX,.sun_path="sql.sock"};
    struct timeval timeout={sandbox ? PREVIEW_IO_MS/1000 : 10,0};
    if (setsockopt(channel,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout) ||
        setsockopt(channel,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout) ||
        connect(channel,(struct sockaddr *)&addr,sizeof addr) || !transfer(channel,secret[0],KEY,1))
        return display(NULL);
    Json *hello=sandbox ? receive_frame(read_preview_part) : receive_json();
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
    if (compatible && json_object_get_int64(get(hello,"maxVersion"))>=3) protocol=3;
    if (compatible && json_object_get_int64(get(hello,"maxVersion"))>=4) protocol=4;
    if (compatible && json_object_get_int64(get(hello,"maxVersion"))>=5) protocol=5;
    if (sandbox && (protocol!=5 || !plan_number(hello,"previewVersion",6,6))) compatible=0;
    want_details=diff && flag_is(hello,"previewDetails",1);
    if (probes.count && !want_details) compatible=0;
    if ((requested_bytes || requested_ms) && !flag_is(hello,"previewLimits",1)) compatible=0;
    json_object_put(hello);
    if (!compatible || (file && protocol<3)) return display(response(NULL,"UNSUPPORTED"));
    if (probes.count && wire_bytes(probes.queries)>COMPARE_BYTES)
        return display(response(NULL,"LIMIT_EXCEEDED"));
    if (file) {
        int result=sandbox ? run_preview(script,single,diff) : run_file(script,single);
        free(script);
        return result;
    }
    if (sql) {
        struct scanner p={.s=sql};
        if (lex(&p)==BEGIN_K) return display(response("1","UNFINISHED_TRANSACTION"));
    }
    int result=sql ? execute(sql) : interactive();
    if (!disconnected && client_tx!=IDLE && !result)
        return display(response(NULL,"UNFINISHED_TRANSACTION"));
    return result;
}
