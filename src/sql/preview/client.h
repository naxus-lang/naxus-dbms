#include "validate.h"
#include "display.h"

static int preview_limit(const char *s, unsigned *out, unsigned maximum) {
    if (*out) return 0;
    unsigned n=0;
    for (;*s;++s) {
        if (*s<'0' || *s>'9') return 0;
        n=n*10+(*s-'0');
        if (n>maximum) return 0;
    }
    *out=n;
    return n!=0;
}

// Never turn an unrecognized preview into an ordinary file execution.
static int send_preview(const char *script, int single, int diff) {
    size_t length=strlen(script), at=0;
    do {
        size_t chunk=(!at && probes.count) ? 4096 : MAX_SQL;
        size_t end=length-at>chunk ? at+chunk : length;
        while (end>at && (script[end]&0xc0)==0x80) --end;
        if (end==at && at<length) return 0;
        Json *q=json_object_new_object();
        put(q,"v",json_object_new_int(6));
        put(q,"id",str("1"));
        put(q,"op",str(at ? "previewPart" : "preview"));
        if (!at) {
            if (requested_bytes) put(q,"maxBytes",json_object_new_int(requested_bytes));
            if (requested_ms) put(q,"timeoutMs",json_object_new_int(requested_ms));
            put(q,"diff",json_object_new_boolean(diff));
            if (want_details) put(q,"details",json_object_new_boolean(1));
            if (probes.count) put(q,"compare",json_object_get(probes.queries));
            put(q,"singleTransaction",json_object_new_boolean(single));
        } else put(q,"offset",json_object_new_int64(at));
        put(q,"sql",json_object_new_string_len(script+at,end-at));
        if (end<length) put(q,"more",json_object_new_boolean(1));
        int ok=send_json(q);
        json_object_put(q);
        if (!ok) return 0;
        at=end;
    } while (at<length);
    return 1;
}

static int valid_diff(Json *d) {
    int count=0;
    for (int i=0;i<4;++i) {
        Json *g=get(d,groups[i]);
        for (int j=0;j<3;++j) {
            if (!plan_number(g,deltas[j],0,DIFF_KEYS)) return 0;
            count+=json_object_get_int(get(g,deltas[j]));
        }
    }
    return count<=DIFF_KEYS;
}

static int valid_preview(Json *r, char *text, int single, int diff) {
    if (!is_text(r,"id","1") || !plan_number(r,"v",6,6) ||
        !json_object_is_type(get(r,"sandbox"),json_type_boolean) ||
        !json_object_get_boolean(get(r,"sandbox")) ||
        !json_object_is_type(get(r,"ok"),json_type_boolean) ||
        !plan_number(r,"completedStatements",0,SCRIPT_COUNT) ||
        !plan_number(r,"confirmedCommits",0,SCRIPT_COUNT)) return 0;
    int completed=json_object_get_int(get(r,"completedStatements"));
    int commits=json_object_get_int(get(r,"confirmedCommits"));
    if (commits>completed || (single && commits>1)) return 0;
    Json *e=get(r,"error"), *a=get(r,"results"), *g=get(r,"sandboxGeneration");
    Word token,seq,child,last;
    Json *base=get(r,"sourceGeneration");
    if (base && (!decimal(base,"token",&token) || !token || !decimal(base,"seq",&seq))) return 0;
    Json *current=NULL;
    if (base && !json_object_object_get_ex(r,"currentGeneration",&current)) return 0;
    Word observed,number;
    if (current && (!decimal(current,"token",&observed) || observed!=token ||
                    !decimal(current,"seq",&number) || number<seq)) return 0;
    if (!json_object_get_boolean(get(r,"ok"))) {
        const char *code=string_field(e,"code");
        if (!code || !*code || !json_object_is_type(get(e,"retryable"),json_type_boolean) ||
            json_object_get_boolean(get(e,"retryable")) || a || g || get(r,"diff") ||
            get(r,"details") || get(r,"comparisons") || (completed && !base)) return 0;
        if (get(e,"comparison") && (!plan_number(e,"comparison",1,probes.count) ||
            (!is_text(e,"phase","before") && !is_text(e,"phase","after")))) return 0;
        if (get(e,"statement") || get(e,"byteOffset") || get(e,"line") || get(e,"column")) {
            if (!plan_number(e,"statement",0,SCRIPT_COUNT+1) ||
                !plan_number(e,"byteOffset",0,strlen(text)) ||
                !plan_number(e,"line",1,SCRIPT_BYTES+1) || !plan_number(e,"column",1,SCRIPT_BYTES+1)) return 0;
        }
        return !strcmp(code,"OUTCOME_UNKNOWN") ? is_text(r,"outcome","unknown") : !get(r,"outcome");
    }
    if (json_object_object_length(r)!=10+diff+want_details+(probes.count!=0) ||
        !reports_ok(r,completed) ||
        e || get(r,"outcome") || !base || !decimal(g,"token",&child) || !child || child==token ||
        !decimal(g,"seq",&last) || last!=(Word)commits ||
        (diff ? !valid_diff(get(r,"diff")) : get(r,"diff")!=NULL) ||
        !json_object_is_type(a,json_type_array) ||
        json_object_array_length(a)!=(size_t)(completed+2*single)) return 0;
    Script s={.lexer.s=text};
    int actual=0;
    for (int i=0;i<completed+2*single;++i) {
        Json *row=item(a,i);
        int number=i+1-single;
        int generated=single && (!i || i>completed);
        if (!plan_number(row,"statement",number,number) ||
            !json_object_get_boolean(get(row,"ok")) ||
            (generated ? !json_object_is_type(get(row,"implicit"),json_type_boolean) ||
                         !json_object_get_boolean(get(row,"implicit")) : get(row,"implicit")!=NULL))
            return 0;
        const char *sql;
        char saved=0;
        if (generated) sql=i ? "COMMIT" : "BEGIN";
        else {
            if (next_statement(&s,single,SCRIPT_COUNT) || at_end(&s)) return 0;
            saved=text[s.lexer.at];
            text[s.lexer.at]=0;
            sql=text+s.start;
        }
        struct scanner p={.s=sql};
        p.kind=lex(&p);
        int ok=valid_response(row,"1",command_kind(p),p);
        if (!generated) text[s.lexer.at]=saved;
        if (!ok) return 0;
        if (is_text(row,"outcome","committed")) ++actual;
        Json *after=get(row,"generation");
        Word t,n;
        if (after && (!decimal(after,"token",&t) || t!=child ||
                      !decimal(after,"seq",&n) || n!=(Word)actual)) return 0;
    }
    return client_tx==IDLE && actual==commits && !next_statement(&s,single,SCRIPT_COUNT) && at_end(&s);
}

enum { PREVIEW_IO_MS=PREVIEW_MS+10000 };

// A blocking read of a truncated Unix socket frame can remain asleep
// after the peer shuts down its write half. Recheck the same socket even
// without a wakeup. Only progress restarts the existing idle timeout.
static int read_preview_part(void *buf,size_t n) {
    unsigned char *p=buf;
    uint64_t until=now_ms()+PREVIEW_IO_MS;
    while (n) {
        ssize_t got=recv(channel,p,n,MSG_DONTWAIT);
        if (got>0) {
            p+=got;
            n-=(size_t)got;
            if (n) until=now_ms()+PREVIEW_IO_MS;
            continue;
        }
        if (!got || (errno!=EINTR && errno!=EAGAIN && errno!=EWOULDBLOCK)) return 0;
        uint64_t now=now_ms();
        if (now>=until) return 0;
        int ms=until-now>CHECK_MS ? CHECK_MS : (int)(until-now);
        struct pollfd peer={channel,POLLIN,0};
        if (poll(&peer,1,ms)<0 && errno!=EINTR) return 0;
        if (now_ms()>=until) return 0;
    }
    return 1;
}

static int run_preview(char *script, int single, int diff) {
    int sent=send_preview(script,single,diff);
    Json *r=sent ? receive_frame(read_preview_part) : NULL;
    if (!r || !valid_preview(r,script,single,diff)) {
        json_object_put(r);
        protocol=6;
        r=response("1",sent ? "OUTCOME_UNKNOWN" : "TRANSPORT_ERROR");
        put(r,"sandbox",json_object_new_boolean(1));
        put(get(r,"error"),"retryable",json_object_new_boolean(0));
        if (sent) put(r,"outcome",str("unknown"));
    }
    if (!machine) {
        Json *e=get(r,"error"), *a=get(r,"results");
        if (e) {
            fprintf(stderr,"SANDBOX: ");
            if (get(e,"comparison"))
                fprintf(stderr,"comparison %d (%s), ",json_object_get_int(get(e,"comparison")),string_field(e,"phase"));
            if (get(e,"statement"))
                fprintf(stderr,"statement %d at %d:%d (byte %d), ",
                        json_object_get_int(get(e,"statement")),json_object_get_int(get(e,"line")),
                        json_object_get_int(get(e,"column")),json_object_get_int(get(e,"byteOffset")));
            if (get(r,"confirmedCommits"))
                fprintf(stderr,"%d confirmed commits, ",json_object_get_int(get(r,"confirmedCommits")));
        } else {
            printf("SANDBOX  source generation %s  confirmed commits %d\n",
                   string_field(get(r,"sourceGeneration"),"seq"),json_object_get_int(get(r,"confirmedCommits")));
            Json *current=get(r,"currentGeneration");
            printf("Source generation at finish: %s\n",current ? string_field(current,"seq") : "unavailable");
            for (size_t i=0;i<json_object_array_length(a);++i)
                if (display(json_object_get(item(a,i)))) return 1;
            if (diff) printf("KEYS  %s\n",shown(r,"diff"));
            if (want_details) show_details(get(r,"details"));
            if (probes.count) show_comparisons(get(r,"comparisons"));
            json_object_put(r);
            return fflush(stdout)!=0;
        }
    }
    return display(r);
}
