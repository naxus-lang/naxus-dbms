// v6 is a one-shot envelope. Inside the isolated worker, ordinary v5
// requests pass through App.execute(), including BEGIN and COMMIT.
static struct {
    char id[65], *text;
    Script script;
    int single, implicit, started, pool;
    unsigned completed, commits;
    size_t result_bytes;
    BranchBase base;
    Json *results,*details;
} preview;

static void location(Json *e, const char *s, size_t offset, unsigned number) {
    unsigned line=1,column=1;
    for (size_t i=0;i<offset;++i) {
        if (s[i]=='\n') { ++line; column=1; }
        else if ((s[i]&0xc0)!=0x80) ++column;
    }
    put(e,"statement",json_object_new_int(number));
    put(e,"byteOffset",json_object_new_int64(offset));
    put(e,"line",json_object_new_int(line));
    put(e,"column",json_object_new_int(column));
}

static _Noreturn void emit_preview(const char *error, size_t offset, BranchEnd end) {
    // A timeout still needs a short, bounded opportunity to return its error.
    preview_deadline=now_ms()+1000;
    protocol=6;
    Json *r=response(*preview.id ? preview.id : NULL,error);
    put(r,"sandbox",json_object_new_boolean(1));
    put(r,"completedStatements",json_object_new_int(preview.completed));
    put(r,"confirmedCommits",json_object_new_int(preview.commits));
    if (preview.started) {
        put(r,"sourceGeneration",generation_of(preview.base.token,preview.base.seq));
        put(r,"currentGeneration",end.observed ? generation_of(preview.base.token,end.seq) : NULL);
        if (!error) put(r,"sandboxGeneration",generation(preview.commits));
    }
    if (error) {
        if (!strcmp(error,"OUTCOME_UNKNOWN")) put(r,"outcome",str("unknown"));
        if (sql_preview_plan()) {
            ident(get(r,"error"),"comparison",probes.at+1);
            put(get(r,"error"),"phase",str(probes.phase==BEFORE_SQL ? "before" : "after"));
        }
        if (offset!=SIZE_MAX)
            location(get(r,"error"),preview.text,offset,preview.script.number);
    } else {
        put(r,"results",preview.results);
        if (diff_requested) put(r,"diff",preview_diff());
        if (preview.details) put(r,"details",preview.details);
        if (probes.output) put(r,"comparisons",probes.output);
    }
    _exit(reply(r) ? 0 : 1);
}

static _Noreturn void end_preview(const char *error, size_t offset) {
    reap();
    tx=IDLE;
    BranchEnd end={0};
    if (preview.started) {
        close(preview.pool);
        if (!bk_branch_done(&end) && !error) error="CANCELLED";
    }
    if (preview_deadline && now_ms()>=preview_deadline &&
        (!error || strcmp(error,"OUTCOME_UNKNOWN"))) error="PREVIEW_TIMEOUT";
    emit_preview(error,offset,end);
}

// The guard sends a failure only after killing and reaping the isolated
// worker. The normal reply requires the guard's retirement acknowledgement.
static _Noreturn void forced_preview(const char *error, const BranchBase *base) {
    uint64_t counts=atomic_load(&progress->counts);
    uint64_t at=atomic_load(&progress->location);
    preview.completed=(uint32_t)counts;
    preview.commits=(counts&~WAL_ADMITTED)>>32;
    preview.base=*base;
    preview.started=1;
    probes.phase=at>>56;
    probes.at=(at>>48)&255;
    preview.script.number=(at>>32)&65535;
    if (counts&WAL_ADMITTED) error="OUTCOME_UNKNOWN";
    emit_preview(error,probes.phase==FILE_SQL ? (uint32_t)at : SIZE_MAX,(BranchEnd){0});
}

static unsigned limit_option(const char *name, int *fields, unsigned maximum) {
    Json *v;
    if (!json_object_object_get_ex(request,name,&v)) return maximum;
    ++*fields;
    if (!json_object_is_type(v,json_type_int) || json_object_get_int64(v)<1 ||
        json_object_get_int64(v)>maximum) end_preview("INVALID_INPUT",SIZE_MAX);
    return json_object_get_int(v);
}

static int option(Json *q, const char *name, int *fields) {
    Json *v;
    if (!json_object_object_get_ex(q,name,&v)) return 0;
    if (!json_object_is_type(v,json_type_boolean)) end_preview("INVALID_INPUT",SIZE_MAX);
    ++*fields;
    return json_object_get_boolean(v);
}

static void setup_probes(int *fields) {
    want_details=option(request,"details",fields);
    Json *list;
    probes.phase=FILE_SQL;
    if (json_object_object_get_ex(request,"compare",&list)) {
        ++*fields;
        if (!json_object_is_type(list,json_type_array) ||
            !(probes.count=json_object_array_length(list))) end_preview("INVALID_INPUT",SIZE_MAX);
        if (probes.count>MAX_COMPARE || wire_bytes(list)>COMPARE_BYTES)
            end_preview("LIMIT_EXCEEDED",SIZE_MAX);
        probes.queries=json_object_get(list);
        probes.output=json_object_new_array();
        for (size_t i=0;i<probes.count;++i) {
            const char *err=check_probe(probe_text(i));
            if (err) { probes.phase=BEFORE_SQL; probes.at=i; end_preview(err,SIZE_MAX); }
        }
    }
    if (!diff_requested && (want_details || probes.count)) end_preview("INVALID_INPUT",SIZE_MAX);
}

// No lease until the complete, length-bounded input has arrived. A continuation
// is data only and is never dispatched as a new SQL request.
static void receive_script(void) {
    size_t used=0;
    preview.text=malloc(SCRIPT_BYTES+1);
    if (!preview.text) end_preview("INTERNAL_ERROR",SIZE_MAX);
    for (int part=0;;++part) {
        int fields=4;
        if (!part) {
            requested_bytes=limit_option("maxBytes",&fields,BRANCH_BYTES);
            requested_ms=limit_option("timeoutMs",&fields,PREVIEW_MS);
            preview_deadline-=PREVIEW_MS-requested_ms;
#ifdef NX_FAULTS
            if (getenv("NX_BRANCH_SHORT") && requested_ms>500) preview_deadline-=requested_ms-500;
#endif
            preview.single=option(request,"singleTransaction",&fields);
            diff_requested=option(request,"diff",&fields);
            setup_probes(&fields);
        } else {
            request=receive_json();
            if (!request) {
                if (now_ms()>=preview_deadline) end_preview("PREVIEW_TIMEOUT",SIZE_MAX);
                _exit(1);
            }
            const char *id=string_field(request,"id"), *op=string_field(request,"op");
            Json *v=get(request,"v"), *at=get(request,"offset");
            if (!json_object_is_type(v,json_type_int) || json_object_get_int64(v)!=6 ||
                !id || strcmp(id,preview.id) || !op || strcmp(op,"previewPart") ||
                !json_object_is_type(at,json_type_int) || json_object_get_int64(at)!=(int64_t)used)
                end_preview("INVALID_INPUT",SIZE_MAX);
            ++fields;
        }
        int more=option(request,"more",&fields);
        const char *sql=string_field(request,"sql");
        if (!sql || ((!*sql) && (more || part)) || json_object_object_length(request)!=fields)
            end_preview("INVALID_INPUT",SIZE_MAX);
        size_t n=strlen(sql);
        if (n>SCRIPT_BYTES-used || part>=256) end_preview("LIMIT_EXCEEDED",SIZE_MAX);
        memcpy(preview.text+used,sql,n+1);
        used+=n;
        json_object_put(request);
        if (!more) break;
    }
}

static void start_preview(const char *id) {
    if (!id || !*id || strlen(id)>64) end_preview("INVALID_INPUT",SIZE_MAX);
    strcpy(preview.id,id);
    preview_deadline=now_ms()+PREVIEW_MS;
    protocol=5;
    receive_script();
    Script *s=&preview.script;
    s->lexer.s=preview.text;
    if (preview.single) {
        do {
            const char *error=next_statement(s,1,SCRIPT_COUNT);
            if (error) end_preview(error,s->token);
        } while (!at_end(s));
        *s=(Script){.lexer.s=preview.text};
    }
    if (now_ms()>=preview_deadline) end_preview("PREVIEW_TIMEOUT",SIZE_MAX);
    if (requested_bytes<sizeof(BranchLease)+bk_branch_initial())
        end_preview("LIMIT_EXCEEDED",SIZE_MAX);
    if (isolated || link_fd>=0 || !check_head() || !track_preview())
        end_preview("STORAGE_ERROR",SIZE_MAX);
    Word budget=requested_bytes-sizeof(BranchLease), growth=BRANCH_BYTES;
#ifdef NX_FAULTS
    if (getenv("NX_BRANCH_SMALL")) budget=1;
    if (getenv("NX_BRANCH_GROWTH")) growth=0;
#endif
    int pool=preview_pool(1);
    int err=sql_branch_enter(pool,budget,growth,preview_deadline,&preview.base);
    preview.pool=pool; // Inherit the lock into every engine until reap().
    if (err) end_preview(err==LIMIT ? "LIMIT_EXCEEDED" : err==BUSY ? "BUSY" :
                         err==CONFLICT ? "RECOVERY_REQUIRED" :
                         "STORAGE_ERROR",SIZE_MAX);
    preview.started=1;
    if (probes.count) probes.phase=BEFORE_SQL;
    preview.results=json_object_new_array();
}

static Json *script_sql(Script *s) {
    if (preview.single && !json_object_array_length(preview.results)) {
        preview.implicit=1;
        return str("BEGIN");
    }
    if (preview.implicit && s->number) return NULL;
    preview.implicit=0;
    const char *error=next_statement(s,0,SCRIPT_COUNT);
    if (error) end_preview(error,s->token);
    if (!at_end(s)) return json_object_new_string_len(preview.text+s->start,s->lexer.at-s->start);
    ++s->number;
    if (!preview.single) {
        if (tx!=IDLE) end_preview("UNFINISHED_TRANSACTION",s->token);
        return NULL;
    }
    preview.implicit=1;
    return str("COMMIT");
}
static Json *preview_request(void) {
    Script *s=&preview.script;
    char c;
    ssize_t n=recv(channel,&c,1,MSG_PEEK|MSG_DONTWAIT);
    if (!n || (n<0 && errno!=EAGAIN && errno!=EWOULDBLOCK && errno!=EINTR) ||
        !bk_branch_alive()) end_preview("CANCELLED",SIZE_MAX);
    Json *sql=NULL;
    if (probes.phase==FILE_SQL) {
        sql=script_sql(s);
        script_number=s->number;
        if (want_details) memset(assignments,0,sizeof assignments);
        if (!sql) {
            probes.at=0;
            probes.phase=probes.count ? AFTER_SQL : DETAIL_SQL;
        }
    }
    if (sql_preview_plan()) sql=str(probe_text(probes.at));
    if (probes.phase==DETAIL_SQL) {
        if (!want_details) end_preview(NULL,SIZE_MAX);
        if (!distinct_keys) {
            build_details(&preview.details,0);
            end_preview(NULL,SIZE_MAX);
        }
        sql=str("BEGIN"); // Read-only last snapshot, closed by end_preview.
    }
    // One indivisible location for timeout diagnostics, including probes.
    atomic_store(&progress->location,((uint64_t)probes.phase<<56) |
        ((uint64_t)probes.at<<48) | ((uint64_t)s->number<<32) | s->token);
    Json *q=json_object_new_object();
    put(q,"v",json_object_new_int(5));
    put(q,"id",str("1"));
    put(q,"op",str("execute"));
    put(q,"sql",sql);
    return q;
}

// Reserve space for generations, counters, request id and summaries. Run
// this check in admit() too, before the committing engine can write a WAL.
static size_t preview_size(Json *r) {
    put(r,"statement",json_object_new_int(preview.script.number));
    if (preview.implicit) put(r,"implicit",json_object_new_boolean(1));
    return 1+strlen(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN));
}

static void comparison_result(Json *r) {
    Json *e=get(r,"error");
    if (e && !unavailable_query(string_field(e,"code"))) end_preview(string_field(e,"code"),SIZE_MAX);
    if (!e && !get(r,"plan")) end_preview("INTERNAL_ERROR",SIZE_MAX);
    if (probes.phase==BEFORE_SQL) probes.before[probes.at]=r;
    else {
        Json *a=probes.before[probes.at];
        size_t budget=(RESULT_BYTES-preview.result_bytes)/2/probes.count;
        int rc=compare_probe(a,r,budget);
        json_object_put(a);
        json_object_put(r);
        if (rc) end_preview("INTERNAL_ERROR",SIZE_MAX);
        if (!comparisons_fit(RESULT_BYTES-preview.result_bytes))
            end_preview("LIMIT_EXCEEDED",SIZE_MAX);
    }
    if (++probes.at==probes.count) {
        probes.at=0;
        probes.phase=probes.phase==BEFORE_SQL ? FILE_SQL : DETAIL_SQL;
    }
}

static void preview_result(Json *r) {
    if (sql_preview_plan()) { comparison_result(r); return; }
    if (probes.phase==DETAIL_SQL) {
        if (get(r,"error")) end_preview(string_field(get(r,"error"),"code"),SIZE_MAX);
        if (tx!=ACTIVE || base_seq!=preview.commits) end_preview("INTERNAL_ERROR",SIZE_MAX);
        size_t budget=RESULT_BYTES-preview.result_bytes;
        if (probes.output) budget-=wire_bytes(probes.output);
        int rc=build_details(&preview.details,budget);
        end_preview(rc==LIMIT ? "LIMIT_EXCEEDED" : rc==CANCELLED ? "CANCELLED" :
                    rc ? "INTERNAL_ERROR" : NULL,SIZE_MAX);
    }
    Script *s=&preview.script;
    Json *e=get(r,"error");
    if (e) {
        size_t offset=s->token;
        Json *at=get(e,"byteOffset");
        if (!preview.implicit && at && json_object_get_uint64(at)<=s->lexer.at-s->start)
            offset=s->start+json_object_get_uint64(at);
        end_preview(string_field(e,"code"),offset);
    }
    if (statement==BEGIN_K) origin_mark=origin_count;
    if (statement==ROLLBACK_K) origin_count=origin_mark;
    const char *outcome=string_field(r,"outcome");
    if (outcome && !strcmp(outcome,"committed")) ++preview.commits;
    preview.result_bytes+=preview_size(r);
    if (preview.result_bytes>RESULT_BYTES) end_preview("LIMIT_EXCEEDED",s->token);
    if (!preview.implicit) ++preview.completed;
    atomic_store(&progress->counts,((uint64_t)preview.commits<<32)|preview.completed);
    atomic_store(&progress->location,0);
    add(preview.results,r);
#ifdef NX_FAULTS
    // Hold a confirmed private generation for an independent tree inspection.
    const char *gate=getenv("NX_PREVIEW_GATE");
    if (gate && json_object_array_length(preview.results)==1) {
        int fd=open(gate,O_WRONLY|O_CREAT|O_EXCL,0600);
        if (fd<0 || dprintf(fd,"%d %d\n",getpid(),getppid())<0 || close(fd))
            end_preview("INTERNAL_ERROR",SIZE_MAX);
        for (int i=0;!access(gate,F_OK);++i) {
            if (i>=1000) end_preview("CANCELLED",SIZE_MAX);
            usleep(10000);
        }
    }
#endif
}
