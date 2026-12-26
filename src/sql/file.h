// Read once, including -f -. The preflight and execution passes use exactly
// the same bytes, even if a named file is replaced while the session runs.
static char *read_script(const char *path) {
    FILE *f=!strcmp(path,"-") ? stdin : fopen(path,"rb");
    if (!f) return NULL;
    size_t n=0, capacity=8192;
    char *text=malloc(capacity);
    while (text) {
        size_t got=fread(text+n,1,capacity-n-1,f);
        if (ferror(f) || memchr(text+n,0,got)) break;
        n+=got;
        if (feof(f)) {
            text[n]=0;
            if (f!=stdin) fclose(f);
            return text;
        }
        if (capacity>SIZE_MAX/2) break;
        char *more=realloc(text,capacity*=2);
        if (!more) break;
        text=more;
    }
    free(text);
    if (f!=stdin) fclose(f);
    return NULL;
}

static int file_statements(char *script, int preflight) {
    struct scanner p={.s=script};
    size_t start=0;
    int first=0;
    file_statement=0;
    for (;;) {
        int t=lex(&p);
        if (t==BAD) {
            if (!first) ++file_statement;
            return display(response(NULL,"SYNTAX_ERROR"));
        }
        if (!first && t && t!=';') {
            ++file_statement;
            first=t;
            if (preflight && (t==BEGIN_K || t==COMMIT_K || t==ROLLBACK_K))
                return display(response(NULL,"EXPLICIT_TRANSACTION"));
            if (t=='\\') return display(response(NULL,"UNSUPPORTED"));
        }
        if (t==';' || !t) {
            if (first) {
                if (p.at-start>MAX_SQL) return display(response(NULL,"LIMIT_EXCEEDED"));
                if (!preflight) {
                    char saved=script[p.at];
                    script[p.at]=0;
                    int status=execute(script+start);
                    script[p.at]=saved;
                    if (status) return status;
                }
            }
            if (!t) return 0;
            start=p.at;
            first=0;
        }
    }
}

static int run_file(char *script, int single) {
    file_mode=1;
    if (single) {
        int status=file_statements(script,1);
        if (status) return status;
        implicit=1;
        file_statement=0;
        status=execute("BEGIN");
        if (status) return status;
        implicit=0;
    }
    int status=file_statements(script,0);
    // On any error, closing the connection discards uncommitted work. In
    // particular, do not send a follow-up command after an ambiguous reply.
    if (status) return status;
    if (single) {
        ++file_statement;
        implicit=1;
        return execute("COMMIT");
    }
    if (client_tx!=IDLE) return display(response(NULL,"UNFINISHED_TRANSACTION"));
    return 0;
}
