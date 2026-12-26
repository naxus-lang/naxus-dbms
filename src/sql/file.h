// Validate locally before sending any preview frames. A malformed file
// should not look like a lost response after submitting an operation.
static int script_utf8(const char *text) {
    const unsigned char *p=(const unsigned char *)text;
    while (*p) {
        unsigned c=*p++;
        if (c<0x80) continue;
        if (c<0xc2 || c>0xf4 || (c==0xe0 && *p<0xa0) || (c==0xed && *p>=0xa0) ||
            (c==0xf0 && *p<0x90) || (c==0xf4 && *p>=0x90)) return 0;
        int extra=c<0xe0 ? 1 : c<0xf0 ? 2 : 3;
        while (extra--) if ((*p++&0xc0)!=0x80) return 0;
    }
    return 1;
}

// Read once, including -f -. The preflight and execution passes use exactly
// the same bytes, even if a named file is replaced while the session runs.
static char *read_script(const char *path, int sandbox, int *too_big) {
    FILE *f=!strcmp(path,"-") ? stdin : fopen(path,"rb");
    if (!f) return NULL;
    size_t n=0, capacity=8192;
    char *text=malloc(capacity);
    while (text) {
        size_t got=fread(text+n,1,capacity-n-1,f);
        if (ferror(f) || memchr(text+n,0,got)) break;
        n+=got;
        if (sandbox && n>SCRIPT_BYTES) { *too_big=1; break; }
        if (feof(f)) {
            text[n]=0;
            if (sandbox && !script_utf8(text)) break;
            if (f!=stdin) fclose(f);
            return text;
        }
        if (capacity>SIZE_MAX/2) break;
        capacity*=2;
        if (sandbox && capacity>SCRIPT_BYTES+2) capacity=SCRIPT_BYTES+2;
        char *more=realloc(text,capacity);
        if (!more) break;
        text=more;
    }
    free(text);
    if (f!=stdin) fclose(f);
    return NULL;
}

static int file_statements(char *script, int preflight) {
    Script s={.lexer.s=script};
    for (;;) {
        const char *error=next_statement(&s,preflight,0);
        file_statement=s.number;
        if (error) return display(response(NULL,error));
        if (at_end(&s)) return 0;
        if (!preflight) {
            char saved=script[s.lexer.at];
            script[s.lexer.at]=0;
            int status=execute(script+s.start);
            script[s.lexer.at]=saved;
            if (status) return status;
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
