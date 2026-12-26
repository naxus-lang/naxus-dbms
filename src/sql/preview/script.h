// The same file boundaries serve ordinary -f, preview and client validation.
// Keep comments/whitespace in the SQL span to preserve v5 byte offsets.
enum { SCRIPT_BYTES=1024*1024, SCRIPT_COUNT=1024,
       RESULT_BYTES=MAX_FRAME-2048 };
typedef struct {
    struct scanner lexer;
    size_t start, token;
    unsigned number;
} Script;

static const char *next_statement(Script *s, int single, unsigned limit) {
    struct scanner *p=&s->lexer;
    s->start=p->at;
    int first=0;
    for (;;) {
        int t=lex(p);
        if (!first && t && t!=';') {
            ++s->number;
            s->token=p->start;
            first=t;
            if (limit && s->number>limit) return "LIMIT_EXCEEDED";
            if (single && (t==BEGIN_K || t==COMMIT_K || t==ROLLBACK_K))
                return "EXPLICIT_TRANSACTION";
            if (t=='\\') return "UNSUPPORTED";
        }
        if (t==BAD) { s->token=p->start; return "SYNTAX_ERROR"; }
        if (t==';' || !t) {
            if (first) return p->at-s->start>MAX_SQL ? "LIMIT_EXCEEDED" : NULL;
            s->start=s->token=p->at;
            if (!t) return NULL;
        }
    }
}

static int at_end(const Script *s) { return s->lexer.at==s->start; }
