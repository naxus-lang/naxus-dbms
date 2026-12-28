// The values live for one synchronous call. INTEGER is biased by 2^31.
// The SQL string, token offsets and syntax always remain the caller's own.
uint64_t esql_bind(SqlCall *c,uint64_t value) {
    if (c==&blocked) return BUSY;
    if (c->input_error) return c->input_error;
    if (c->count==MAX_PARAMETERS) return c->input_error=LIMIT;
    if (value>SQL_NULL) return c->input_error=4;
    c->values[c->count++]=value;
    return 0;
}

// Called immediately after the '$'. Require a canonical one-based index.
static unsigned slot(struct scanner *p) {
    const unsigned char *s=(const unsigned char *)p->s;
    if (p->start && (isalnum(s[p->start-1]) || s[p->start-1]=='_')) return 0;
    if (s[p->at]<'1' || s[p->at]>'9') return 0;
    unsigned n=0;
    do {
        n=n*10+s[p->at++]-'0';
        if (n>MAX_PARAMETERS) return 0;
    } while (isdigit(s[p->at]));
    if (isalpha(s[p->at]) || s[p->at]=='_' || s[p->at]=='$') return 0;
    return n;
}

// Reject missing, unused or gapped parameters before even a single write.
// Use the SQL lexer so quoted text and comments never claim a slot.
static int valid_parameters(SqlCall *c) {
    if (!c->count && !strchr(c->text,'$')) return 1;
    struct scanner p={.s=c->text};
    int first=lex(&p);
    for (int token=first;token && token!=BAD;token=lex(&p)) {
        if (token!='$') continue;
        if (first!=SELECT_K && first!=EXPLAIN_K && first!=INSERT_K &&
            first!=UPDATE_K && first!=DELETE_K) return 0;
        unsigned n=slot(&p);
        if (!n || n>c->count) return 0;
        if (!c->referenced[n-1]) { c->referenced[n-1]=1; ++c->used; }
    }
    // A preview shares a single binding list across all its steps.
    return esql_is_preview() || c->used==c->count;
}

// Only value productions call this hook. It cannot turn a parameter into
// an identifier, an operator or an SQL keyword.
uint64_t sql_argument(void) {
    if (scan.kind!='$') return NO_DEFAULT;
    unsigned n=slot(&scan);
    if (!n || n>active_call.count) return NO_DEFAULT;
    sql_advance();
    return active_call.values[n-1];
}
