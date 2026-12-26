// Byte offsets are relative to the original UTF-8 statement.
enum { SELECT_K=256, NUMBER, IDENT, AS_K, FROM_K, OTHER_SQL, BAD,
       CREATE_K, TABLE_K, INSERT_K, INTO_K, VALUES_K, INTEGER_K, PRIMARY_K,
       KEY_K, NOT_K, NULL_K, WHERE_K, LIST_K, DESCRIBE_K, TOO_LONG,
       UPDATE_K, DELETE_K, BEGIN_K, COMMIT_K, ROLLBACK_K, ALTER_K, DROP_K, CREATE_INDEX_K, DROP_INDEX_K, INDEXES_K };
static int protocol=2;
struct scanner {
    const char *s;
    size_t at, start;
    int kind;
    uint64_t value;
};
static struct scanner scan;
static char labels[128][64];
static int label;

static int word(struct scanner *p, const char *name) {
    size_t n=p->at-p->start;
    return strlen(name)==n && !strncasecmp(p->s+p->start,name,n);
}

static int lex(struct scanner *p) {
    const char *s=p->s;
    for (;;) {
        while (isspace((unsigned char)s[p->at])) ++p->at;
        p->start=p->at;
        if (!strncmp(s+p->at,"--",2)) {
            p->at+=strcspn(s+p->at,"\n");
        } else if (!strncmp(s+p->at,"/*",2)) {
            const char *end=strstr(s+p->at+2,"*/");
            if (!end) return BAD;
            p->at=end-s+2;
        } else break;
    }
    unsigned char c=s[p->at];
    if (!c) return 0;
    ++p->at;
    if (isdigit(c)) {
        p->value=c-'0';
        while (isdigit((unsigned char)s[p->at])) {
            if (p->value<=INT32_MAX) p->value=p->value*10+s[p->at]-'0';
            ++p->at;
        }
        return NUMBER;
    }
    if (isalpha(c) || c=='_') {
        while (isalnum((unsigned char)s[p->at]) || s[p->at]=='_') ++p->at;
        if (word(p,"select")) return SELECT_K;
        if (word(p,"as")) return AS_K;
        if (word(p,"from")) return FROM_K;
        if (protocol>=4) {
            if (word(p,"alter")) return ALTER_K;
            if (word(p,"drop")) return DROP_K;
        }
        if (protocol>=3) {
            const char *more[]={"update","delete","begin","commit","rollback",NULL};
            for (int i=0;more[i];++i) if (word(p,more[i])) return UPDATE_K+i;
        }
        if (protocol>=2) {
            const char *words[]={"create","table","insert","into","values","integer",
                                 "primary","key","not","null","where",NULL};
            for (int i=0;words[i];++i) if (word(p,words[i])) return CREATE_K+i;
        }
        const char *other[]={"create","alter","drop","insert","update","delete","explain",
                             "begin","commit","rollback",NULL};
        for (int i=0;other[i];++i) if (word(p,other[i])) return OTHER_SQL;
        return p->at-p->start<64 ? IDENT : TOO_LONG;
    }
    if (c=='\'' || c=='"') {
        while (s[p->at]) {
            if (s[p->at++]==c) {
                if (s[p->at]!=c) return OTHER_SQL;
                ++p->at;
            }
        }
        return BAD;
    }
    return c;
}

uint64_t sql_token(void) { return scan.kind; }
uint64_t sql_number(void) { return scan.value; }
void sql_advance(void) {
    int prev=scan.kind;
    if (prev==',') ++label;
    scan.kind=lex(&scan);
    if (prev==AS_K && scan.kind==IDENT && label<128) {
        size_t n=scan.at-scan.start;
        for (size_t i=0;i<n;++i) labels[label][i]=tolower((unsigned char)scan.s[scan.start+i]);
        labels[label][n]=0;
    }
}

// Names are interned only for the lifetime of a single request.
static char names[260][64];
static unsigned name_count;
static unsigned intern(const unsigned char *s, size_t n) {
    if (!n || n>=64 || (!isalpha(s[0]) && s[0]!='_')) return 0;
    char text[64];
    for (size_t i=0;i<n;++i) {
        if (!isalnum(s[i]) && s[i]!='_') return 0;
        text[i]=(char)tolower(s[i]);
    }
    text[n]=0;
    for (unsigned i=1;i<=name_count;++i) if (!strcmp(text,names[i])) return i;
    if (name_count+1>=sizeof names/sizeof *names) return 0;
    strcpy(names[++name_count],text);
    return name_count;
}
uint64_t sql_name(void) {
    if (scan.kind!=IDENT) return 0;
    unsigned name=intern((const unsigned char *)scan.s+scan.start,scan.at-scan.start);
    sql_advance();
    return name;
}
uint64_t sql_peek(void) {
    struct scanner p=scan;
    return lex(&p);
}

// Contextual keywords keep previously valid column and table names usable.
// 0 SET, 1 RETURNING, 2 COLUMN, 3 ADD, 4 RENAME, 5 TO, 6 DEFAULT,
// 7 INDEX, 8 ON, 9 CONSTRAINT, 10 UNIQUE, 11 CHECK, 12 FOREIGN,
// 13 REFERENCES, 14 RESTRICT, 15 IS.
uint64_t sql_keyword(uint64_t which) {
    static const char *words[]={"set","returning","column","add","rename","to","default",
        "index","on","constraint","unique","check","foreign","references","restrict","is"};
    if (protocol<(which<2 ? 3 : 4) || which>=sizeof words/sizeof *words ||
        scan.kind!=IDENT || !word(&scan,words[which])) return 0;
    sql_advance();
    return 1;
}

static int command_kind(struct scanner s) {
    int kind=s.kind;
    if (protocol>=4 && (kind==CREATE_K || kind==DROP_K) && lex(&s)==IDENT && word(&s,"index"))
        return kind==CREATE_K ? CREATE_INDEX_K : DROP_INDEX_K;
    return kind;
}
