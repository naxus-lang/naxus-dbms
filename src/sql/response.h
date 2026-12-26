// A response is accepted only for the command and transaction we actually sent.
static int client_tx, dirty;
static Word original_token, original_seq;

static int is_text(Json *obj, const char *name, const char *expected) {
    const char *s=string_field(obj,name);
    return s && !strcmp(s,expected);
}
#include "select/validate.h"
static int valid_rows(Json *r, int64_t expected) {
    Json *cols=get(r,"columns"), *data=get(r,"rows");
    if (!json_object_is_type(cols,json_type_array) || !json_object_is_type(data,json_type_array)) return 0;
    size_t width=json_object_array_length(cols), n=json_object_array_length(data);
    if (!width || width>128 || (expected>=0 && n!=(size_t)expected)) return 0;
    for (size_t i=0;i<width;++i)
        if (!string_field(item(cols,i),"name") || !string_field(item(cols,i),"type")) return 0;
    for (size_t j=0;j<n;++j) {
        Json *line=item(data,j);
        if (!json_object_is_type(line,json_type_array) || json_object_array_length(line)!=width) return 0;
        if (expected>=0) {
            for (size_t i=0;i<width;++i) {
                Json *v=item(line,i);
                if (!is_text(item(cols,i),"type","INTEGER") ||
                    (v && (!json_object_is_type(v,json_type_int) ||
                    json_object_get_int64(v)<INT32_MIN || json_object_get_int64(v)>INT32_MAX))) return 0;
            }
        }
    }
    return 1;
}

static int valid_response(Json *r, const char *id, int kind, struct scanner rest) {
    if (!is_text(r,"id",id) || !json_object_is_type(get(r,"v"),json_type_int) ||
        json_object_get_int64(get(r,"v"))!=protocol ||
        !json_object_is_type(get(r,"ok"),json_type_boolean)) return 0;
    int active=client_tx!=IDLE;
    int commit=kind==COMMIT_K;
    int write=mutating(kind);
    int modifying=write || commit;
    Json *p=NULL;
    int has_plan=json_object_object_get_ex(r,"plan",&p);
    if (has_plan && (kind!=EXPLAIN_K || !json_object_get_boolean(get(r,"ok")))) return 0;
    if (kind==EXPLAIN_K && (get(r,"metadata") || get(r,"indexId"))) return 0;
    if (modifying && (get(r,"metadata") || get(r,"indexId"))) return 0;
    if (!json_object_get_boolean(get(r,"ok"))) {
        Json *e=get(r,"error");
        const char *code=string_field(e,"code");
        if (!code || !*code || !json_object_is_type(get(e,"retryable"),json_type_boolean) ||
            get(r,"command") || get(r,"generation") || get(r,"before") || get(r,"rows") ||
            get(r,"columns") || get(r,"affected")) return 0;
        int unknown=!strcmp(code,"OUTCOME_UNKNOWN");
        if (modifying && (json_object_get_boolean(get(e,"retryable")) ||
            !is_text(r,"outcome",unknown ? "unknown":"not_committed"))) return 0;
        if (unknown) return modifying && (!active || commit);
        if (protocol>=3 && !is_text(r,"tx",active ? "failed":"idle")) return 0;
        if (active) client_tx=FAILED;
        return 1;
    }
    if (get(r,"error") || (client_tx==FAILED && kind!=ROLLBACK_K)) return 0;
    int begin=kind==BEGIN_K, rollback=kind==ROLLBACK_K;
    int remains=begin || (active && !commit && !rollback);
    if (!is_text(r,"tx",remains ? "active":"idle") || (begin && active) ||
        ((commit || rollback) && !active)) return 0;
    const char *cmd=command(kind);
    if (cmd ? !is_text(r,"command",cmd) : get(r,"command")!=NULL) return 0;
    if (kind==EXPLAIN_K && !valid_plan(p)) return 0;
    if (!cmd && !valid_rows(r,-1)) return 0;
    if (protocol==5 && kind==SELECT_K && !valid_select(r)) return 0;
    if (!modifying && (get(r,"before") || get(r,"outcome"))) return 0;
    Word token=0,seq=0;
    Json *g=get(r,"generation");
    if (protocol==5 && (kind==SELECT_K || kind==EXPLAIN_K)) {
        if (get(r,"metadata") || (get(r,"indexId") && !plan_number(r,"indexId",1,UINT32_MAX))) return 0;
        if (!g) {
            int token;
            while ((token=lex(&rest)) && token!=BAD)
                if (token==FROM_K) return 0;
        }
    }
    if (g || modifying || remains) {
        if (!decimal(g,"token",&token) || !decimal(g,"seq",&seq)) return 0;
        if (active && !commit && (token!=original_token || seq!=original_seq)) return 0;
    }
    int changed=commit ? dirty : write;
    int dml=write && !ddl(kind);
    if (dml) {
        Json *count=get(r,"affected");
        int64_t n=json_object_get_int64(count);
        if (!json_object_is_type(count,json_type_int) || n<0 || n>65536) return 0;
        // SET and RETURNING are also legal identifiers. A projection must
        // follow the values, a complete RHS, or a DELETE target/condition.
        int returning=0, tuples=0, previous=kind, t;
        while ((t=lex(&rest))!=0 && t!=BAD) {
            if (t=='(') ++tuples;
            if (t==IDENT && word(&rest,"returning") &&
                (previous==')' || previous==NUMBER || previous==NULL_K || previous==IDENT)) {
                struct scanner look=rest;
                int next=lex(&look);
                if (next==IDENT || next=='*') {
                    returning=1;
                    break;
                }
            }
            previous=t;
        }
        if (kind==INSERT_K && (!n || n!=tuples || (protocol==2 && n!=1))) return 0;
        if (returning ? !valid_rows(r,n) : (get(r,"columns") || get(r,"rows"))) return 0;
        changed=n>0;
    } else if (get(r,"affected") || (cmd && (get(r,"rows") || get(r,"columns")))) return 0;
    if (modifying) {
        if (protocol>=3 && !is_text(r,"outcome",!changed ? "unchanged" :
                                    remains ? "pending":"committed")) return 0;
        if (remains) {
            if (get(r,"before")) return 0;
            if (changed) dirty=1;
        } else {
            Word a,x;
            Json *before=get(r,"before");
            if (!decimal(before,"token",&a) || a!=token || !decimal(before,"seq",&x) ||
                (changed && x==ULLONG_MAX) || seq!=x+changed ||
                (commit && (a!=original_token || x!=original_seq))) return 0;
        }
    }
    if (begin) { original_token=token; original_seq=seq; }
    if (!remains) dirty=0;
    client_tx=remains ? ACTIVE : IDLE;
    return 1;
}
