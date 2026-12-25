// One local SQL session per worker. No storage files are opened here.
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>
#include <json-c/json.h>
#include "naxus_string.h"
#include "scanner.h"


extern const NaxusString *nx_process_arg(int64_t);
typedef struct json_object Json;
#define put json_object_object_add
#define get json_object_object_get
#define str json_object_new_string
#define add json_object_array_add
#define item json_object_array_get_idx
enum { MAX_SQL=8192, MAX_FRAME=65536, KEY=32 };
static int channel;
static unsigned char secret[KEY];
static Json *request, *columns, *row;

static int transfer(int fd, void *buf, size_t n, int send) {
    unsigned char *p=buf;
    while (n) {
        ssize_t r=send ? write(fd,p,n) : read(fd,p,n);
        if (r<0 && errno==EINTR) continue;
        if (r<=0) return 0;
        p+=r;
        n-=r;
    }
    return 1;
}

static int send_json(Json *obj) {
    const char *data=json_object_to_json_string_ext(obj,JSON_C_TO_STRING_PLAIN);
    uint32_t n=strlen(data), h=htonl(n);
    return n<=MAX_FRAME && transfer(channel,&h,4,1) && transfer(channel,(void *)data,n,1);
}

static Json *receive_json(void) {
    uint32_t h;
    char data[MAX_FRAME+1];
    if (!transfer(channel,&h,4,0)) return NULL;
    uint32_t n=ntohl(h);
    if (!n || n>MAX_FRAME || !transfer(channel,data,n,0) || memchr(data,0,n)) return NULL;
    data[n]=0;
    struct json_tokener *t=json_tokener_new_ex(12);
    json_tokener_set_flags(t,JSON_TOKENER_STRICT|JSON_TOKENER_VALIDATE_UTF8);
    Json *obj=json_tokener_parse_ex(t,data,n+1);
    json_tokener_free(t);
    if (!json_object_is_type(obj,json_type_object)) {
        json_object_put(obj);
        return NULL;
    }
    return obj;
}

static const char *string_field(Json *obj, const char *key) {
    Json *v=get(obj,key);
    if (!json_object_is_type(v,json_type_string)) return NULL;
    const char *s=json_object_get_string(v);
    return strlen(s)==(size_t)json_object_get_string_len(v) ? s : NULL;
}

static Json *response(const char *id, const char *code) {
    Json *r=json_object_new_object();
    put(r,"v",json_object_new_int(1));
    if (id) put(r,"id",str(id));
    put(r,"ok",json_object_new_boolean(!code));
    if (code) {
        Json *e=json_object_new_object();
        put(e,"code",str(code));
        put(e,"retryable",json_object_new_boolean(!strcmp(code,"TRANSPORT_ERROR")));
        put(r,"error",e);
    }
    return r;
}

static int reply(Json *r) {
    int ok=send_json(r);
    json_object_put(r);
    return ok;
}

void sql_column(uint64_t biased) {
    Json *c=json_object_new_object();
    const char *name=labels[json_object_array_length(row)];
    put(c,"name",str(*name ? name : "?column?"));
    put(c,"type",str("INTEGER"));
    add(columns,c);
    add(row,json_object_new_int64((int64_t)biased-2147483648LL));
}

uint64_t sql_next(void) {
    while ((request=receive_json())) {
        const char *id=string_field(request,"id"), *op=string_field(request,"op");
        const char *sql=string_field(request,"sql");
        Json *v=get(request,"v");
        const char *error=NULL;
        if (!id || !*id || strlen(id)>64 || !op || !json_object_is_type(v,json_type_int))
            error="INVALID_INPUT";
        else if (json_object_get_int64(v)!=1 || strcmp(op,"execute")) error="UNSUPPORTED";
        else if (!sql || json_object_object_length(request)!=4) error="INVALID_INPUT";
        else if (strlen(sql)>MAX_SQL) error="LIMIT_EXCEEDED";
        if (error) {
            int ok=reply(response(id && strlen(id)<=64 ? id : NULL,error));
            json_object_put(request);
            if (!ok) break;
            continue;
        }
        columns=json_object_new_array();
        row=json_object_new_array();
        label=0;
        memset(labels,0,sizeof labels);
        scan=(struct scanner){.s=sql};
        sql_advance();
        return 1;
    }
    return 0;
}

void sql_finish(uint64_t code) {
    static const char *errors[]={NULL,"SYNTAX_ERROR","UNSUPPORTED","LIMIT_EXCEEDED",
                                 "NUMERIC_OUT_OF_RANGE","DIVISION_BY_ZERO"};
    Json *r=response(string_field(request,"id"),errors[code]);
    if (code) {
        if (code<=3) put(get(r,"error"),"byteOffset",json_object_new_int64(scan.start));
        json_object_put(columns);
        json_object_put(row);
    } else {
        Json *rows=json_object_new_array();
        add(rows,row);
        put(r,"columns",columns);
        put(r,"rows",rows);
        put(r,"tx",str("idle"));
    }
    json_object_put(request);
    if (!reply(r)) exit(1);
}

static int serve(int fd, struct sockaddr_un *a) {
    int lock=open(".sql.lock",O_CREAT|O_RDWR|O_NOFOLLOW,0600);
    if (lock<0 || flock(lock,LOCK_EX|LOCK_NB)) return 1;
    struct stat st;
    if (!lstat(a->sun_path,&st) && S_ISSOCK(st.st_mode)) unlink(a->sun_path);
    umask(077);
    if (bind(fd,(struct sockaddr *)a,sizeof *a) || listen(fd,8)) {
        perror("sql.sock");
        return 1;
    }
    int workers=0;
    for (;;) {
        while (workers) {
            pid_t done=waitpid(-1,NULL,workers>=8 ? 0 : WNOHANG);
            if (done<0 && errno==EINTR) continue;
            if (done<0) return 1;
            if (!done) break;
            --workers;
        }
        channel=accept(fd,NULL,NULL);
        if (channel<0) {
            if (errno==EINTR) continue;
            return 1;
        }
        pid_t child=fork();
        if (!child) break;
        close(channel);
        if (child>0) ++workers;
    }
    close(fd);
    close(lock);
    struct timeval timeout={60,0};
    if (setsockopt(channel,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout) ||
        setsockopt(channel,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout)) return 1;
    unsigned char supplied[KEY];
    if (!transfer(channel,supplied,KEY,0)) return 1;
    unsigned diff=0;
    for (int i=0;i<KEY;++i) diff|=supplied[i]^secret[i];
    if (diff) {
        reply(response(NULL,"AUTH_FAILED"));
        return 1;
    }
    if (!reply(response(NULL,NULL))) return 1;
    return 2;
}

#include "client.h"
