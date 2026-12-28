// Dedicated single session. The caller supplies the same SQL as to the
// Naxus app. Keep a native result through the end of the timed operation.
#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef unsigned long long U;
U bench_init(void),bench_count(void),bench_rows(void),bench_timed(void);
U bench_key(U,U,U);
void bench_start(void),bench_finish(U),bench_point(U,U);
#ifdef NX_QUICK_POSTGRES
void bench_report_selected(const char *);
#else
void bench_report(void);
#endif
static PGconn *db;
static const char *names[]={"hit","absent","secondary","range","agg","join",
                            "edit","insert","delete","commit4","rollback4","preview","check"};
static int argcnt[]={1,1,1,2,0,1,1,1,1,1,1,1,2};

static void require(int ok) {
    if (!ok) {
        fprintf(stderr,"PostgreSQL benchmark failed: %s\n",PQerrorMessage(db));
        exit(1);
    }
}
static void command(const char *sql) {
    PGresult *r=PQexec(db,sql);
    require(PQresultStatus(r)==PGRES_COMMAND_OK);
    if (!strcmp(sql,"COMMIT")) require(!strcmp(PQcmdStatus(r),"COMMIT"));
    PQclear(r);
}
static PGresult *fetch(int op,unsigned key,unsigned upper) {
    unsigned k=htonl(key),hi=htonl(upper);
    const char *params[]={(const char *)&k,(const char *)&hi};
    const int sizes[]={4,4},formats[]={1,1};
    return PQexecPrepared(db,names[op],argcnt[op],params,sizes,formats,0);
}

// All projected values are non-null integers. Formatting is only for
// independent verification, after all the samples in a block.
static void emit(PGresult *r) {
    require(PQresultStatus(r)==PGRES_TUPLES_OK);
    printf("{\"ok\":true,\"rows\":[");
    for (int i=0;i<PQntuples(r);i++) {
        printf("%s[",i ? "," : "");
        for (int j=0;j<PQnfields(r);j++) {
            require(!PQgetisnull(r,i,j));
            printf("%s%s",j ? "," : "",PQgetvalue(r,i,j));
        }
        printf("]");
    }
    puts("]}");
    PQclear(r);
}
static void sample_usage(int point) {
    if (bench_timed()) return;
    PGresult *r=PQexec(db,"SELECT pg_total_relation_size('items'),"
                       "pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')");
    require(PQresultStatus(r)==PGRES_TUPLES_OK && PQntuples(r)==1);
    printf("%% %s %s\n",PQgetvalue(r,0,0),PQgetvalue(r,0,1));
    PQclear(r);
    bench_point(point,PQbackendPID(db));
}
static void block(int op) {
    U count=bench_count(),used=0;
    PGresult **results=calloc(4*count,sizeof *results);
    require(results!=NULL);
    for (U i=0;i<count;i++) {
        unsigned k[4];
        for (int j=0;j<4;j++) k[j]=bench_key(op,i,j);
        PGresult *r[4];
        int n=1;
        if (op<9) {
            bench_start();
            r[0]=fetch(op,k[0],k[1]);
            bench_finish(op);
        } else {
            n=op==11 ? 2 : 4;
            bench_start();
            command("BEGIN");
            for (int j=0;j<n;j++) {
                r[j]=op==11 && j==1 ? fetch(0,k[0],0) : fetch(op,k[j],0);
                require(PQresultStatus(r[j])==PGRES_TUPLES_OK);
            }
            command(op==9 ? "COMMIT" : "ROLLBACK");
            bench_finish(op);
        }
        for (int j=0;j<n;j++) {
            require(PQresultStatus(r[j])==PGRES_TUPLES_OK);
            if (op>=6) require(PQntuples(r[j])==1);
            if (bench_timed()) results[used++]=r[j];
            else PQclear(r[j]);
        }
        require(PQtransactionStatus(db)==PQTRANS_IDLE);
    }
    for (U i=0;i<used;i++) emit(results[i]);
    free(results);
}
int main(int argc,char **argv) {
    if (argc<22 || bench_init()!=3 || argv[1][0]!='/') return 1;
    db=PQsetdbLogin(argv[1],"55439",NULL,NULL,"postgres","nxbench",NULL);
    require(PQstatus(db)==CONNECTION_OK && !strcmp(PQhost(db),argv[1]));
    char **args=argv+2;
#ifdef NX_QUICK_POSTGRES
    if (argc<23 || !bench_timed() || strncmp(args[0],"--operations=",13)) return 1;
    const char *selected=args[0]+13;
    if (strlen(selected)!=17 || strspn(selected,"01")!=17 || !strchr(selected,'1') ||
        selected[7]!=selected[8] || strspn(selected+12,selected[12]=='1' ? "1" : "0")!=5)
        return 1;
    ++args;
    --argc;
#endif
    for (int t=19;t<argc-2;t++) command(args[t]);
    command("ANALYZE items");
    for (int op=0;op<=12;op++) {
        PGresult *r=PQprepare(db,names[op],args[op==12 ? 18 : op],0,NULL);
        require(PQresultStatus(r)==PGRES_COMMAND_OK);
        PQclear(r);
    }
    sample_usage(0);
    for (int op=0;op<12;op++) {
#ifdef NX_QUICK_POSTGRES
        if (selected[op]=='0') continue;
#endif
        block(op);
        sample_usage(op+1);
    }
    for (U i=0;i<bench_count();i++) {
#ifdef NX_QUICK_POSTGRES
        if (selected[12]=='0') break;
#endif
        for (int op=12;op<17;op++) {
            bench_start();
            PGresult *r=PQexec(db,args[op]);
            bench_finish(op);
            require(PQresultStatus(r)==PGRES_COMMAND_OK);
            PQclear(r);
            if (op==12) command(args[17]);
        }
    }
    sample_usage(13);
    for (U k=0;k<bench_rows()+bench_count();k+=512) emit(fetch(12,k,k+512));
    PGresult *tables=PQexec(db,"SELECT tablename FROM pg_tables WHERE schemaname='public'");
    require(PQresultStatus(tables)==PGRES_TUPLES_OK && PQntuples(tables)==1 &&
            !strcmp(PQgetvalue(tables,0,0),"items"));
    printf("{\"ok\":true,\"rows\":[[\"%s\"]]}\n",PQgetvalue(tables,0,0));
    PQclear(tables);
#ifdef NX_QUICK_POSTGRES
    bench_report_selected(selected);
#else
    bench_report();
#endif
    PQfinish(db);
    return 0;
}
