// Local single-client control. Only connect to the harness's private socket.
#include <libpq-fe.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef unsigned long long U;
void start_sample(void);
void finish_sample(U op);
void snapshot_usage(U point);
static PGconn *db;
static void check(int ok) {
    if (!ok) { fprintf(stderr,"control error: %s\n",PQerrorMessage(db)); exit(1); }
}
static void sql(const char *query) {
    PGresult *r=PQexec(db,query);
    check(PQresultStatus(r)==PGRES_COMMAND_OK);
    PQclear(r);
}
static void prepare(const char *name,const char *query) {
    PGresult *r=PQprepare(db,name,query,0,NULL);
    check(PQresultStatus(r)==PGRES_COMMAND_OK);
    PQclear(r);
}
static PGresult *query(const char *name,unsigned char *a,unsigned char *b,int size) {
    const char *params[]={(char *)a,(char *)b};
    int lengths[]={2,size}, formats[]={1,1};
    return PQexecPrepared(db,name,b ? 2 : 1,params,lengths,formats,1);
}
static void changed(PGresult *r) {
    check(PQresultStatus(r)==PGRES_COMMAND_OK && !strcmp(PQcmdTuples(r),"1"));
    PQclear(r);
}
static void valid(PGresult *r,int i,int col,int value) {
    check(PQgetlength(r,i,col)==32);
    unsigned char *v=(unsigned char *)PQgetvalue(r,i,col);
    check(v[0]==value);
    for (int j=1;j<32;j++) check(v[j]==j);
}
static void verify(int value,int first) {
    unsigned char lo[]={0,0}, hi[]={255,255};
    PGresult *r=query("scan",lo,hi,2);
    check(PQresultStatus(r)==PGRES_TUPLES_OK && PQntuples(r)==258);
    for (int i=0;i<258;i++) {
        unsigned char *k=(unsigned char *)PQgetvalue(r,i,0);
        check(PQgetlength(r,i,0)==2 && k[0]==(i>=256) &&
              k[1]==(i<256 ? i : first+i-256));
        valid(r,i,1,i<256 ? value : 8);
    }
    PQclear(r);
}
static void swap_refs(int i,unsigned char *value,int cancel) {
    unsigned char key[]={1,2*(i%2)};
    sql("BEGIN");
    changed(query("del",key,NULL,0));
    key[1]++;
    changed(query("del",key,NULL,0));
    key[1]=2*(1-i%2);
    changed(query("put",key,value,32));
    key[1]++;
    changed(query("put",key,value,32));
    sql(cancel ? "ROLLBACK" : "COMMIT");
}
static void sample(int point) {
    PGresult *r=PQexec(db,"SELECT pg_total_relation_size('kv')");
    check(PQresultStatus(r)==PGRES_TUPLES_OK);
    printf("relation %s\n",PQgetvalue(r,0,0));
    PQclear(r);
    snapshot_usage(point);
}
int main(int argc,char **argv) {
    if (argc!=2 || argv[1][0]!='/') return 1;
    db=PQsetdbLogin(argv[1],"5432",NULL,NULL,"postgres","postgres",NULL);
    check(PQstatus(db)==CONNECTION_OK && !strcmp(PQhost(db),argv[1]));
    PGresult *settings=PQexec(db,"SELECT current_setting('fsync'),current_setting('synchronous_commit'),current_setting('full_page_writes')");
    check(PQresultStatus(settings)==PGRES_TUPLES_OK);
    for (int i=0;i<3;i++) check(!strcmp(PQgetvalue(settings,0,i),"on"));
    PQclear(settings);
    snapshot_usage(0);
    sql("CREATE TABLE kv(k bytea PRIMARY KEY,v bytea NOT NULL)");
    prepare("get","SELECT v FROM kv WHERE k=$1");
    prepare("scan","SELECT k,v FROM kv WHERE k BETWEEN $1 AND $2 ORDER BY k");
    prepare("put","INSERT INTO kv VALUES($1,$2)");
    prepare("edit","UPDATE kv SET v=$2 WHERE k=$1");
    prepare("del","DELETE FROM kv WHERE k=$1");
    unsigned char k[2]={0},hi[2]={0},v[32]={8},extra[]={2,0};
    for (int i=1;i<32;i++) v[i]=i;
    for (int i=0;i<258;i++) {
        k[0]=i/256; k[1]=i%256;
        changed(query("put",k,v,32));
    }
    k[0]=0;
    swap_refs(0,v,1);
    verify(8,0);
    sample(1);
    for (int phase=0;phase<3;phase++) {
        int n=phase ? 256 : 16, expected=phase==2 ? 42 : 8;
        for (int i=0;i<n;i++) {
            k[1]=i*73%256;
            start_sample();
            PGresult *r=query("get",k,NULL,0);
            finish_sample(0);
            check(PQresultStatus(r)==PGRES_TUPLES_OK && PQntuples(r)==1);
            valid(r,0,0,expected);
            PQclear(r);
        }
        sample(2+5*phase);
        for (int i=0;i<n;i++) {
            k[1]=i*73%241; hi[1]=k[1]+15;
            start_sample();
            PGresult *r=query("scan",k,hi,2);
            finish_sample(1);
            check(PQresultStatus(r)==PGRES_TUPLES_OK && PQntuples(r)==16);
            for (int j=0;j<16;j++) {
                unsigned char *key=(unsigned char *)PQgetvalue(r,j,0);
                check(PQgetlength(r,j,0)==2 && !key[0] && key[1]==k[1]+j);
                valid(r,j,1,expected);
            }
            PQclear(r);
        }
        sample(3+5*phase);
        if (phase) v[0]=41+phase;
        for (int i=0;i<n;i++) {
            k[1]=i*73%256;
            start_sample();
            PGresult *r=query("edit",k,v,32);
            finish_sample(2);
            changed(r);
        }
        sample(4+5*phase);
        int value=v[0];
        v[0]=8;
        for (int i=0;i<n;i++) {
            start_sample();
            PGresult *r=query("put",extra,v,32);
            finish_sample(3);
            changed(r);
            start_sample();
            r=query("del",extra,NULL,0);
            finish_sample(4);
            changed(r);
        }
        sample(5+5*phase);
        for (int i=0;i<n;i++) {
            start_sample();
            swap_refs(i,v,0);
            finish_sample(5);
            if (!i) verify(value,2);
        }
        sample(6+5*phase);
        verify(value,0);
    }
    PQfinish(db);
    snapshot_usage(17);
    return 0;
}
