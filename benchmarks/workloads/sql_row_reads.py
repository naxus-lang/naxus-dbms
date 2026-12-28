"""Attribute a point read without adding traffic to the measured socket."""
from statistics import median

HEADER=["巡","読取単位","標本数","行要求数","受信回数","受信バイト","子の読取回数",
        "ノードヒット","ミス","迂回","pread 回数","送信 µs","受信 µs","行復号等 µs",
        "取消確認 µs","列取得と評価等 µs","結果作成等 µs","その他 µs","全区間 µs",
        "内数 子の処理 µs","内数 子の読取 µs","poll 回数","うちイベントなし",
        "peek 回数","うち入力なし","内数 poll µs","内数 peek µs",
        "単独の世代確認数","世代確認を兼ねた行要求数","世代確認と行取得・評価 µs"]


def install(edit):
    # Parent and child share counters only in this disposable build. One
    # outstanding range, published by the child before flushing its reply.
    edit("session.c",[
        ("static void phase_begin(void) {",r'''
#include <sys/mman.h>
static uint64_t *engine_cost, row_cost[15], row_start, row_receive, row_eval, row_result;
static int measuring_row;
static uint64_t separate, combined_reads;
void report_engine(unsigned long long elapsed,unsigned long long io,unsigned long long reads,
                   unsigned long long hits,unsigned long long misses,unsigned long long bypass,
                   unsigned long long calls) {
    if (!engine_cost) return;
    uint64_t sample[]={elapsed,io,reads,hits,misses,bypass,calls};
    memcpy(engine_cost,sample,sizeof sample);
}
static void phase_begin(void) {
    if (!engine_cost) {
        engine_cost=mmap(NULL,4096,PROT_READ|PROT_WRITE,MAP_ANON|MAP_SHARED,-1,0);
        if (engine_cost==MAP_FAILED) _exit(7);
    }
    memset(engine_cost,0,7*sizeof *engine_cost);
    memset(row_cost,0,sizeof row_cost);
    measuring_row=0;
    separate=combined_reads=0;
    row_eval=row_result=0;'''),
        ("static int poll_client(void) {",r'''
static int measured_poll(struct pollfd *watch,nfds_t count,int timeout) {
    uint64_t t=phase_clock();
    int ret=poll(watch,count,timeout), saved=errno;
    row_cost[13]+=phase_clock()-t;
    ++row_cost[9];
    row_cost[10]+=ret==0;
    errno=saved;
    return ret;
}
static ssize_t measured_recv(int fd,void *buf,size_t size,int flags) {
    uint64_t t=phase_clock();
    ssize_t ret=recv(fd,buf,size,flags);
    int saved=errno;
    row_cost[14]+=phase_clock()-t;
    ++row_cost[11];
    row_cost[12]+=ret<0 && (saved==EAGAIN || saved==EWOULDBLOCK);
    errno=saved;
    return ret;
}
#define poll measured_poll
#define recv measured_recv
static int poll_client(void) {'''),
        ('#include "statement.h"', '#undef poll\n#undef recv\n#include "statement.h"'),
        (r"fputc('\n',out);",r'''
    fprintf(out," %llu",(unsigned long long)phase_cost[6]);
    for (int i=0;i<9;++i) fprintf(out," %llu",(unsigned long long)row_cost[i]);
    for (int i=0;i<7;++i) fprintf(out," %llu",(unsigned long long)engine_cost[i]);
    for (int i=9;i<15;++i) fprintf(out," %llu",(unsigned long long)row_cost[i]);
    fprintf(out," %llu %llu %llu",(unsigned long long)separate,(unsigned long long)combined_reads,
            (unsigned long long)(phase_cost[4]+phase_cost[6]));
    fputc('\n',out);''')])
    edit("storage/bridge.h",[
        ("int status=view_event(VIEW_RESUME);","++separate; int status=view_event(VIEW_RESUME);"),
        ("if (!transfer(link_fd,buf,n+5,1)) return INTERNAL;",r'''
        measuring_row=lo[0]==0x20;
        if (measuring_row && buf[0]==0xf4) ++combined_reads;
        uint64_t sent=phase_clock();
        if (!transfer(link_fd,buf,n+5,1)) return INTERNAL;
        if (measuring_row) { row_cost[3]+=phase_clock()-sent; ++row_cost[0]; }'''),
        ("do got=read(link_fd,range_input,sizeof range_input);",
         "uint64_t t=phase_clock(); do got=read(link_fd,range_input,sizeof range_input);"),
        ("if (got<=0) return 0;",r'''if (got<=0) return 0;
            if (measuring_row) {
                row_cost[4]+=phase_clock()-t;
                ++row_cost[1];
                row_cost[2]+=got;
            }''')])
    edit("catalog/codec.h",[
        ("uint64_t sql_row(void) {",r'''uint64_t sql_row(void) {
    row_start=phase_clock(); row_receive=row_cost[4];'''),
        ("if (!found) return 0;\n    if (found<0 || key_size!=9",
         "if (!found) { row_cost[5]+=phase_clock()-row_start-(row_cost[4]-row_receive); return 0; }\n    if (found<0 || key_size!=9"),
        ("memcpy(previous,fields,sizeof fields);",
         "memcpy(previous,fields,sizeof fields); row_cost[5]+=phase_clock()-row_start-(row_cost[4]-row_receive);")])
    edit("select/sources.h",[
        ("uint64_t sql_poll_query(void) {","uint64_t sql_poll_query(void) { uint64_t start=phase_clock();"),
        ("return poll_client();",r'''int status=poll_client();
    row_eval=phase_clock(); row_cost[6]+=row_eval-start; return status;''')])
    edit("select/output.h",[
        ("if (!row) row=json_object_new_array();",r'''if (!row) {
        row_result=phase_clock();
        row_cost[7]+=row_result-row_eval;
        row=json_object_new_array();
    }'''),
        ("return append_row(r);","int status=append_row(r); row_cost[8]+=phase_clock()-row_result; return status;")])
    edit("../engine/transaction/group.h",[
        ("static U session_next(void) {",r'''
static U row_begin;
extern void report_engine(U,U,U,U,U,U,U);
static U session_next(void) {'''),
        ("else if (mode!=3) exit(2);","else if (mode!=3) exit(2);\n        row_begin=wal_clock();")])
    edit("../engine/wal/tree-wal.h",[
        ("else if (fflush(stdout)) return 7;",r'''else {
        if (session==TX_VIEW && mode==4 && wire[25]==0x20)
            report_engine(wal_clock()-row_begin,times.fetch,reads,times.hits,times.misses,times.bypass,times.calls);
        if (fflush(stdout)) return 7;
    }''')])


def summarize(round_no,mode,rows):
    assert all(len(r)==26 and r[1]==1 and r[2]>=1 and r[3]>0 and r[10]>0 for r in rows)
    assert all(r[23]+r[24]==(mode=="autocommit") and r[25]>=r[0] for r in rows)
    data=[]
    for r in rows:
        other=r[0]-sum(r[4:10])
        assert other>=0 and r[7]>=r[21]+r[22]
        data.append([*r[1:4],*r[12:17],*r[4:10],other,r[0],*r[10:12],*r[17:]])
    cols=list(zip(*data,strict=True))
    yield [round_no,mode,len(rows),*map(sum,cols[:8]),*[median(c)/1000 for c in cols[8:18]],
           *map(sum,cols[18:22]),*[median(c)/1000 for c in cols[22:24]],
           sum(cols[24]),sum(cols[25]),median(cols[26])/1000]
