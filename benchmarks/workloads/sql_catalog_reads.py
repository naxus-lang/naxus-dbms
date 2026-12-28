"""Time actual socket calls in a disposable server, including short reads."""
from statistics import median

TARGETS=("管理情報","表名","列定義","索引・制約")
HEADER=["巡","読取単位","標本数","対象","要求数","受信回数","受信バイト",
        "送信 µs","受信 µs","送受信合計 µs","計画区間 µs","その他 µs","全区間 µs"]


def install(edit):
    edit("session.c",[
        ("static void phase_begin(void) {",r'''
static uint64_t catalog_calls[4][5], plan_start, plan_end;
static int catalog_part;
static void phase_begin(void) {
    memset(catalog_calls,0,sizeof catalog_calls);
    catalog_part=-1;
    plan_start=plan_end=0;'''),
        (r"fputc('\n',out);",r'''
    fprintf(out," %llu %llu",(unsigned long long)phase_cost[5],
            (unsigned long long)(plan_end-plan_start));
    for (int i=0;i<4;++i) for (int j=0;j<5;++j)
        fprintf(out," %llu",(unsigned long long)catalog_calls[i][j]);
    fputc('\n',out);''')])
    edit("select/sources.h",[
        ("void sql_bound(void) {", "void sql_bound(void) { plan_start=phase_clock();")])
    edit("select/workspace.h",[
        ("uint64_t aggregates,uint64_t join) {",
         "uint64_t aggregates,uint64_t join) { plan_end=phase_clock();")])
    edit("storage/bridge.h",[
        ("transfer(link_fd,buf,n+5,1)", "catalog_send(lo[0],buf,n+5)"),
        ("static int range_read(unsigned char *out,size_t n) {",r'''
static int catalog_send(unsigned char tag,unsigned char *buf,size_t len) {
    catalog_part=tag>=0x10 && tag<=0x13 ? (int)tag-0x10 : -1;
    uint64_t start=phase_clock();
    if (!transfer(link_fd,buf,len,1)) return 0;
    if (catalog_part>=0) {
        catalog_calls[catalog_part][3]+=phase_clock()-start;
        ++catalog_calls[catalog_part][0];
    }
    return 1;
}
static int range_read(unsigned char *out,size_t n) {'''),
        ("do got=read(link_fd,range_input,sizeof range_input);",
         "uint64_t start=phase_clock(); do got=read(link_fd,range_input,sizeof range_input);"),
        ("if (got<=0) return 0;",r'''if (got<=0) return 0;
            if (catalog_part>=0) {
                catalog_calls[catalog_part][4]+=phase_clock()-start;
                ++catalog_calls[catalog_part][1];
                catalog_calls[catalog_part][2]+=got;
            }''')])


def summarize(round_no,mode,rows):
    assert all(len(r)==22 and 0<=r[1]<=r[0] for r in rows)
    for i,name in enumerate((*TARGETS,"全体")):
        detail=[r[2+i*5:7+i*5] if i<4 else [sum(r[2+j::5]) for j in range(5)] for r in rows]
        cols=list(zip(*detail,strict=True))
        elapsed=[r[3]+r[4] for r in detail]
        extra=["","",""]
        if i==4:
            other=[r[0]-r[1]-t for r,t in zip(rows,elapsed,strict=True)]
            assert min(other)>=0
            extra=[median(col)/1000 for col in ([r[1] for r in rows],other,[r[0] for r in rows])]
        yield [round_no,mode,len(rows),name,*map(sum,cols[:3]),
               *[median(c)/1000 for c in (*cols[3:],elapsed)],*extra]
