"""Extra probes for the parent-side check_head call in a disposable SQL build."""
from statistics import median

FILES=("tree.nxb","nodes","wal.d","wal.d/a","wal.d/b")
STEPS=("openat","所有者・種類・権限等","read","close")
HEADER=["巡","読取単位","標本数","対象","openat 回数","所有者等の検査回数","read 回数","close 回数",
        *[s+" µs" for s in STEPS],"4区間の合計 µs","check_head 全体 µs"]


def install(edit):
    # Count only real reads: read_file(..., NULL, 0, ...) just checks the FD.
    edit("session.c",[
        ("static void phase_begin(void) {",r'''
static uint64_t checks[5][8], check_total;
static void measured(int file,int step,uint64_t start) {
    checks[file][step+4]+=phase_clock()-start;
    ++checks[file][step];
}
static void phase_begin(void) {
    memset(checks,0,sizeof checks);
    check_total=0;'''),
        (r"fputc('\n',out);",r'''
    fprintf(out," %llu",(unsigned long long)check_total);
    for (int f=0;f<5;++f) for (int j=0;j<8;++j)
        fprintf(out," %llu",(unsigned long long)checks[f][j]);
    fputc('\n',out);''')])
    edit("storage/bridge.h",[
        ("return inspect_head(data_fd,isolated,creating,&db_token);",'''
    uint64_t start=phase_clock();
    int result=inspect_head(data_fd,isolated,creating,&db_token);
    check_total+=phase_clock()-start;
    return result;''')])
    edit("storage/layout.h",[
        ("int f=openat(dir,name,O_RDONLY",'''
    int file=!strcmp(name,"tree.nxb") ? 0 : !strcmp(name,"a") ? 3 : !strcmp(name,"b") ? 4 : 1;
    uint64_t stamp=phase_clock();
    int f=openat(dir,name,O_RDONLY'''),
        ("if (f<0) return 0;\n    char extra;",'''measured(file,0,stamp);
    if (f<0) return 0;
    char extra;
    stamp=phase_clock();'''),
        ("int ok=owned(f,0) && file_bytes(f,out,n,0) && (!exact || read(f,&extra,1)==0);",
         '''int ok=owned(f,0);
    measured(file,1,stamp);
    if (ok && n) {
        stamp=phase_clock();
        ok=file_bytes(f,out,n,0) && (!exact || read(f,&extra,1)==0);
        measured(file,2,stamp);
    }
    stamp=phase_clock();'''),
        ("return !close(f) && ok;",'''int done=!close(f);
    measured(file,3,stamp);
    return done && ok;'''),
        ('int logs=openat(data,"wal.d"', 'uint64_t stamp=phase_clock(); int logs=openat(data,"wal.d"'),
        ("if (logs<0) return fresh", "measured(2,0,stamp); if (logs<0) return fresh"),
        ("int ok=owned(logs,1) && read_file",'''stamp=phase_clock();
    int valid=owned(logs,1);
    measured(2,1,stamp);
    int ok=valid && read_file'''),
        ("return !close(logs) && ok;",'''stamp=phase_clock();
    int done=!close(logs);
    measured(2,3,stamp);
    return done && ok;''')])


def summarize(round_no,mode,rows):
    assert all(len(r)==41 for r in rows)
    for i,name in enumerate((*FILES,"全体")):
        samples=[r[1+i*8:9+i*8] if i<5 else [sum(r[1+j::8]) for j in range(8)] for r in rows]
        cols=list(zip(*samples,strict=True))
        yield [round_no,mode,len(rows),name,*map(sum,cols[:4]),
               *[median(c)/1000 for c in cols[4:]],median(sum(r[4:]) for r in samples)/1000,
               median(r[0] for r in rows)/1000 if i==5 else ""]
