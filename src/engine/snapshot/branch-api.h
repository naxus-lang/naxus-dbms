#pragma once

// Process-local contract. The SQL session owns an exclusive scratch directory.
// Only its read helper retains the source nodes and their snapshot lock.
typedef struct {
    unsigned long long token, seq, limit;
    unsigned char footer[52];
#ifdef NX_FAULTS
    unsigned long long node_reads, metadata_reads;
#endif
} BranchBase;

enum { BRANCH_BYTES=64*1024*1024 };
unsigned long long bk_branch_initial(void);
int bk_branch_space(int fd, unsigned long long extra);
int bk_branch_pressure(const BranchBase *base, int scratch, unsigned long long growth);
int bk_branch_pin(int source, unsigned long long expected, BranchBase *base);
void bk_branch_unpin(void);
int bk_branch_read(int peer, const BranchBase *base, unsigned long long growth,
                   int (*wait_io)(int,int));
int bk_branch_start(int peer, const BranchBase *base, unsigned long long child,
                    unsigned long long budget);
int bk_branch_alive(void);
typedef struct {
    unsigned long long retired, observed, seq;
} BranchEnd;
int bk_branch_done(BranchEnd *end);
