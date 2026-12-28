// Count actual lock requests in the storage translation unit. The observer
// opens its own descriptors so it cannot inherit the writer's flock.
#include <assert.h>
#include <errno.h>
#include <sys/file.h>

static int record_fd=-1, directory_fd=-1;
static unsigned wal_acquires, wal_releases, dir_acquires, dir_releases;
static int observed_flock(int fd,int op) {
    if (fd==record_fd || fd==directory_fd) {
        assert(op==LOCK_UN || op==(LOCK_EX|LOCK_NB));
        if (fd==record_fd) {
            if (op==LOCK_UN) ++wal_releases;
            else ++wal_acquires;
        } else {
            if (op==LOCK_UN) ++dir_releases;
            else ++dir_acquires;
        }
    }
    return flock(fd,op);
}
#define flock(fd,op) observed_flock((fd),(op))
#include "src/platform/common/io.c"
#undef flock

// These two callbacks normally come from the connection worker.
int sql_writer(void) { return 1; }
int sql_writer_pending(SqlRoot *root,int fd,int written) {
    assert(!written && fd==record_fd);
    assert(!fstat(fd,&root->record) && !fstat(directory_fd,&root->logs));
    return directory_fd;
}

static void held(int observer) {
    assert(flock(observer,LOCK_SH|LOCK_NB)<0 && errno==EWOULDBLOCK);
}

static void released(int observer) {
    assert(!flock(observer,LOCK_SH|LOCK_NB));
    assert(!flock(observer,LOCK_UN));
}

int main(void) {
    char path[]=".sql-slot.XXXXXX";
    assert(mkdtemp(path));
    directory_fd=open(path,O_RDONLY|O_DIRECTORY);
    int other_dir=open(path,O_RDONLY|O_DIRECTORY);
    assert(directory_fd>=0 && other_dir>=0);
    record_fd=openat(directory_fd,"a",O_CREAT|O_EXCL|O_RDWR,0600);
    int observer=openat(other_dir,"a",O_RDONLY);
    assert(record_fd>=0 && observer>=0);
    sql_latest_open();
    assert(latest);
    batch_edit=1;
    token=11;
    Span span={0};
    unsigned char data[SQL_BATCH_MAX]={0};
    active=generations;
    *active=(Generation){.fd=record_fd,.bytes=data,.spans=&span,.ranges=1};
    for (seq=1;seq<SQL_BATCH_MAX;seq++) {
        group_start=active->length;
        data[group_start]=(unsigned char)seq;
        span.length=size=active->length=active->log_bytes=seq;
        assert(write(record_fd,data+group_start,1)==1);
        assert(sql_defer_batch());
        assert(pending_seq==seq && batch_fd==record_fd);
        assert(atomic_load(&latest->available)==seq && latest->root.seq==seq);
        assert(!memcmp(latest->bytes,data,seq));
        held(observer);
        released(other_dir);
        assert(!wal_releases && dir_acquires==seq && dir_releases==seq);
        assert(wal_acquires==1);
        if (seq==1) {
            // The existing WAL lock does not waive either shared slot limit.
            ++seq;
            active->length=CHUNK+1;
            assert(!sql_defer_batch());
            active->length=1;
            active->ranges=SQL_SPANS+1;
            assert(!sql_defer_batch());
            active->ranges=1;
            --seq;
            assert(wal_acquires==1 && pending_seq==1 && atomic_load(&latest->available)==1);
            held(observer);
        }
    }
    // At the batch limit the caller publishes before releasing the WAL.
    assert(!sql_defer_batch());
    held(observer);
    sql_release_batch();
    assert(!pending_seq && batch_fd==-1 && !atomic_load(&latest->available));
    assert(wal_releases==1);
    released(observer);

    // A new batch must acquire the WAL again, even with the same open FD.
    active->base=seq++;
    unsigned attempts=wal_acquires;
    assert(!flock(observer,LOCK_SH|LOCK_NB));
    assert(!sql_defer_batch() && wal_acquires==attempts+1);
    assert(!pending_seq && batch_fd==-1 && !atomic_load(&latest->available));
    assert(!flock(observer,LOCK_UN));
    assert(sql_defer_batch() && wal_acquires==attempts+2);
    held(observer);
    // A reader copying the shared slot still excludes the next publication.
    assert(!flock(other_dir,LOCK_SH|LOCK_NB));
    ++seq;
    assert(!sql_defer_batch());
    assert(atomic_load(&latest->available)==seq-1);
    held(observer);
    assert(!flock(other_dir,LOCK_UN));
    sql_release_batch();
    released(observer);
    assert(wal_releases==2 && !atomic_load(&latest->available));

    // First publication can fail before pending_seq is set. We still own
    // the WAL and must release it before the next batch.
    assert(!flock(other_dir,LOCK_SH|LOCK_NB));
    ++seq;
    assert(!sql_defer_batch() && !pending_seq && batch_fd==record_fd);
    held(observer);
    sql_release_batch();
    assert(wal_releases==3 && batch_fd==-1);
    released(observer);
    assert(!flock(other_dir,LOCK_UN));

    assert(!munmap(latest,sizeof *latest));
    assert(!close(observer) && !close(record_fd));
    assert(!unlinkat(directory_fd,"a",0));
    assert(!close(other_dir) && !close(directory_fd) && !rmdir(path));
    return 0;
}
