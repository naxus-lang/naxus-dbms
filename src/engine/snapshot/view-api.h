#pragma once
#include <stddef.h>

// Internal SQL socketpair only. The view can park between complete COPY
// commands. A parked reader cannot execute a command until revalidated.
enum { VIEW_PARK=0xf1, VIEW_RESUME=0xf2, VIEW_STALE=0xf3, VIEW_RANGE=0xf4,
       VIEW_COMMIT=0xf5, VIEW_EDIT=0xf6, VIEW_BEGIN=0xf7, VIEW_COMMIT_ROWS=0xf8,
       VIEW_LAST_POINT=0xf9, VIEW_LAST_RANGE=0xfa, VIEW_LAST_INDEX_ROW=0xfb,
       VIEW_EDIT_RANGE=0xfc, VIEW_FOLLOW=0xfd, VIEW_CHAIN=0xfe,
       VIEW_WRITER_POINT=0xff };
// A FOLLOW payload is one COPY interval and the prefix of a point
// lookup. Only a single result supplies a unique four-byte suffix.
enum { VIEW_INTERVAL=31+2*14, VIEW_PREFIX=5, VIEW_FOLLOW_BYTES=VIEW_INTERVAL+VIEW_PREFIX };
// A chained point supplies a second prefix and the size and offset
// (two bytes each) of a four-byte slice of its first COPY tuple.
enum { VIEW_POINT=31+2*9, VIEW_CHAIN_BYTES=VIEW_POINT+VIEW_PREFIX+4 };
#include <sys/stat.h>
// The slot is server-local and never an input to crash recovery.
typedef struct {
    unsigned long long token, seq, size, bytes, count;
    struct stat root, nodes, logs, record;
    int index;
} SqlRoot;
void sql_latest_open(void);
int sql_latest_lock(int directory);
int sql_latest_pin(int directory,int logs,const SqlRoot *root);
int sql_writer_pending(SqlRoot *root,int fd,int written);
void sql_writer_forget(void);
void sql_writer_drain(void);
void sql_writer_idle(void);
void sql_view_open(int directory,int data,const char *name,int a,int b);
// One event, a four-byte length, and one COPY pair with two bounded keys.
enum { VIEW_REQUEST=5+31+2*256 };
int sql_view_pause(int released,unsigned char *request,size_t *body);
void sql_end_read(void);
int sql_view_resume(int event);
enum { VIEW_BATCH_BYTES=1048576 };
size_t sql_view_buffer(void);
enum { VIEW_POINT_CAP=640 };
unsigned char *sql_point_offer(void);
int sql_point_publish(size_t bytes);
int sql_writer(void);
int sql_writer_check(void);
int sql_writer_pinned(void);
void sql_writer_deadline(unsigned long long until);
int sql_writer_hold(int head);
void sql_writer_refresh(int a,int b);
