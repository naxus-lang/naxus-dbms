// Single-writer snapshot probe on APFS. The live name is the commit point.
// Only the private staging inode is modified. A prior reader keeps its old map.
#include <ctype.h>
#include <errno.h>
#include <signal.h>
#include <sys/clonefile.h>
#include <sys/file.h>

static int directory = -1;
static const char *staging = ".table-staging";
static const uint32_t changed = 0x31504e53;

#ifdef NX_TABLE_PROFILE
U nt_now(void);
static U last, patch_ns, get_ns;
#endif

static void fault(const char *point) {
#ifdef NX_TABLE_PROFILE
    U now = nt_now();
    fprintf(stderr, "%s %" PRIu64 "\n", point, now - last);
    if (!strcmp(point, "done")) {
        fprintf(stderr, "pwrite %" PRIu64 "\n", patch_ns);
        fprintf(stderr, "get %" PRIu64 "\n", get_ns);
    }
    last = nt_now();
#endif
#ifdef NX_TABLE_FAULTS
    const char *selected = getenv("NT_KILL");
    if (selected && !strcmp(selected, point)) raise(SIGKILL);
#else
    (void)point;
#endif
}

void nt_begin(void) {
#ifdef NX_TABLE_PROFILE
    last = nt_now();
#endif
    directory = open(".", O_RDONLY | O_DIRECTORY);
    if (directory < 0 || flock(directory, LOCK_EX)) fail("lock");
    int old = openat(directory, "table.bin", O_RDONLY | O_NOFOLLOW);
    if (old < 0) fail("source");
    // Reserved name in the isolated probe directory. An interrupted attempt
    // may have left its private copy behind.
    if (unlinkat(directory, staging, 0) && errno != ENOENT) fail("staging cleanup");
    if (fclonefileat(old, directory, staging, 0) || close(old)) fail("clone");
    fault("clone");
}

U nt_changed(void) { return ((uint32_t *)base)[4] == changed; }

U nt_id(U i) {
    if (!entries || i >= count) fail("id offset");
    return entries[i].id;
}

// A zero field is valid, so unexpected EOF cannot be treated as zero.
U nt_field(void) {
    U value;
    if (scanf("%" SCNu64, &value) != 1 || value > UINT32_MAX) fail("edit input");
    return value;
}

void nt_publish(void) {
    if (directory < 0 || (building && !entries)) fail("transaction");
    int indexed = entries != NULL;
    int next;
    while ((next = fgetc(stdin)) != EOF) {
        if (!isspace((unsigned char)next)) fail("unexpected data");
    }
    if (ferror(stdin)) fail("input");
    if (pwrite(fd, &changed, sizeof changed, 16) != sizeof changed) fail("state");
    fault("rows");
    // Edits use pwrite on the clone. fsync below covers data and the tail.
    if (munmap(base, mapped)) fail("unmap");
    if (indexed) write_index();
    fault("tail");
    if (fsync(fd) || close(fd)) fail("sync snapshot");
    fault("sync");
    if (renameat(directory, staging, directory, "table.bin")) fail("rename");
    fault("rename");
    if (fsync(directory)) fail("sync directory");
    fault("done");
    if (close(directory)) fail("end");
}
