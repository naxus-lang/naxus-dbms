// Locks are on the stable store directory, never on the replaced CURRENT.
// Only generated relative names cross this boundary. The SDK owns data I/O.
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef TX_TEST
#include <signal.h>
#include <stdlib.h>

// Record each boundary, including repeated chunks. A fault is addressed by
// ordinal in a previous successful trace for the exact same input.
static int event(const char *name, const char *path) {
    static int count;
    ++count;
    fprintf(stderr, "@%d %s %s\n", count, name, path);
    fflush(stderr);
    static int paused;
    const char *pause_at = getenv("TX_PAUSE");
    if (!paused && pause_at && !strcmp(pause_at, name)) {
        paused = 1;
        raise(SIGSTOP);
    }
    const char *stop = getenv("TX_KILL");
    if (stop && atoi(stop) == count) raise(SIGKILL);
    const char *fail = getenv("TX_FAIL");
    if (fail && atoi(fail) == count) {
        errno = EIO;
        return -1;
    }
    return 0;
}
#else
static int event(const char *name, const char *path) {
    (void)name;
    (void)path;
    return 0;
}
#endif

void tx_point(const char *name) { event(name, "-"); }

static void filename(char path[48], int generation, int slot) {
    if (generation == 0) strcpy(path, ".");
    else if (slot == -3) snprintf(path, 48, "pending.%d", generation);
    else if (slot == -2) snprintf(path, 48, "g%d", generation);
    else if (slot == -1) snprintf(path, 48, "g%d/root", generation);
    else snprintf(path, 48, "g%d/p%d", generation, slot);
}

// A process runs one command. Reservations explicitly release the lock.
// Publication and error paths hold it to process exit.
static int owner = -1;

int tx_unlock(void) {
    int fd = owner;
    owner = -1;
    return close(fd) == 0 ? 0 : 7;
}

int tx_lock(int empty) {
    if (owner >= 0) return 7;
    int fd = open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return 7;
    if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
        int status = errno == EWOULDBLOCK ? 9 : 7;
        close(fd);
        return status;
    }
    owner = fd;
    event("locked", ".");
    if (!empty) return 0;
    DIR *dir = opendir(".");
    if (!dir) return 7;
    struct dirent *entry;
    int status = 0;
    errno = 0;
    while ((entry = readdir(dir))) {
        if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..")) {
            status = 10;
            break;
        }
    }
    if (!entry && errno) status = 7;
    return closedir(dir) == 0 ? status : 7;
}

int tx_exists(int generation, int slot) {
    char path[48];
    filename(path, generation, slot);
    struct stat st;
    if (lstat(path, &st) == 0) return 1;
    return errno == ENOENT ? 0 : -1;
}

int tx_sync(int generation, int slot) {
    char path[48];
    filename(path, generation, slot);
    int directory = slot == -2;
    int flags = directory ? O_RDONLY | O_DIRECTORY : O_WRONLY;
    int fd = open(path, flags | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    int result = event("fsync", path);
    if (result == 0) {
        do { result = fsync(fd); } while (result < 0 && errno == EINTR);
    }
    if (close(fd) != 0 || result != 0) return -1;
    event("synced", path);
    return 0;
}

int tx_publish(int generation) {
    char path[48];
    filename(path, generation, -3);
    if (event("rename", path) != 0) return -1;
    // If the system call reports I/O failure we cannot certify either outcome.
    if (rename(path, "CURRENT") != 0) return errno == EIO ? -2 : -1;
    event("renamed", "CURRENT");
    return 0;
}
