// Compiled into a temporary copy of naxus_io.c only. Each test process
// opens exactly one store.bin, as either source or destination.
static size_t transferred;
static int injected;

static int is_store(const NaxusString *path) {
    return path->len == 9 && !memcmp(path->data, "store.bin", 9);
}

static int trial(const char *mode) {
    const char *value = getenv("KV_TEST_IO");
    return value && !strcmp(value, mode);
}

static size_t fail_after(void) {
    const char *value = getenv("KV_TEST_AT");
    return value ? (size_t)strtoul(value, NULL, 10) : 0;
}

static void trace(const char *event) {
    fprintf(stderr, "%s %zu\n", event, transferred);
}

static ssize_t test_read(int fd, void *bytes, size_t len, const NaxusString *path) {
    if (!is_store(path)) return read(fd, bytes, len);
    if (trial("read-error")) {
        if (transferred >= fail_after()) {
            trace("read-error");
            errno = EIO;
            return -1;
        }
        if (len > fail_after() - transferred) len = fail_after() - transferred;
    }
    if (trial("retry") && !injected++) {
        trace("read-interrupted");
        errno = EINTR;
        return -1;
    }
    if (trial("retry") && len > 3) len = 3;
    ssize_t n = read(fd, bytes, len);
    if (n > 0) transferred += (size_t)n;
    if (n == 0) trace("eof");
    return n;
}

static ssize_t test_write(int fd, const void *bytes, size_t len, const NaxusString *path) {
    if (!is_store(path)) return write(fd, bytes, len);
    if (trial("write-error") || trial("zero")) {
        if (transferred >= fail_after()) {
            if (trial("zero")) {
                trace("write-zero");
                return 0;
            }
            trace("write-error");
            errno = ENOSPC;
            return -1;
        }
        if (len > fail_after() - transferred) len = fail_after() - transferred;
    }
    if (trial("retry") && !injected++) {
        trace("write-interrupted");
        errno = EINTR;
        return -1;
    }
    if (trial("retry") && len > 3) len = 3;
    ssize_t n = write(fd, bytes, len);
    if (n > 0) transferred += (size_t)n;
    return n;
}

static int test_close(int fd, const NaxusString *path) {
    int result = close(fd);
    if (result == 0 && is_store(path)) {
        if (trial("close-error")) {
            // The descriptor is already closed. Return a late error to
            // the unmodified close/error-handling logic.
            trace("close-error");
            errno = EIO;
            return -1;
        }
        trace("closed");
    }
    return result;
}
