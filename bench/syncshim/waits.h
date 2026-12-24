/* The tracer's arithmetic, apart from ptrace so that it can be tested with supplied clock values. */
#ifndef SYNCSHIM_WAITS_H
#define SYNCSHIM_WAITS_H

#include <stdint.h>

enum wait_call {
    WAIT_FSYNC,
    WAIT_FDATASYNC,
    WAIT_SYNC,
    WAIT_SYNCFS,
    WAIT_SYNC_FILE_RANGE,
    WAIT_MSYNC,
    WAIT_CALLS
};

static const char *const wait_names[WAIT_CALLS] = {
    "fsync", "fdatasync", "sync", "syncfs", "sync_file_range", "msync",
};

struct wait_total {
    uint64_t calls;
    uint64_t failed;
    uint64_t total_ns;
    uint64_t max_ns;
};

struct waits {
    struct wait_total call[WAIT_CALLS];
    uint64_t unfinished;
};

/*
 * Adds one finished call. Returns 0, or -1 with nothing added when the clock went backwards or the
 * total would overflow.
 */
static inline int waits_add(struct waits *waits, enum wait_call call, uint64_t start_ns,
                            uint64_t end_ns, int failed) {
    struct wait_total *total = &waits->call[call];
    if (end_ns < start_ns)
        return -1;
    uint64_t spent = end_ns - start_ns;
    if (total->total_ns > UINT64_MAX - spent)
        return -1;
    total->calls += 1;
    total->failed += failed != 0;
    total->total_ns += spent;
    if (spent > total->max_ns)
        total->max_ns = spent;
    return 0;
}

/* A traced thread ended, or lost its call, with a sync call in flight: counted apart. */
static inline void waits_abandon(struct waits *waits, int *in_call) {
    waits->unfinished += *in_call != 0;
    *in_call = 0;
}

#endif
