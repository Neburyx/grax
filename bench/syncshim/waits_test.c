/* Arithmetic checks with supplied clock values; no clock is read. */
#include "waits.h"

#include <stdio.h>
#include <string.h>

static int failures;

#define CHECK(condition)                                                                           \
    do {                                                                                           \
        if (!(condition)) {                                                                        \
            fprintf(stderr, "waits_test:%d: %s\n", __LINE__, #condition);                          \
            failures++;                                                                            \
        }                                                                                          \
    } while (0)

int main(void) {
    struct waits waits;
    memset(&waits, 0, sizeof waits);
    struct wait_total *fsync_total = &waits.call[WAIT_FSYNC];

    CHECK(waits_add(&waits, WAIT_FSYNC, 100, 350, 0) == 0);
    CHECK(waits_add(&waits, WAIT_FSYNC, 1000, 1100, 1) == 0);
    CHECK(waits_add(&waits, WAIT_FSYNC, 5, 5, 0) == 0);
    CHECK(fsync_total->calls == 3 && fsync_total->failed == 1);
    CHECK(fsync_total->total_ns == 350 && fsync_total->max_ns == 250);

    /* A longer later call raises the maximum; a shorter one leaves it. */
    CHECK(waits_add(&waits, WAIT_FSYNC, 0, 251, 0) == 0);
    CHECK(fsync_total->max_ns == 251);

    /* Each call has its own totals. */
    CHECK(waits_add(&waits, WAIT_MSYNC, 10, 17, 0) == 0);
    CHECK(waits.call[WAIT_MSYNC].calls == 1 && waits.call[WAIT_MSYNC].total_ns == 7);
    CHECK(fsync_total->calls == 4);

    /* Refused inputs change nothing. */
    struct waits before = waits;
    CHECK(waits_add(&waits, WAIT_FSYNC, 2, 1, 1) == -1);
    CHECK(waits_add(&waits, WAIT_FSYNC, 0, UINT64_MAX, 1) == -1);
    CHECK(memcmp(&before, &waits, sizeof waits) == 0);

    /* The total may reach the largest value exactly. */
    CHECK(waits_add(&waits, WAIT_SYNC, 0, UINT64_MAX, 0) == 0);
    CHECK(waits.call[WAIT_SYNC].total_ns == UINT64_MAX);
    CHECK(waits_add(&waits, WAIT_SYNC, 0, 1, 0) == -1);

    /* A call abandoned in flight is counted as unfinished, once, and as nothing else. */
    struct waits abandoned = waits;
    int in_call = 1;
    waits_abandon(&abandoned, &in_call);
    CHECK(abandoned.unfinished == waits.unfinished + 1 && in_call == 0);
    CHECK(memcmp(abandoned.call, waits.call, sizeof waits.call) == 0);
    waits_abandon(&abandoned, &in_call);
    CHECK(abandoned.unfinished == waits.unfinished + 1);

    CHECK(strcmp(wait_names[WAIT_MSYNC], "msync") == 0);

    if (failures != 0)
        return 1;
    puts("waits_test: ok");
    return 0;
}
