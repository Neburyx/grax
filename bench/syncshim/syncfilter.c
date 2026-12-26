/*
 * syncfilter [--report FILE] -- PROGRAM [ARG...]
 *
 * Runs PROGRAM with the sync calls listed in filter.h answered as done and not executed, and killed
 * if it takes one of the other routes listed there. Only listed calls are covered: this is no claim
 * that nothing else can force data to disk. The filter is inherited by every thread and child and
 * cannot be removed. Only for throwaway databases.
 */
#include "filter.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <unistd.h>

#define REFUSED 125
#define NOT_EXECUTED 127

static void refuse(const char *what) {
    fprintf(stderr, "syncfilter: %s: %s\n", what, errno != 0 ? strerror(errno) : "refused");
    exit(REFUSED);
}

/* A descriptor opened for synchronous writes would sync without any call the filter sees. */
static void check_descriptors(void) {
    for (int fd = 0; fd <= 2; fd++) {
        int flags = fcntl(fd, F_GETFL);
        if (flags < 0)
            refuse("standard descriptor is not open");
        if (((unsigned)flags & OPEN_SYNC_BITS) != 0) {
            errno = 0;
            refuse("standard descriptor is opened for synchronous writes");
        }
    }
    if (syscall(SYS_close_range, 3u, ~0u, 0u) != 0)
        refuse("cannot close inherited descriptors");
}

/* One numeric field of /proc/self/status. */
static long status_field(const char *name) {
    FILE *status = fopen("/proc/self/status", "re");
    if (status == NULL)
        refuse("cannot read /proc/self/status");
    char line[256];
    size_t length = strlen(name);
    long value = -1;
    while (fgets(line, sizeof line, status) != NULL) {
        if (strncmp(line, name, length) == 0 && line[length] == ':') {
            value = strtol(line + length + 1, NULL, 10);
            break;
        }
    }
    fclose(status);
    if (value < 0) {
        errno = 0;
        refuse(name);
    }
    return value;
}

/*
 * Unfiltered, fsync(-1) fails with EBADF. Anything else means an inherited filter or interception
 * already answers it, and then the same call could not show that our filter is in place.
 */
static void require_unanswered_fsync(void) {
    errno = 0;
    if (syscall(SYS_fsync, -1) != -1 || errno != EBADF) {
        errno = 0;
        refuse("fsync is already answered before the filter is installed");
    }
}

static void install(void) {
    struct sock_fprog program = {
        .len = (unsigned short)(sizeof filter_program / sizeof filter_program[0]),
        .filter = filter_program,
    };
    if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0)
        refuse("cannot set no_new_privs");
    if (syscall(SYS_seccomp, SECCOMP_SET_MODE_FILTER, 0u, &program) != 0)
        refuse("cannot install the filter");
}

int main(int argc, char **argv) {
    const char *report_path = NULL;
    int next = 1;
    if (next + 1 < argc && strcmp(argv[next], "--report") == 0) {
        report_path = argv[next + 1];
        next += 2;
    }
    if (next + 1 >= argc || strcmp(argv[next], "--") != 0) {
        fprintf(stderr, "usage: syncfilter [--report FILE] -- PROGRAM [ARG...]\n");
        return REFUSED;
    }
    char **program = argv + next + 1;

    check_descriptors();
    require_unanswered_fsync();
    long before = status_field("Seccomp_filters");
    install();

    /* It failed with EBADF above; now the filter must answer it with success. */
    if (syscall(SYS_fsync, -1) != 0)
        refuse("the filter does not answer fsync");
    long after = status_field("Seccomp_filters");
    if (status_field("Seccomp") != 2 || after != before + 1) {
        errno = 0;
        refuse("the process is not under one more filter");
    }

    FILE *report = stderr;
    if (report_path != NULL) {
        report = fopen(report_path, "wxe");
        if (report == NULL)
            refuse("cannot create the report");
    }
    /* The program takes this process's place, and its id with it. */
    if (fprintf(report, "syncfilter 2 seccomp_filters %ld %ld pid %ld\n", before, after,
                (long)getpid()) < 0 ||
        fflush(report) != 0)
        refuse("cannot write the report");
    if (report != stderr && fclose(report) != 0)
        refuse("cannot close the report");

    execvp(program[0], program);
    fprintf(stderr, "syncfilter: cannot execute %s: %s\n", program[0], strerror(errno));
    return NOT_EXECUTED;
}
