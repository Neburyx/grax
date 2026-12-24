/*
 * syncwait --report FILE -- PROGRAM [ARG...]
 *
 * Runs PROGRAM without any filter and counts and times its sync calls, those of its threads and
 * children included. A time runs from the call's entry stop to its exit stop, so it includes the
 * tracer's own delay. Every system call stops, so a traced run gives no other figure.
 *
 * Refused, with no complete report: a call made through any entry but x86_64's (32-bit, x32), and a
 * job-control stop. Outside what it sees: a child made with CLONE_UNTRACED is not attached, so its
 * calls are not counted and nothing shows that.
 */
#include "waits.h"

#include <errno.h>
#include <inttypes.h>
#include <linux/audit.h>
#include <linux/ptrace.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define FAILED 125
#define NOT_EXECUTED 127
#define MAX_TRACEES 8192
#define X32_BIT 0x40000000u

struct tracee {
    pid_t tid;
    int in_call; /* a sync call has entered and not returned */
    enum wait_call call;
    uint64_t start_ns;
};

static struct tracee tracees[MAX_TRACEES];
static size_t tracee_count;
static struct waits waits;

/* Ending here ends every traced thread too (PTRACE_O_EXITKILL). */
static void fail(const char *what) {
    fprintf(stderr, "syncwait: %s: %s\n", what, errno != 0 ? strerror(errno) : "failed");
    exit(FAILED);
}

static long trace(long request, pid_t tid, void *address, void *data) {
    return syscall(SYS_ptrace, request, (long)tid, address, data);
}

/* A thread may be killed between its stop and the request; its exit is reported later. */
static void resume(pid_t tid, int signal_number) {
    if (trace(PTRACE_SYSCALL, tid, NULL, (void *)(long)signal_number) != 0 && errno != ESRCH)
        fail("cannot resume");
}

static uint64_t now_ns(void) {
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        fail("cannot read the clock");
    return (uint64_t)now.tv_sec * 1000000000u + (uint64_t)now.tv_nsec;
}

static struct tracee *find(pid_t tid) {
    for (size_t i = 0; i < tracee_count; i++)
        if (tracees[i].tid == tid)
            return &tracees[i];
    return NULL;
}

static struct tracee *add(pid_t tid) {
    if (tracee_count == MAX_TRACEES) {
        errno = 0;
        fail("too many threads to trace");
    }
    struct tracee *tracee = &tracees[tracee_count++];
    memset(tracee, 0, sizeof *tracee);
    tracee->tid = tid;
    return tracee;
}

static void drop(pid_t tid) {
    struct tracee *tracee = find(tid);
    if (tracee == NULL)
        return;
    waits_abandon(&waits, &tracee->in_call);
    *tracee = tracees[--tracee_count];
}

static int sync_call(uint64_t number) {
    switch (number) {
    case SYS_fsync:
        return WAIT_FSYNC;
    case SYS_fdatasync:
        return WAIT_FDATASYNC;
    case SYS_sync:
        return WAIT_SYNC;
    case SYS_syncfs:
        return WAIT_SYNCFS;
    case SYS_sync_file_range:
        return WAIT_SYNC_FILE_RANGE;
    case SYS_msync:
        return WAIT_MSYNC;
    default:
        return -1;
    }
}

static void syscall_stop(struct tracee *tracee, uint64_t now) {
    struct ptrace_syscall_info info;
    memset(&info, 0, sizeof info);
    if (trace(PTRACE_GET_SYSCALL_INFO, tracee->tid, (void *)sizeof info, &info) < 0) {
        if (errno == ESRCH)
            return;
        fail("cannot read the call (PTRACE_GET_SYSCALL_INFO needs Linux 5.3)");
    }
    if (info.op == PTRACE_SYSCALL_INFO_ENTRY) {
        /* Other entries number their calls differently: their sync calls would be missed. */
        errno = 0;
        if (info.arch != AUDIT_ARCH_X86_64)
            fail("unsupported system call entry (not x86_64)");
        /* -1 is no call at all, although it has the bit. */
        if ((info.entry.nr & X32_BIT) != 0 && info.entry.nr != UINT64_MAX)
            fail("unsupported system call entry (x32)");
        int call = sync_call(info.entry.nr);
        if (call >= 0) {
            tracee->in_call = 1;
            tracee->call = (enum wait_call)call;
            tracee->start_ns = now;
        }
    } else if (info.op == PTRACE_SYSCALL_INFO_EXIT && tracee->in_call) {
        tracee->in_call = 0;
        errno = 0;
        if (waits_add(&waits, tracee->call, tracee->start_ns, now, info.exit.is_error) != 0)
            fail("a wait cannot be added");
    }
}

static int is_stop_signal(int signal_number) {
    return signal_number == SIGSTOP || signal_number == SIGTSTP || signal_number == SIGTTIN ||
           signal_number == SIGTTOU;
}

/*
 * A stop signal is reported twice: as a signal to deliver and, once delivered and not caught or
 * ignored, as a group stop, which has no signal information. Resuming from that would undo the stop,
 * so the run is refused.
 */
static void refuse_group_stop(pid_t tid) {
    siginfo_t info;
    if (trace(PTRACE_GETSIGINFO, tid, NULL, &info) == 0 || errno == ESRCH)
        return;
    if (errno == EINVAL) {
        errno = 0;
        fail("the program was stopped by job control, which a traced run cannot keep");
    }
    fail("cannot read the signal");
}

static void stopped(pid_t tid, int status, uint64_t now) {
    int signal_number = WSTOPSIG(status);
    int event = status >> 16;
    struct tracee *tracee = find(tid);
    if (tracee == NULL) {
        /* A new thread or child, attached by the kernel, first stops with SIGSTOP. */
        tracee = add(tid);
        if (signal_number == SIGSTOP && event == 0) {
            resume(tid, 0);
            return;
        }
    }
    if (signal_number == (SIGTRAP | 0x80)) {
        syscall_stop(tracee, now);
        resume(tid, 0);
    } else if (event == PTRACE_EVENT_EXEC) {
        /* A thread that execs takes over the leader's id, and both old threads end unreported. */
        unsigned long former = 0;
        if (trace(PTRACE_GETEVENTMSG, tid, NULL, &former) != 0)
            fail("cannot read the exec event");
        if ((pid_t)former != tid) {
            waits_abandon(&waits, &tracee->in_call);
            drop((pid_t)former);
        }
        resume(tid, 0);
    } else if (event != 0) {
        resume(tid, 0);
    } else {
        if (is_stop_signal(signal_number))
            refuse_group_stop(tid);
        resume(tid, signal_number);
    }
}

static pid_t start(char **program) {
    pid_t child = fork();
    if (child < 0)
        fail("cannot fork");
    if (child == 0) {
        if (trace(PTRACE_TRACEME, 0, NULL, NULL) != 0 || raise(SIGSTOP) != 0)
            _exit(FAILED);
        execvp(program[0], program);
        fprintf(stderr, "syncwait: cannot execute %s: %s\n", program[0], strerror(errno));
        _exit(NOT_EXECUTED);
    }
    int status;
    if (waitpid(child, &status, 0) != child || !WIFSTOPPED(status))
        fail("the program did not stop to be traced");
    long options = PTRACE_O_TRACESYSGOOD | PTRACE_O_TRACECLONE | PTRACE_O_TRACEFORK |
                   PTRACE_O_TRACEVFORK | PTRACE_O_TRACEEXEC | PTRACE_O_EXITKILL;
    if (trace(PTRACE_SETOPTIONS, child, NULL, (void *)options) != 0)
        fail("cannot set the trace options");
    add(child);
    resume(child, 0);
    return child;
}

static int write_report(FILE *report, int status) {
    int bad = fprintf(report, "syncwait 1\n") < 0;
    for (int call = 0; call < WAIT_CALLS; call++) {
        const struct wait_total *total = &waits.call[call];
        bad |= fprintf(report,
                       "call %s count %" PRIu64 " failed %" PRIu64 " total_ns %" PRIu64
                       " max_ns %" PRIu64 "\n",
                       wait_names[call], total->calls, total->failed, total->total_ns,
                       total->max_ns) < 0;
    }
    bad |= fprintf(report, "unfinished %" PRIu64 "\n", waits.unfinished) < 0;
    if (WIFSIGNALED(status))
        bad |= fprintf(report, "program signal %d\n", WTERMSIG(status)) < 0;
    else
        bad |= fprintf(report, "program exit %d\n", WEXITSTATUS(status)) < 0;
    bad |= fprintf(report, "complete\n") < 0;
    bad |= fclose(report) != 0;
    return bad;
}

int main(int argc, char **argv) {
    if (argc < 5 || strcmp(argv[1], "--report") != 0 || strcmp(argv[3], "--") != 0) {
        fprintf(stderr, "usage: syncwait --report FILE -- PROGRAM [ARG...]\n");
        return FAILED;
    }
    /* Made first, so that an existing report is refused before the program runs. */
    FILE *report = fopen(argv[2], "wxe");
    if (report == NULL)
        fail("cannot create the report");
    pid_t root = start(argv + 4);

    int root_status = 0;
    for (;;) {
        int status;
        pid_t tid = waitpid(-1, &status, __WALL);
        if (tid < 0) {
            if (errno == ECHILD)
                break;
            if (errno == EINTR)
                continue;
            fail("cannot wait");
        }
        uint64_t now = now_ns();
        if (WIFSTOPPED(status)) {
            stopped(tid, status, now);
        } else {
            drop(tid);
            if (tid == root)
                root_status = status;
        }
    }

    errno = 0;
    if (write_report(report, root_status) != 0)
        fail("cannot write the report");
    return WIFSIGNALED(root_status) ? 128 + WTERMSIG(root_status) : WEXITSTATUS(root_status);
}
