/*
 * The probe for the filter and the tracer.
 *
 *   syncprobe run plain|filtered DIR   every route, with its expected outcome
 *   syncprobe threads plain|filtered   the filter state of every thread
 *   syncprobe waits DIR                a known set of sync calls, then exit status 3
 *   syncprobe entry int80|x32          one call through that entry
 *   syncprobe fd-closed N              exit 0 if descriptor N is closed, 1 if open
 *   syncprobe sync-stdin DIR PROGRAM [ARG...]
 *
 * Suppressed calls are made with arguments the kernel refuses, so a success shows that the call was
 * not run. sync() has no refused form and is not made. Kernel entries are made three ways: the C
 * library's wrapper, its syscall() function and the bare instruction.
 */
#include <linux/fs.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>

#if !defined(__x86_64__)
#error "the filter and its probe are written for x86_64 only"
#endif

/* Every wait in this program ends within this many seconds, by SIGALRM. */
#define BOUND_SECONDS 20
#define X32_BIT 0x40000000L
#define NR_FILE_SETATTR 469

static const char *scratch;

static const char *scratch_file(const char *name) {
    static char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/%s", scratch, name);
    return path;
}

static void die(const char *what) {
    fprintf(stderr, "syncprobe: %s: %s\n", what, strerror(errno));
    exit(2);
}

static int plain_file(void) {
    int fd = open(scratch_file("probe"), O_RDWR | O_CREAT, 0600);
    if (fd < 0 || ftruncate(fd, 4096) != 0)
        die("cannot make a scratch file");
    return fd;
}

/* The bare instruction: no C library between the program and the kernel. */
static long raw(long number, long a, long b, long c, long d, long e, long f) {
    long result;
    register long r10 __asm__("r10") = d;
    register long r8 __asm__("r8") = e;
    register long r9 __asm__("r9") = f;
    __asm__ volatile("syscall"
                     : "=a"(result)
                     : "a"(number), "D"(a), "S"(b), "d"(c), "r"(r10), "r"(r8), "r"(r9)
                     : "rcx", "r11", "memory");
    return result;
}

/* A C library result in the kernel's form. */
static long libc(long result) { return result < 0 ? -errno : result; }

#define CASE(name) static long name(void)

CASE(fsync_wrapper) { return libc(fsync(-1)); }
CASE(fsync_syscall) { return libc(syscall(SYS_fsync, -1)); }
CASE(fsync_raw) { return raw(SYS_fsync, -1, 0, 0, 0, 0, 0); }
CASE(fdatasync_wrapper) { return libc(fdatasync(-1)); }
CASE(fdatasync_syscall) { return libc(syscall(SYS_fdatasync, -1)); }
CASE(fdatasync_raw) { return raw(SYS_fdatasync, -1, 0, 0, 0, 0, 0); }
CASE(syncfs_wrapper) { return libc(syncfs(-1)); }
CASE(syncfs_syscall) { return libc(syscall(SYS_syncfs, -1)); }
CASE(syncfs_raw) { return raw(SYS_syncfs, -1, 0, 0, 0, 0, 0); }
CASE(range_wrapper) { return libc(sync_file_range(-1, 0, 0, 0)); }
CASE(range_syscall) { return libc(syscall(SYS_sync_file_range, -1, 0L, 0L, 0)); }
CASE(range_raw) { return raw(SYS_sync_file_range, -1, 0, 0, 0, 0, 0); }
/* Address 1 is not page-aligned. */
CASE(msync_wrapper) { return libc(msync((void *)1, 1, MS_SYNC)); }
CASE(msync_syscall) { return libc(syscall(SYS_msync, 1L, 1L, MS_SYNC)); }
CASE(msync_raw) { return raw(SYS_msync, 1, 1, MS_SYNC, 0, 0, 0); }

static long raw_open(long flags) {
    return raw(SYS_open, (long)scratch_file("opened"), flags, 0600, 0, 0, 0);
}
CASE(open_sync) { return raw_open(O_WRONLY | O_CREAT | O_SYNC); }
CASE(open_dsync) { return raw_open(O_WRONLY | O_CREAT | O_DSYNC); }
/* The kernel reads the flags as 32 bits and ignores the rest. */
CASE(open_sync_high_bits) { return raw_open((1L << 32) | O_WRONLY | O_CREAT | O_SYNC); }
CASE(openat_sync) { return libc(open(scratch_file("opened"), O_WRONLY | O_CREAT | O_SYNC, 0600)); }
CASE(openat_dsync) { return libc(open(scratch_file("opened"), O_WRONLY | O_CREAT | O_DSYNC, 0600)); }

static long write_with(long flags) {
    char byte = 'x';
    struct iovec vector = {.iov_base = &byte, .iov_len = 1};
    return raw(SYS_pwritev2, plain_file(), (long)&vector, 1, 0, 0, flags);
}
CASE(pwritev2_sync) { return write_with(RWF_SYNC); }
CASE(pwritev2_dsync) { return write_with(RWF_DSYNC); }

static long map_with(long flags) {
    return raw(SYS_mmap, 0, 4096, PROT_READ | PROT_WRITE, flags, plain_file(), 0);
}
CASE(mmap_sync) { return map_with(MAP_SHARED_VALIDATE | MAP_SYNC); }

/* A handle of no bytes: the kernel refuses it. */
static long by_handle(long flags) {
    struct {
        unsigned int bytes;
        int type;
    } handle = {0, 0};
    return raw(SYS_open_by_handle_at, AT_FDCWD, (long)&handle, flags, 0, 0, 0);
}
CASE(by_handle_sync) { return by_handle(O_RDONLY | O_SYNC); }

CASE(openat2_any) {
    struct {
        uint64_t flags, mode, resolve;
    } how = {O_WRONLY | O_CREAT, 0600, 0};
    return raw(SYS_openat2, AT_FDCWD, (long)scratch_file("opened"), (long)&how, sizeof how, 0, 0);
}
CASE(uring_setup) { return raw(SYS_io_uring_setup, 0, 0, 0, 0, 0, 0); }
CASE(uring_enter) { return raw(SYS_io_uring_enter, -1, 0, 0, 0, 0, 0); }
CASE(uring_register) { return raw(SYS_io_uring_register, -1, 0, 0, 0, 0, 0); }
CASE(aio_submit) { return raw(SYS_io_submit, 0, 0, 0, 0, 0, 0); }
CASE(file_setattr_call) { return raw(NR_FILE_SETATTR, -1, 0, 0, 0, 0, 0); }

static long control(long command) {
    long flags[8] = {0};
    return raw(SYS_ioctl, -1, command, (long)flags, 0, 0, 0);
}
CASE(ioctl_setflags) { return control((long)FS_IOC_SETFLAGS); }
CASE(ioctl_fssetxattr) { return control((long)FS_IOC_FSSETXATTR); }
CASE(ioctl_high_bits) { return control((long)((1UL << 32) | FS_IOC_SETFLAGS)); }

/* The 32-bit entry, where fsync is number 118. */
CASE(entry_int80) {
    long result;
    __asm__ volatile("int $0x80"
                     : "=a"(result)
                     : "a"(118L), "b"(-1L)
                     : "r8", "r9", "r10", "r11", "memory");
    return (int)result;
}
CASE(entry_x32) { return raw(X32_BIT | SYS_fsync, -1, 0, 0, 0, 0, 0); }

/* Controls: what the filter must leave alone. */
CASE(open_plain) { return raw_open(O_WRONLY | O_CREAT); }
CASE(openat_plain) { return libc(open(scratch_file("opened"), O_WRONLY | O_CREAT, 0600)); }
CASE(pwritev2_plain) { return write_with(0); }
CASE(mmap_plain) { return map_with(MAP_SHARED); }
CASE(by_handle_plain) { return by_handle(O_RDONLY); }
/* A success must also have written its output: -ENODATA says that it did not. */
CASE(ioctl_getflags) {
    int flags = -1; /* no file has every flag */
    long result = raw(SYS_ioctl, plain_file(), (long)FS_IOC_GETFLAGS, (long)&flags, 0, 0, 0);
    return result == 0 && flags == -1 ? -ENODATA : result;
}
CASE(aio_setup) {
    unsigned long context = 0;
    long result = raw(SYS_io_setup, 1, (long)&context, 0, 0, 0, 0);
    return result == 0 && context == 0 ? -ENODATA : result;
}
/* F_SETFL cannot turn synchronous writes on: the result is the sync bits it managed to set. */
CASE(fcntl_cannot_set_sync) {
    int fd = plain_file();
    if (fcntl(fd, F_SETFL, O_SYNC | O_DSYNC) != 0)
        return -errno;
    return libc(fcntl(fd, F_GETFL)) & (O_SYNC | O_DSYNC);
}

enum expectation {
    ZERO,      /* returns 0 */
    BADF,      /* fails with EBADF */
    INVAL,     /* fails with EINVAL */
    SUCCEEDS,  /* returns 0 or more */
    REFUSED,   /* fails, whatever the errno */
    BADF_OR_NO_ENTRY, /* EBADF, or SIGSEGV on a kernel without the 32-bit entry */
    KILLED     /* the whole process ends by SIGSYS */
};

struct probe_case {
    const char *name;
    long (*run)(void);
    enum expectation plain;
    enum expectation filtered;
};

static const struct probe_case cases[] = {
    {"fsync/wrapper", fsync_wrapper, BADF, ZERO},
    {"fsync/syscall", fsync_syscall, BADF, ZERO},
    {"fsync/instruction", fsync_raw, BADF, ZERO},
    {"fdatasync/wrapper", fdatasync_wrapper, BADF, ZERO},
    {"fdatasync/syscall", fdatasync_syscall, BADF, ZERO},
    {"fdatasync/instruction", fdatasync_raw, BADF, ZERO},
    {"syncfs/wrapper", syncfs_wrapper, BADF, ZERO},
    {"syncfs/syscall", syncfs_syscall, BADF, ZERO},
    {"syncfs/instruction", syncfs_raw, BADF, ZERO},
    {"sync_file_range/wrapper", range_wrapper, BADF, ZERO},
    {"sync_file_range/syscall", range_syscall, BADF, ZERO},
    {"sync_file_range/instruction", range_raw, BADF, ZERO},
    {"msync/wrapper", msync_wrapper, INVAL, ZERO},
    {"msync/syscall", msync_syscall, INVAL, ZERO},
    {"msync/instruction", msync_raw, INVAL, ZERO},
    {"open O_SYNC", open_sync, SUCCEEDS, KILLED},
    {"open O_DSYNC", open_dsync, SUCCEEDS, KILLED},
    {"open O_SYNC high bits", open_sync_high_bits, SUCCEEDS, KILLED},
    {"openat O_SYNC", openat_sync, SUCCEEDS, KILLED},
    {"openat O_DSYNC", openat_dsync, SUCCEEDS, KILLED},
    {"pwritev2 RWF_SYNC", pwritev2_sync, SUCCEEDS, KILLED},
    {"pwritev2 RWF_DSYNC", pwritev2_dsync, SUCCEEDS, KILLED},
    {"mmap MAP_SYNC", mmap_sync, REFUSED, KILLED},
    {"open_by_handle_at O_SYNC", by_handle_sync, REFUSED, KILLED},
    {"openat2", openat2_any, SUCCEEDS, KILLED},
    {"io_uring_setup", uring_setup, REFUSED, KILLED},
    {"io_uring_enter", uring_enter, REFUSED, KILLED},
    {"io_uring_register", uring_register, REFUSED, KILLED},
    {"io_submit", aio_submit, REFUSED, KILLED},
    {"file_setattr", file_setattr_call, REFUSED, KILLED},
    {"ioctl FS_IOC_SETFLAGS", ioctl_setflags, BADF, KILLED},
    {"ioctl FS_IOC_FSSETXATTR", ioctl_fssetxattr, BADF, KILLED},
    {"ioctl high bits", ioctl_high_bits, BADF, KILLED},
    {"int 0x80 fsync", entry_int80, BADF_OR_NO_ENTRY, KILLED},
    {"x32 fsync", entry_x32, REFUSED, KILLED},
    {"open", open_plain, SUCCEEDS, SUCCEEDS},
    {"openat", openat_plain, SUCCEEDS, SUCCEEDS},
    {"pwritev2", pwritev2_plain, SUCCEEDS, SUCCEEDS},
    {"mmap", mmap_plain, SUCCEEDS, SUCCEEDS},
    {"open_by_handle_at", by_handle_plain, REFUSED, REFUSED},
    {"ioctl FS_IOC_GETFLAGS", ioctl_getflags, SUCCEEDS, SUCCEEDS},
    {"io_setup", aio_setup, SUCCEEDS, SUCCEEDS},
    {"fcntl F_SETFL sync", fcntl_cannot_set_sync, ZERO, ZERO},
};

#define CASES (sizeof cases / sizeof cases[0])

enum context { MAIN_THREAD, LATER_THREAD, EXECED_IMAGE, CONTEXTS };
static const char *const context_names[CONTEXTS] = {"main", "thread", "exec"};

/* A case that is killed must leave no core dump and no crash report, piped handlers included. */
static void no_dump(void) {
    if (prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) != 0)
        die("prctl");
}

static void send_result(int fd, long result) {
    if (write(fd, &result, sizeof result) != (ssize_t)sizeof result)
        _exit(2);
}

struct call {
    size_t index;
    long result;
};

static void *in_thread(void *argument) {
    struct call *call = argument;
    call->result = cases[call->index].run();
    return NULL;
}

/* In a child of its own: runs one case and reports what it returned. */
static void child(size_t index, enum context context, int fd) {
    alarm(BOUND_SECONDS);
    no_dump();
    if (context == MAIN_THREAD) {
        send_result(fd, cases[index].run());
    } else if (context == LATER_THREAD) {
        pthread_t thread;
        struct call call = {.index = index};
        if (pthread_create(&thread, NULL, in_thread, &call) != 0 || pthread_join(thread, NULL) != 0)
            _exit(2);
        send_result(fd, call.result);
    } else {
        char number[32], descriptor[32];
        snprintf(number, sizeof number, "%zu", index);
        snprintf(descriptor, sizeof descriptor, "%d", fd);
        execl("/proc/self/exe", "syncprobe", "one", number, descriptor, scratch, (char *)NULL);
        _exit(2);
    }
    _exit(0);
}

static int matches(enum expectation expected, int status, int reported, long result) {
    if (expected == KILLED)
        return WIFSIGNALED(status) && WTERMSIG(status) == SIGSYS;
    if (expected == BADF_OR_NO_ENTRY && WIFSIGNALED(status) && WTERMSIG(status) == SIGSEGV)
        return 1;
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0 || !reported)
        return 0;
    switch (expected) {
    case ZERO:
        return result == 0;
    case BADF:
    case BADF_OR_NO_ENTRY:
        return result == -EBADF;
    case INVAL:
        return result == -EINVAL;
    case SUCCEEDS:
        return result >= 0;
    case REFUSED:
        return result < 0;
    default:
        return 0;
    }
}

static int run_cases(int filtered) {
    int failed = 0, passed = 0;
    for (size_t index = 0; index < CASES; index++) {
        for (int context = 0; context < CONTEXTS; context++) {
            int ends[2];
            if (pipe(ends) != 0)
                die("pipe");
            fflush(stdout);
            pid_t pid = fork();
            if (pid < 0)
                die("fork");
            if (pid == 0) {
                close(ends[0]);
                child(index, (enum context)context, ends[1]);
            }
            close(ends[1]);
            long result = 0;
            int reported = read(ends[0], &result, sizeof result) == (ssize_t)sizeof result;
            close(ends[0]);
            int status;
            if (waitpid(pid, &status, 0) != pid)
                die("waitpid");

            enum expectation expected = filtered ? cases[index].filtered : cases[index].plain;
            int ok = matches(expected, status, reported, result);
            ok ? passed++ : failed++;
            printf("%s %s [%s]:", ok ? "ok  " : "FAIL", cases[index].name, context_names[context]);
            if (WIFSIGNALED(status))
                printf(" killed by signal %d\n", WTERMSIG(status));
            else if (!reported)
                printf(" exit %d, no result\n", WEXITSTATUS(status));
            else if (!ok && expected == SUCCEEDS &&
                     (result == -ENOSYS || result == -ENOTTY || result == -EOPNOTSUPP))
                printf(" errno %ld: this host lacks support, so the case cannot be shown\n",
                       -result);
            else if (result < 0 && result > -4096)
                printf(" errno %ld\n", -result);
            else
                printf(" returned\n");
        }
    }
    printf("syncprobe %s: %d passed, %d failed\n", filtered ? "filtered" : "plain", passed, failed);
    return failed != 0 || passed != (int)(CASES * CONTEXTS);
}

#define THREADS 3

static pthread_barrier_t started, checked;

static void *wait_for_check(void *argument) {
    (void)argument;
    pthread_barrier_wait(&started);
    pthread_barrier_wait(&checked);
    return NULL;
}

/* Every thread's Seccomp mode, read while the later threads are alive. */
static int run_threads(int filtered) {
    alarm(BOUND_SECONDS);
    pthread_t threads[THREADS];
    if (pthread_barrier_init(&started, NULL, THREADS + 1) != 0 ||
        pthread_barrier_init(&checked, NULL, THREADS + 1) != 0)
        die("barrier");
    for (int i = 0; i < THREADS; i++)
        if (pthread_create(&threads[i], NULL, wait_for_check, NULL) != 0)
            die("thread");
    pthread_barrier_wait(&started);

    int seen = 0, matching = 0;
    DIR *tasks = opendir("/proc/self/task");
    if (tasks == NULL)
        die("cannot list the threads");
    for (struct dirent *entry; (entry = readdir(tasks)) != NULL;) {
        if (entry->d_name[0] == '.')
            continue;
        char path[PATH_MAX], line[256];
        snprintf(path, sizeof path, "/proc/self/task/%s/status", entry->d_name);
        FILE *status = fopen(path, "r");
        if (status == NULL)
            die(path);
        int mode = -1;
        while (fgets(line, sizeof line, status) != NULL)
            if (sscanf(line, "Seccomp: %d", &mode) == 1)
                break;
        fclose(status);
        seen++;
        matching += mode == (filtered ? 2 : 0);
    }
    closedir(tasks);
    pthread_barrier_wait(&checked);
    for (int i = 0; i < THREADS; i++)
        pthread_join(threads[i], NULL);
    printf("threads %d, in the expected mode %d\n", seen, matching);
    return !(seen == THREADS + 1 && matching == seen);
}

static void *two_fdatasyncs(void *argument) {
    int fd = *(int *)argument;
    if (fdatasync(fd) != 0 || fdatasync(fd) != 0)
        die("fdatasync");
    return NULL;
}

static void wait_child(pid_t pid) {
    int status;
    if (waitpid(pid, &status, 0) != pid || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
        die("a child failed");
}

/*
 * fsync 4 (one failed), fdatasync 2, sync_file_range 1, syncfs 1, msync 1, sync 0: from the main
 * thread, a later thread, a forked child and an exec'd child.
 */
static int run_waits(void) {
    alarm(BOUND_SECONDS * 3);
    int fd = plain_file();
    for (int i = 0; i < 3; i++)
        if (fsync(fd) != 0)
            die("fsync");
    if (fsync(-1) == 0)
        return 2; /* under a filter, which this run must not be */

    pthread_t thread;
    if (pthread_create(&thread, NULL, two_fdatasyncs, &fd) != 0 || pthread_join(thread, NULL) != 0)
        die("thread");

    pid_t forked = fork();
    if (forked < 0)
        die("fork");
    if (forked == 0)
        _exit(sync_file_range(fd, 0, 0, SYNC_FILE_RANGE_WRITE) != 0);
    wait_child(forked);

    pid_t execed = fork();
    if (execed < 0)
        die("fork");
    if (execed == 0) {
        execl("/proc/self/exe", "syncprobe", "map", scratch, (char *)NULL);
        _exit(2);
    }
    wait_child(execed);
    return 3;
}

static int run_map(void) {
    int fd = plain_file();
    void *page = mmap(NULL, 4096, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (page == MAP_FAILED || msync(page, 4096, MS_SYNC) != 0 || syncfs(fd) != 0)
        die("msync or syncfs");
    return 0;
}

int main(int argc, char **argv) {
    const char *command = argc > 1 ? argv[1] : "";

    if (argc == 4 && strcmp(command, "run") == 0) {
        scratch = argv[3];
        return run_cases(strcmp(argv[2], "filtered") == 0);
    }
    if (argc == 5 && strcmp(command, "one") == 0) {
        size_t index = strtoul(argv[2], NULL, 10);
        scratch = argv[4];
        if (index >= CASES)
            return 2;
        alarm(BOUND_SECONDS);
        no_dump();
        send_result(atoi(argv[3]), cases[index].run());
        return 0;
    }
    if (argc == 3 && strcmp(command, "threads") == 0)
        return run_threads(strcmp(argv[2], "filtered") == 0);
    if (argc == 3 && strcmp(command, "entry") == 0) {
        no_dump();
        strcmp(argv[2], "x32") == 0 ? entry_x32() : entry_int80();
        return 0;
    }
    if (argc == 3 && strcmp(command, "waits") == 0) {
        scratch = argv[2];
        return run_waits();
    }
    if (argc == 3 && strcmp(command, "map") == 0) {
        scratch = argv[2];
        return run_map();
    }
    if (argc == 3 && strcmp(command, "fd-closed") == 0)
        return !(fcntl(atoi(argv[2]), F_GETFD) < 0 && errno == EBADF);
    if (argc >= 4 && strcmp(command, "sync-stdin") == 0) {
        scratch = argv[2];
        int fd = open(scratch_file("stdin"), O_RDWR | O_CREAT | O_SYNC, 0600);
        if (fd < 0 || dup2(fd, 0) != 0)
            die("cannot open a synchronous standard input");
        execv(argv[3], argv + 3);
        die("exec");
    }
    fprintf(stderr, "usage: see the head of syncprobe.c\n");
    return 2;
}
