/*
 * The seccomp program. It decides on the architecture, the call number and register arguments
 * only; flags that sit behind a pointer cannot be read, so such calls are killed outright.
 * Each block that loads an argument returns, so every later block still finds the number loaded.
 */
#ifndef SYNCSHIM_FILTER_H
#define SYNCSHIM_FILTER_H

/* Built with -D_GNU_SOURCE (build.sh). linux/fs.h comes before any C library header that also
 * names the RWF_ flags, so that those definitions step aside. */
#include <fcntl.h>
#include <linux/audit.h>
#include <linux/filter.h>
#include <linux/fs.h>
#include <linux/seccomp.h>
#include <stddef.h>
#include <sys/mman.h>
#include <sys/syscall.h>

#if !defined(__x86_64__)
#error "the filter and its probe are written for x86_64 only"
#endif

#define X32_BIT 0x40000000u
/* Sets file attributes, the synchronous one among them, from behind a pointer (Linux 6.17). */
#define NR_FILE_SETATTR 469
#ifdef SYS_file_setattr
_Static_assert(SYS_file_setattr == NR_FILE_SETATTR, "file_setattr has another number");
#endif

#define OPEN_SYNC_BITS ((unsigned)(O_SYNC | O_DSYNC))
#define WRITE_SYNC_BITS ((unsigned)(RWF_SYNC | RWF_DSYNC))

#define LOAD(field) BPF_STMT(BPF_LD | BPF_W | BPF_ABS, (unsigned)offsetof(struct seccomp_data, field))
/* The low 32 bits of argument n (little-endian). */
#define LOAD_ARG(n)                                                                                \
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS,                                                             \
             (unsigned)(offsetof(struct seccomp_data, args) + 8 * (n)))
#define IF_EQUAL(value, then, otherwise) BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, value, then, otherwise)
#define ALLOW BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW)
#define KILL BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_KILL_PROCESS)
/* Success, errno 0, without running the call. */
#define ANSWER_SUCCESS BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | 0)

#define SUPPRESS(nr) IF_EQUAL(nr, 0, 1), ANSWER_SUCCESS
#define KILL_CALL(nr) IF_EQUAL(nr, 0, 1), KILL
#define KILL_WITH_BITS(nr, arg, bits)                                                              \
    IF_EQUAL(nr, 0, 4), LOAD_ARG(arg), BPF_JUMP(BPF_JMP | BPF_JSET | BPF_K, bits, 0, 1), KILL, ALLOW

static struct sock_filter filter_program[] = {
    LOAD(arch),
    IF_EQUAL(AUDIT_ARCH_X86_64, 1, 0),
    KILL,
    LOAD(nr),
    BPF_JUMP(BPF_JMP | BPF_JGE | BPF_K, X32_BIT, 0, 1),
    KILL,

    SUPPRESS(SYS_fsync),
    SUPPRESS(SYS_fdatasync),
    SUPPRESS(SYS_sync),
    SUPPRESS(SYS_syncfs),
    SUPPRESS(SYS_sync_file_range),
    SUPPRESS(SYS_msync),

    KILL_WITH_BITS(SYS_open, 1, OPEN_SYNC_BITS),
    KILL_WITH_BITS(SYS_openat, 2, OPEN_SYNC_BITS),
    KILL_WITH_BITS(SYS_open_by_handle_at, 2, OPEN_SYNC_BITS),
    KILL_WITH_BITS(SYS_pwritev2, 5, WRITE_SYNC_BITS),
    KILL_WITH_BITS(SYS_mmap, 3, MAP_SYNC),

    KILL_CALL(SYS_openat2),
    KILL_CALL(SYS_io_uring_setup),
    KILL_CALL(SYS_io_uring_enter),
    KILL_CALL(SYS_io_uring_register),
    KILL_CALL(SYS_io_submit),
    KILL_CALL(NR_FILE_SETATTR),

    IF_EQUAL(SYS_ioctl, 0, 5),
    LOAD_ARG(1),
    IF_EQUAL((unsigned)FS_IOC_SETFLAGS, 1, 0),
    IF_EQUAL((unsigned)FS_IOC_FSSETXATTR, 0, 1),
    KILL,
    ALLOW,

    ALLOW,
};

#endif
