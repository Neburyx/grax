# Judges `strace -f -qq -o FILE` output of all system calls: every route by which the traced
# program could force data to disk must be one of the sync calls, which are counted by name. A call
# with no classification here fails the trace, so that the list grows only by review.
#
# Exit 0 when nothing is refused and the program made a sync call of its own.

BEGIN {
    split("fsync fdatasync sync syncfs sync_file_range msync", sync_order, " ")
    for (i in sync_order) is_sync[sync_order[i]] = 1

    # Calls that do not wait for data to reach the disk by themselves. rename and fadvise64 can start
    # writeback without waiting for it, which is accepted. Calls with arguments that could make
    # them wait are checked below.
    split("access arch_prctl brk chdir chmod clock_getres clock_gettime clock_nanosleep clone " \
          "clone3 close close_range dup dup2 dup3 epoll_create1 epoll_ctl epoll_pwait " \
          "epoll_wait eventfd2 execve exit exit_group faccessat faccessat2 fadvise64 " \
          "fallocate fchmod fcntl flock fork fstat fstatfs ftruncate futex getcwd getdents64 " \
          "getegid geteuid getgid getpid getppid getrandom getrlimit getrusage gettid " \
          "gettimeofday getuid ioctl ioprio_get ioprio_set kill link linkat lseek lstat " \
          "madvise mincore mkdir mkdirat mlock mmap mprotect mremap munmap nanosleep " \
          "newfstatat open openat pipe2 poll ppoll prctl pread64 preadv preadv2 prlimit64 " \
          "pwrite64 pwritev pwritev2 read readahead readlink readlinkat readv rename " \
          "renameat renameat2 restart_syscall rmdir rseq rt_sigaction rt_sigprocmask " \
          "rt_sigreturn sched_getaffinity sched_getparam sched_getscheduler " \
          "sched_setaffinity sched_setscheduler sched_yield seccomp set_robust_list " \
          "set_tid_address setpriority getpriority setrlimit sigaltstack stat statfs statx " \
          "symlink sysinfo tgkill time truncate umask uname unlink unlinkat utimensat vfork " \
          "wait4 waitid write writev socket socketpair recvmsg recvmmsg sendmsg sendto " \
          "recvfrom", names, " ")
    for (i in names) harmless[names[i]] = 1

    # Requests that neither flush, clone nor change how a file is written.
    split("TCGETS TCGETS2 TIOCGWINSZ FIONREAD FIONBIO FIOCLEX FIONCLEX FS_IOC_GETFLAGS " \
          "FS_IOC_GETVERSION FS_IOC_FIEMAP", requests, " ")
    for (i in requests) harmless_request[requests[i]] = 1
}

function refuse(why) {
    refused++
    if (refused <= 20) printf "refused: %s: %s\n", why, $0
}

{
    line = $0
    sub(/^[0-9]+[ \t]+/, "", line)
    # Paths and data are not flags.
    gsub(/"([^"\\]|\\.)*"/, "\"\"", line)

    if (line ~ /SCM_RIGHTS/) refuse("a descriptor passed over a socket")
    if (line ~ /^(\+\+\+|---) /) next
    if (line ~ /^\?\?\?\(|^<\.\.\. \?\?\? resumed/) { unreadable++; next }
    if (line ~ /^<\.\.\. [a-z0-9_]+ resumed/) next
    if (line !~ /^[a-z0-9_]+\(/) { refuse("a line this does not understand"); next }

    name = substr(line, 1, index(line, "(") - 1)
    arguments = substr(line, length(name) + 2)

    if (name in is_sync) {
        count[name]++
        # A real descriptor: not the launcher's own refused probe.
        if ((name == "fsync" || name == "fdatasync") && arguments ~ /^[0-9]/) own++
        next
    }
    if (!(name in harmless)) { refuse("a call with no classification"); next }

    if ((name == "open" || name == "openat") && arguments ~ /O_SYNC|O_DSYNC/)
        refuse("a synchronous open")
    if (name == "pwritev2" && arguments ~ /RWF_SYNC|RWF_DSYNC/) refuse("a synchronous write")
    if (name == "mmap" && arguments ~ /MAP_SYNC/) refuse("a synchronous mapping")
    if (name == "ioctl") {
        request = arguments
        sub(/^[^,]*, /, "", request)
        sub(/([,)]| <).*$/, "", request)
        if (!(request in harmless_request)) refuse("an ioctl request with no classification")
    }
}

END {
    for (i = 1; i <= 6; i++) printf "sync %s %d\n", sync_order[i], count[sync_order[i]]
    printf "unreadable %d\n", unreadable
    printf "refused %d\n", refused
    if (!own) print "refused: no fsync or fdatasync on a descriptor: nothing was exercised"
    exit (refused || !own) ? 1 : 0
}
