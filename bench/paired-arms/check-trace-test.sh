#!/usr/bin/env bash
# The trace judge passes a clean trace and fails each forbidden route alone.
set -uo pipefail

judge=$(cd "$(dirname "$0")" && pwd)/check-trace.awk
work=$(mktemp -d) || exit 1
trap 'rm -rf "$work"' EXIT
failures=0

cat >"$work/clean" <<'END'
100  execve("/x/driver", ["driver"], 0x7ffd /* 3 vars */) = 0
100  openat(AT_FDCWD, "/data/O_SYNC", O_RDWR|O_CREAT|O_CLOEXEC, 0666) = 3
100  fsync(-1) = 0
100  write(3, "MAP_SYNC RWF_DSYNC \"quoted\"", 27) = 27
101  fdatasync(3 <unfinished ...>
100  ioctl(1, TCGETS, 0x7ffd) = -1 ENOTTY (Inappropriate ioctl for device)
101  <... fdatasync resumed>) = 0
100  sync_file_range(3, 0, 0, SYNC_FILE_RANGE_WRITE) = 0
100  mmap(NULL, 4096, PROT_READ, MAP_SHARED, 3, 0) = 0x7f00
101  ???( <unfinished ...>
100  --- SIGCHLD {si_signo=SIGCHLD} ---
100  +++ exited with 0 +++
END

# verdict STATUS WHAT FILE
verdict() {
    awk -f "$judge" "$3" >"$work/out" 2>&1
    local status=$?
    if [[ $status -eq $1 ]]; then
        echo "pass: $2"
    else
        echo "FAIL: $2 (exit $status)"
        cat "$work/out"
        failures=$((failures + 1))
    fi
}
# with WHAT LINE: the clean trace and one more line must be refused.
with() {
    { cat "$work/clean"; printf '%s\n' "$2"; } >"$work/case"
    verdict 1 "$1" "$work/case"
}

verdict 0 "a clean trace" "$work/clean"
awk -f "$judge" "$work/clean" >"$work/out"
for line in "sync fsync 1" "sync fdatasync 1" "sync sync_file_range 1" "sync msync 0" "unreadable 1" "refused 0"; do
    grep -qx "$line" "$work/out" || { echo "FAIL: the clean summary lacks: $line"; failures=$((failures + 1)); }
done

with "O_SYNC open" '100  openat(AT_FDCWD, "f", O_WRONLY|O_SYNC) = 3'
with "O_DSYNC open" '100  open("f", O_WRONLY|O_DSYNC <unfinished ...>'
with "RWF_SYNC write" '100  pwritev2(3, [{iov_base="x", iov_len=1}], 1, 0, RWF_SYNC) = 1'
with "RWF_DSYNC write" '100  pwritev2(3, [{iov_base="x", iov_len=1}], 1, 0, RWF_DSYNC) = 1'
with "MAP_SYNC mapping" '100  mmap(NULL, 4096, PROT_READ, MAP_SHARED_VALIDATE|MAP_SYNC, 3, 0) = -1'
with "clone ioctl" '100  ioctl(4, FICLONE, 3) = 0'
with "unnamed ioctl" '100  ioctl(4, _IOC(_IOC_NONE, 0x94, 0x8, 0), 0) = 0'
with "descriptor over a socket" '100  <... recvmsg resumed>{msg_control=[{cmsg_type=SCM_RIGHTS}]}, 0) = 1'
with "io_uring" '100  io_uring_setup(8, {flags=0}) = 3'
with "openat2" '100  openat2(AT_FDCWD, "f", {flags=O_RDONLY}, 24) = 3'
with "reflink copy" '100  copy_file_range(3, NULL, 4, NULL, 10, 0) = 10'
with "unknown number" '100  syscall_0x1d5(0, 0) = 0'
with "a line not understood" '100  garbled'

grep -v -e 'fdatasync' "$work/clean" >"$work/idle"
verdict 1 "no sync call of the program's own" "$work/idle"

echo "failures: $failures"
[[ $failures -eq 0 ]]
