// SPDX-License-Identifier: Apache-2.0
// Pipe overload statistics: PIPE_IOC_GET_OVERLOAD / PIPE_IOC_RESET_OVERLOAD.
//
// Every kernel counter is compared with a ground truth that user space
// constructs deterministically: the number of nonblocking writes that are
// known to fail, the number of blocking writes that are known to wait, and
// the largest number of bytes that was ever buffered.

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "pipe_overload.h"

#define PAGE 4096
#define RECORD 600

static int tests_pass;
static int tests_fail;

#define TEST(cond, msg)                                                        \
    do {                                                                       \
        if (cond) {                                                            \
            tests_pass++;                                                      \
            printf("  PASS: %s\n", msg);                                       \
        } else {                                                               \
            tests_fail++;                                                      \
            printf("  FAIL: %s (%s:%d)\n", msg, __FILE__, __LINE__);           \
        }                                                                      \
    } while (0)

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static void sleep_ms(long ms) {
    struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) != 0 && errno == EINTR) {
    }
}

static struct pipe_overload_report report_of(int fd) {
    struct pipe_overload_report report;
    memset(&report, 0xff, sizeof(report));
    if (ioctl(fd, PIPE_IOC_GET_OVERLOAD, &report) != 0) {
        printf("  ioctl(PIPE_IOC_GET_OVERLOAD) failed: %s\n", strerror(errno));
    }
    return report;
}

static void set_nonblocking(int fd, int enabled) {
    int flags = fcntl(fd, F_GETFL);
    flags = enabled ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    fcntl(fd, F_SETFL, flags);
}

// Writes exactly `bytes` bytes of filler; the pipe must have room.
static int fill(int fd, size_t bytes) {
    char chunk[PAGE];
    memset(chunk, 'f', sizeof(chunk));
    while (bytes > 0) {
        size_t step = bytes < sizeof(chunk) ? bytes : sizeof(chunk);
        ssize_t written = write(fd, chunk, step);
        if (written <= 0) {
            return -1;
        }
        bytes -= (size_t)written;
    }
    return 0;
}

static size_t drain(int fd, size_t bytes) {
    char chunk[PAGE];
    size_t total = 0;
    while (total < bytes) {
        size_t step = bytes - total < sizeof(chunk) ? bytes - total : sizeof(chunk);
        ssize_t got = read(fd, chunk, step);
        if (got <= 0) {
            break;
        }
        total += (size_t)got;
    }
    return total;
}

// ─── 1: a fresh pipe reports zeros and its capacity on both ends ────────
static void test_fresh_pipe(void) {
    printf("Test 1: fresh pipe\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");

    struct pipe_overload_report from_reader = report_of(fds[0]);
    struct pipe_overload_report from_writer = report_of(fds[1]);
    TEST(from_reader.blocked_writes == 0 && from_reader.blocked_write_nanos == 0 &&
             from_reader.nonblocking_write_failures == 0 &&
             from_reader.max_occupied_bytes == 0,
         "all counters start at zero");
    TEST(from_reader.capacity_bytes == 65536, "default capacity is 64 KiB");
    TEST(memcmp(&from_reader, &from_writer, sizeof(from_reader)) == 0,
         "both ends report the same pipe");

    close(fds[0]);
    close(fds[1]);
}

// ─── 2: the high-water mark keeps the peak, not the current level ───────
static void test_high_water_mark(void) {
    printf("Test 2: high-water mark\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");

    TEST(fill(fds[1], 3000) == 0, "wrote 3000 bytes");
    TEST(report_of(fds[0]).max_occupied_bytes == 3000, "peak is 3000 after first write");
    TEST(drain(fds[0], 3000) == 3000, "drained 3000 bytes");
    TEST(fill(fds[1], 1000) == 0, "wrote 1000 bytes");

    int pending = -1;
    ioctl(fds[0], FIONREAD, &pending);
    TEST(pending == 1000, "FIONREAD sees only the current 1000 bytes");
    TEST(report_of(fds[0]).max_occupied_bytes == 3000, "peak is still 3000");

    close(fds[0]);
    close(fds[1]);
}

// ─── 3: each failed nonblocking write is counted exactly once ───────────
static void test_nonblocking_failures(void) {
    printf("Test 3: nonblocking write failures\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");
    set_nonblocking(fds[1], 1);

    char record[RECORD];
    memset(record, 'r', sizeof(record));
    int user_failures = 0;
    for (int i = 0; i < 5; i++) {
        if (write(fds[1], record, sizeof(record)) == -1 && errno == EAGAIN) {
            user_failures++;
        }
    }
    struct pipe_overload_report report = report_of(fds[0]);
    TEST(user_failures == 5, "user space saw 5 EAGAIN results");
    TEST(report.nonblocking_write_failures == 5, "kernel counted 5 failures");
    TEST(report.blocked_writes == 0 && report.blocked_write_nanos == 0,
         "nonblocking failures are not counted as blocked writes");
    TEST(report.max_occupied_bytes == PAGE, "peak equals the full page");

    // A successful nonblocking write must not be counted.
    TEST(drain(fds[0], PAGE) == PAGE, "drained the page");
    TEST(write(fds[1], record, sizeof(record)) == RECORD, "nonblocking write succeeds");
    TEST(report_of(fds[0]).nonblocking_write_failures == 5, "success leaves the count at 5");

    close(fds[0]);
    close(fds[1]);
}

// ─── 4: the kernel sums failures of several writer processes ────────────
static void test_multi_writer_failures(void) {
    printf("Test 4: failures summed over writer processes\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");
    set_nonblocking(fds[1], 1);

    const int attempts[3] = {3, 7, 11};
    int reported = 0;
    for (int i = 0; i < 3; i++) {
        pid_t child = fork();
        if (child == 0) {
            char record[RECORD];
            memset(record, 'a' + i, sizeof(record));
            int failures = 0;
            for (int n = 0; n < attempts[i]; n++) {
                if (write(fds[1], record, sizeof(record)) == -1 && errno == EAGAIN) {
                    failures++;
                }
            }
            _exit(failures);
        }
        int status = 0;
        waitpid(child, &status, 0);
        reported += WIFEXITED(status) ? WEXITSTATUS(status) : -1000;
    }
    struct pipe_overload_report report = report_of(fds[0]);
    TEST(reported == 21, "writers reported 3 + 7 + 11 failures");
    TEST(report.nonblocking_write_failures == 21,
         "reader sees the sum without help from the writers");

    close(fds[0]);
    close(fds[1]);
}

// ─── 5: a blocked write is counted while waiting, timed on return ───────
static void test_blocked_write(void) {
    printf("Test 5: blocked write\n");
    int fds[2];
    int timing[2];
    TEST(pipe(fds) == 0 && pipe(timing) == 0, "pipes created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");

    pid_t child = fork();
    if (child == 0) {
        char record[RECORD];
        memset(record, 'b', sizeof(record));
        uint64_t before = now_ns();
        ssize_t written = write(fds[1], record, sizeof(record));
        uint64_t elapsed = now_ns() - before;
        (void)!write(timing[1], &elapsed, sizeof(elapsed));
        _exit(written == RECORD ? 0 : 1);
    }

    sleep_ms(300);
    struct pipe_overload_report waiting = report_of(fds[0]);
    TEST(waiting.blocked_writes == 1, "wait is visible while the writer is still blocked");
    TEST(waiting.blocked_write_nanos == 0, "duration is not added before the call returns");

    TEST(drain(fds[0], PAGE) == PAGE, "reader drained the page");
    int status = -1;
    waitpid(child, &status, 0);
    uint64_t user_elapsed = 0;
    TEST(read(timing[0], &user_elapsed, sizeof(user_elapsed)) == sizeof(user_elapsed),
         "writer reported its own write duration");

    struct pipe_overload_report done = report_of(fds[0]);
    printf("  kernel blocked %llu ns, writer measured %llu ns\n",
           (unsigned long long)done.blocked_write_nanos, (unsigned long long)user_elapsed);
    TEST(WIFEXITED(status) && WEXITSTATUS(status) == 0, "blocked write completed");
    TEST(done.blocked_writes == 1, "one blocked write in total");
    TEST(done.blocked_write_nanos >= 250000000ull, "kernel wait covers the 300 ms pause");
    TEST(done.blocked_write_nanos <= user_elapsed,
         "kernel wait is not longer than the whole write call");
    TEST(done.nonblocking_write_failures == 0, "no nonblocking failure recorded");

    close(fds[0]);
    close(fds[1]);
    close(timing[0]);
    close(timing[1]);
}

// ─── 6: one write call that waits several times is one blocked write ────
static void test_repeated_waits_one_call(void) {
    printf("Test 6: repeated waits within one write call\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");

    pid_t child = fork();
    if (child == 0) {
        static char big[3 * PAGE];
        memset(big, 'c', sizeof(big));
        ssize_t written = write(fds[1], big, sizeof(big));
        _exit(written == (ssize_t)sizeof(big) ? 0 : 1);
    }

    // Four pages pass through a one-page pipe, so the writer is woken and
    // has to wait again several times.
    size_t drained = 0;
    for (int i = 0; i < 4; i++) {
        sleep_ms(50);
        drained += drain(fds[0], PAGE);
    }
    int status = -1;
    waitpid(child, &status, 0);
    struct pipe_overload_report report = report_of(fds[0]);
    TEST(drained == 4 * PAGE, "reader received all four pages");
    TEST(WIFEXITED(status) && WEXITSTATUS(status) == 0, "large write completed");
    TEST(report.blocked_writes == 1, "several waits of one call count once");
    TEST(report.blocked_write_nanos >= 100000000ull, "duration spans all the waits");
    TEST(report.max_occupied_bytes == PAGE, "peak never exceeds the capacity");

    close(fds[0]);
    close(fds[1]);
}

// ─── 7: a writer woken by reader close still closes its wait record ─────
static void test_reader_close_wakes_writer(void) {
    printf("Test 7: reader closes while a writer is blocked\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");

    pid_t child = fork();
    if (child == 0) {
        signal(SIGPIPE, SIG_IGN);
        close(fds[0]);
        char record[RECORD];
        memset(record, 'd', sizeof(record));
        ssize_t written = write(fds[1], record, sizeof(record));
        _exit(written == -1 && errno == EPIPE ? 0 : 1);
    }

    sleep_ms(200);
    close(fds[0]);
    int status = -1;
    waitpid(child, &status, 0);
    struct pipe_overload_report report = report_of(fds[1]);
    TEST(WIFEXITED(status) && WEXITSTATUS(status) == 0, "blocked writer got EPIPE");
    TEST(report.blocked_writes == 1, "the wait was counted");
    TEST(report.blocked_write_nanos >= 150000000ull, "the wait duration was recorded");

    close(fds[1]);
}

// ─── 8: resizing keeps the counters and updates the capacity ────────────
static void test_resize_keeps_counters(void) {
    printf("Test 8: resize\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");
    set_nonblocking(fds[1], 1);
    char record[RECORD];
    memset(record, 'e', sizeof(record));
    TEST(write(fds[1], record, sizeof(record)) == -1 && errno == EAGAIN, "write fails when full");

    TEST(fcntl(fds[1], F_SETPIPE_SZ, 4 * PAGE) == 4 * PAGE, "capacity grown to four pages");
    struct pipe_overload_report grown = report_of(fds[0]);
    TEST(grown.capacity_bytes == 4 * PAGE, "report shows the new capacity");
    TEST(grown.nonblocking_write_failures == 1 && grown.max_occupied_bytes == PAGE,
         "counters survive the resize");

    TEST(write(fds[1], record, sizeof(record)) == RECORD, "write succeeds after growing");
    struct pipe_overload_report after = report_of(fds[0]);
    TEST(after.max_occupied_bytes == PAGE + RECORD, "peak rises past the old capacity");
    TEST(after.nonblocking_write_failures == 1, "no new failure after growing");

    close(fds[0]);
    close(fds[1]);
}

// ─── 9: reset clears the counters and restarts the peak ─────────────────
static void test_reset(void) {
    printf("Test 9: reset\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");
    TEST(fcntl(fds[1], F_SETPIPE_SZ, PAGE) == PAGE, "capacity set to one page");
    TEST(fill(fds[1], PAGE) == 0, "pipe filled");
    set_nonblocking(fds[1], 1);
    char record[RECORD];
    memset(record, 'g', sizeof(record));
    TEST(write(fds[1], record, sizeof(record)) == -1 && errno == EAGAIN, "write fails when full");
    TEST(drain(fds[0], PAGE - 1000) == PAGE - 1000, "left 1000 bytes buffered");

    TEST(ioctl(fds[0], PIPE_IOC_RESET_OVERLOAD) == 0, "reset succeeds");
    struct pipe_overload_report report = report_of(fds[0]);
    TEST(report.nonblocking_write_failures == 0 && report.blocked_writes == 0 &&
             report.blocked_write_nanos == 0,
         "counters are cleared");
    TEST(report.max_occupied_bytes == 1000, "peak restarts from the buffered bytes");
    TEST(report.capacity_bytes == PAGE, "capacity is unchanged");

    close(fds[0]);
    close(fds[1]);
}

// ─── 10: invalid requests fail without side effects ─────────────────────
static void test_invalid_requests(void) {
    printf("Test 10: invalid requests\n");
    int fds[2];
    TEST(pipe(fds) == 0, "pipe created");

    errno = 0;
    TEST(ioctl(fds[0], PIPE_IOC_GET_OVERLOAD, (void *)8) == -1 && errno == EFAULT,
         "bad user pointer gives EFAULT");
    // Same command number with a different record size is another request.
    unsigned long wrong_size = _IOR('P', 0x53, uint64_t[4]);
    struct pipe_overload_report scratch;
    errno = 0;
    TEST(ioctl(fds[0], wrong_size, &scratch) == -1 && errno == ENOTTY,
         "mismatched record size gives ENOTTY");

    int regular = open("/proc/self/stat", O_RDONLY);
    if (regular >= 0) {
        errno = 0;
        TEST(ioctl(regular, PIPE_IOC_GET_OVERLOAD, &scratch) == -1,
             "request is rejected on a non-pipe file");
        close(regular);
    }

    close(fds[0]);
    close(fds[1]);
}

int main(void) {
    printf("=== pipe overload statistics ===\n");
    test_fresh_pipe();
    test_high_water_mark();
    test_nonblocking_failures();
    test_multi_writer_failures();
    test_blocked_write();
    test_repeated_waits_one_call();
    test_reader_close_wakes_writer();
    test_resize_keeps_counters();
    test_reset();
    test_invalid_requests();
    printf("=== result: %d passed, %d failed ===\n", tests_pass, tests_fail);
    return tests_fail == 0 ? 0 : 1;
}
