// SPDX-License-Identifier: Apache-2.0
// Periodic control loops that hand experience records to a background
// reader through one anonymous pipe.
//
// Each writer process emulates a robot control loop: it sleeps until an
// absolute deadline, notes how late it woke up, "sends the action", and then
// writes one 600-byte record. The parent is the background reader. The
// program compares three loads (idle, concurrent writers, reader pauses) and
// two write modes (blocking, nonblocking), and cross-checks the kernel
// overload statistics against what the processes observed themselves.
//
// The timing columns describe the machine the program runs on; the
// consistency checks at the end of every scenario decide the exit status.

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "pipe_overload.h"

#define PERIOD_NS 10000000ull // 100 Hz control loop
#define DEADLINES 400         // 4 s per scenario
#define RECORD_BYTES 600
#define MAX_WRITERS 4
#define PAUSE_NS 500000000ull // reader stops for 0.5 s ...
#define PAUSE_EVERY_NS 1000000000ull // ... once per second

struct record {
    uint32_t writer;
    uint32_t step;
    uint64_t deadline_ns;
    uint64_t wake_ns;
    uint8_t payload[RECORD_BYTES - 24];
};

_Static_assert(sizeof(struct record) == RECORD_BYTES, "record must be 600 bytes");

struct writer_result {
    uint32_t writer;
    uint32_t steps_run;        // deadlines the loop actually served
    uint32_t deadlines_missed; // deadlines skipped because the loop was late
    uint32_t write_failures;   // EAGAIN results seen by this writer
    uint64_t late_p50_ns;
    uint64_t late_p99_ns;
    uint64_t late_max_ns;
    uint64_t write_p99_ns;
    uint64_t write_max_ns;
    uint64_t write_total_ns;
};

struct scenario {
    const char *name;
    int writers;
    int use_pipe;
    int nonblocking;
    int reader_pauses;
};

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static void sleep_until(uint64_t deadline_ns) {
    struct timespec ts = {(time_t)(deadline_ns / 1000000000ull),
                          (long)(deadline_ns % 1000000000ull)};
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {
    }
}

static int compare_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return x < y ? -1 : x > y;
}

static uint64_t percentile(uint64_t *sorted, uint32_t count, uint32_t percent) {
    if (count == 0) {
        return 0;
    }
    uint32_t index = (uint32_t)(((uint64_t)count * percent + 99) / 100);
    if (index > 0) {
        index--;
    }
    return sorted[index < count ? index : count - 1];
}

// One control loop. Runs in a child process and never returns.
static void run_writer(const struct scenario *scenario, uint32_t writer, uint64_t start_ns,
                       int data_fd, int result_fd) {
    static uint64_t lateness[DEADLINES];
    static uint64_t write_time[DEADLINES];
    struct writer_result result = {.writer = writer};
    struct record record;
    memset(&record, 0, sizeof(record));
    record.writer = writer;

    uint32_t deadline_index = 0;
    while (deadline_index < DEADLINES) {
        uint64_t deadline = start_ns + (uint64_t)deadline_index * PERIOD_NS;
        sleep_until(deadline);
        uint64_t wake = now_ns();
        uint64_t late = wake > deadline ? wake - deadline : 0;

        // The action leaves the controller here, before the record is
        // written, so a slow write can only delay later periods.
        uint32_t step = result.steps_run;
        lateness[step] = late;
        record.step = step;
        record.deadline_ns = deadline;
        record.wake_ns = wake;

        uint64_t write_ns = 0;
        if (scenario->use_pipe) {
            uint64_t before = now_ns();
            ssize_t written = write(data_fd, &record, sizeof(record));
            write_ns = now_ns() - before;
            if (written == -1 && errno == EAGAIN) {
                result.write_failures++;
            } else if (written != (ssize_t)sizeof(record)) {
                _exit(2);
            }
        }
        write_time[step] = write_ns;
        result.write_total_ns += write_ns;
        result.steps_run++;

        // Serve the next deadline that is still in the future; every
        // deadline that already passed is a missed period.
        uint64_t finished = now_ns();
        uint32_t next = deadline_index + 1;
        while (next < DEADLINES && start_ns + (uint64_t)next * PERIOD_NS <= finished) {
            result.deadlines_missed++;
            next++;
        }
        deadline_index = next;
    }

    qsort(lateness, result.steps_run, sizeof(uint64_t), compare_u64);
    qsort(write_time, result.steps_run, sizeof(uint64_t), compare_u64);
    result.late_p50_ns = percentile(lateness, result.steps_run, 50);
    result.late_p99_ns = percentile(lateness, result.steps_run, 99);
    result.late_max_ns = result.steps_run ? lateness[result.steps_run - 1] : 0;
    result.write_p99_ns = percentile(write_time, result.steps_run, 99);
    result.write_max_ns = result.steps_run ? write_time[result.steps_run - 1] : 0;

    if (write(result_fd, &result, sizeof(result)) != (ssize_t)sizeof(result)) {
        _exit(3);
    }
    _exit(0);
}

static uint64_t max_u64(uint64_t a, uint64_t b) {
    return a > b ? a : b;
}

// Returns 0 when every consistency check of the scenario holds.
static int run_scenario(const struct scenario *scenario) {
    int data[2];
    int results[2];
    if (pipe(data) != 0 || pipe(results) != 0) {
        perror("pipe");
        return 1;
    }
    if (scenario->nonblocking) {
        fcntl(data[1], F_SETFL, fcntl(data[1], F_GETFL) | O_NONBLOCK);
    }

    uint64_t start_ns = now_ns() + 300000000ull;
    pid_t children[MAX_WRITERS];
    for (int i = 0; i < scenario->writers; i++) {
        children[i] = fork();
        if (children[i] == 0) {
            close(data[0]);
            close(results[0]);
            run_writer(scenario, (uint32_t)i, start_ns, data[1], results[1]);
        }
    }
    close(results[1]);

    // Background reader. The parent keeps the write end open until the
    // statistics are read, so it stops when all writers have reported
    // instead of waiting for end-of-file.
    uint32_t received[MAX_WRITERS] = {0};
    uint32_t next_step[MAX_WRITERS] = {0};
    uint32_t gaps[MAX_WRITERS] = {0};
    uint32_t out_of_order = 0;
    fcntl(data[0], F_SETFL, fcntl(data[0], F_GETFL) | O_NONBLOCK);
    fcntl(results[0], F_SETFL, fcntl(results[0], F_GETFL) | O_NONBLOCK);

    struct writer_result writer_results[MAX_WRITERS];
    int reported = 0;
    while (reported < scenario->writers) {
        uint64_t now = now_ns();
        int paused = scenario->reader_pauses && now >= start_ns &&
                     (now - start_ns) % PAUSE_EVERY_NS < PAUSE_NS;
        int progressed = 0;
        if (!paused) {
            struct record record;
            ssize_t got;
            while ((got = read(data[0], &record, sizeof(record))) == (ssize_t)sizeof(record)) {
                progressed = 1;
                if (record.writer >= MAX_WRITERS) {
                    out_of_order++;
                    continue;
                }
                if (record.step < next_step[record.writer]) {
                    out_of_order++;
                } else {
                    gaps[record.writer] += record.step - next_step[record.writer];
                    next_step[record.writer] = record.step + 1;
                }
                received[record.writer]++;
                if (scenario->reader_pauses) {
                    break; // re-check the pause window between records
                }
            }
        }
        struct writer_result one;
        if (read(results[0], &one, sizeof(one)) == (ssize_t)sizeof(one)) {
            writer_results[reported++] = one;
            progressed = 1;
        }
        if (!progressed) {
            struct timespec nap = {0, 500000};
            nanosleep(&nap, NULL);
        }
    }
    // Writers have finished; take what is still buffered.
    {
        struct record record;
        while (read(data[0], &record, sizeof(record)) == (ssize_t)sizeof(record)) {
            if (record.writer < MAX_WRITERS && record.step >= next_step[record.writer]) {
                gaps[record.writer] += record.step - next_step[record.writer];
                next_step[record.writer] = record.step + 1;
                received[record.writer]++;
            } else {
                out_of_order++;
            }
        }
    }

    int child_failures = 0;
    for (int i = 0; i < scenario->writers; i++) {
        int status = 0;
        waitpid(children[i], &status, 0);
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            child_failures++;
        }
    }

    struct pipe_overload_report kernel;
    memset(&kernel, 0, sizeof(kernel));
    int ioctl_result = ioctl(data[0], PIPE_IOC_GET_OVERLOAD, &kernel);

    uint64_t steps = 0, missed = 0, failures = 0, write_total = 0;
    uint64_t late_p50 = 0, late_p99 = 0, late_max = 0, write_p99 = 0, write_max = 0;
    uint64_t total_received = 0, total_gaps = 0, trailing_missing = 0;
    for (int i = 0; i < scenario->writers; i++) {
        const struct writer_result *r = &writer_results[i];
        steps += r->steps_run;
        missed += r->deadlines_missed;
        failures += r->write_failures;
        write_total += r->write_total_ns;
        // Worst writer for every latency column.
        late_p50 = max_u64(late_p50, r->late_p50_ns);
        late_p99 = max_u64(late_p99, r->late_p99_ns);
        late_max = max_u64(late_max, r->late_max_ns);
        write_p99 = max_u64(write_p99, r->write_p99_ns);
        write_max = max_u64(write_max, r->write_max_ns);
        total_received += received[r->writer];
        total_gaps += gaps[r->writer];
        // Steps lost after the last record that did arrive leave no gap
        // between two received records.
        trailing_missing += r->steps_run - next_step[r->writer];
    }
    uint64_t lost = scenario->use_pipe ? total_gaps + trailing_missing : 0;

    printf("PIPE_LOOP_ROW scenario=%s writers=%d steps=%llu missed=%llu "
           "late_p50_us=%llu late_p99_us=%llu late_max_us=%llu "
           "write_p99_us=%llu write_max_us=%llu write_total_us=%llu "
           "received=%llu lost=%llu user_eagain=%llu "
           "k_blocked=%llu k_blocked_us=%llu k_eagain=%llu k_peak=%llu k_capacity=%llu\n",
           scenario->name, scenario->writers, (unsigned long long)steps,
           (unsigned long long)missed, (unsigned long long)(late_p50 / 1000),
           (unsigned long long)(late_p99 / 1000), (unsigned long long)(late_max / 1000),
           (unsigned long long)(write_p99 / 1000), (unsigned long long)(write_max / 1000),
           (unsigned long long)(write_total / 1000), (unsigned long long)total_received,
           (unsigned long long)lost, (unsigned long long)failures,
           (unsigned long long)kernel.blocked_writes,
           (unsigned long long)(kernel.blocked_write_nanos / 1000),
           (unsigned long long)kernel.nonblocking_write_failures,
           (unsigned long long)kernel.max_occupied_bytes,
           (unsigned long long)kernel.capacity_bytes);

    int bad = 0;
#define REQUIRE(cond, msg)                                                     \
    do {                                                                       \
        if (!(cond)) {                                                         \
            printf("PIPE_LOOP_CHECK_FAILED scenario=%s: %s\n", scenario->name, msg); \
            bad = 1;                                                           \
        }                                                                      \
    } while (0)

    REQUIRE(child_failures == 0, "a writer exited abnormally");
    REQUIRE(ioctl_result == 0, "PIPE_IOC_GET_OVERLOAD failed");
    REQUIRE(out_of_order == 0, "records arrived out of order");
    REQUIRE(steps + missed == (uint64_t)scenario->writers * DEADLINES,
            "served and missed deadlines do not add up");
    if (scenario->use_pipe) {
        REQUIRE(kernel.nonblocking_write_failures == failures,
                "kernel EAGAIN total differs from the writers' own counts");
        REQUIRE(lost == failures, "missing step numbers differ from failed writes");
        REQUIRE(total_received + failures == steps, "received + failed != attempted");
        REQUIRE(kernel.blocked_write_nanos <= write_total,
                "kernel wait exceeds the time spent inside write()");
        REQUIRE(kernel.max_occupied_bytes <= kernel.capacity_bytes, "peak exceeds capacity");
        REQUIRE(kernel.max_occupied_bytes % RECORD_BYTES == 0,
                "peak is not a whole number of records");
        if (scenario->nonblocking) {
            REQUIRE(kernel.blocked_writes == 0, "nonblocking writers were counted as blocked");
        } else {
            REQUIRE(failures == 0 && lost == 0, "blocking writers lost records");
        }
        if (scenario->reader_pauses) {
            if (scenario->nonblocking) {
                REQUIRE(failures > 0, "a paused reader did not cause any EAGAIN");
            } else {
                REQUIRE(kernel.blocked_writes > 0, "a paused reader did not block any writer");
            }
        }
    }
#undef REQUIRE

    close(data[0]);
    close(data[1]);
    close(results[0]);
    return bad;
}

int main(void) {
    static const struct scenario scenarios[] = {
        {"idle", 1, 0, 0, 0},
        {"concurrent-blocking", MAX_WRITERS, 1, 0, 0},
        {"concurrent-nonblocking", MAX_WRITERS, 1, 1, 0},
        {"paused-reader-blocking", MAX_WRITERS, 1, 0, 1},
        {"paused-reader-nonblocking", MAX_WRITERS, 1, 1, 1},
    };
    printf("PIPE_LOOP_CONFIG period_us=%llu deadlines=%d record_bytes=%d pause_ms=%llu/%llu\n",
           (unsigned long long)(PERIOD_NS / 1000), DEADLINES, RECORD_BYTES,
           (unsigned long long)(PAUSE_NS / 1000000), (unsigned long long)(PAUSE_EVERY_NS / 1000000));
    int bad = 0;
    for (size_t i = 0; i < sizeof(scenarios) / sizeof(scenarios[0]); i++) {
        bad |= run_scenario(&scenarios[i]);
        fflush(stdout);
    }
    printf(bad ? "PIPE_LOOP_FAILED\n" : "PIPE_LOOP_PASSED\n");
    return bad;
}
