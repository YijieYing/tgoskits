// SPDX-License-Identifier: Apache-2.0
// User-space view of the StarryOS pipe overload statistics.
// Must match `PipeOverloadReport` in os/StarryOS/kernel/src/file/pipe.rs.

#pragma once

#include <stdint.h>
#include <sys/ioctl.h>

struct pipe_overload_report {
    // Blocking write calls that had to wait for space at least once.
    uint64_t blocked_writes;
    // Nanoseconds from the first wait of such a call until it returned.
    uint64_t blocked_write_nanos;
    // Nonblocking write calls that returned EAGAIN.
    uint64_t nonblocking_write_failures;
    // Largest number of buffered bytes observed after any write.
    uint64_t max_occupied_bytes;
    // Current capacity of the pipe in bytes.
    uint64_t capacity_bytes;
};

#define PIPE_IOC_GET_OVERLOAD _IOR('P', 0x53, struct pipe_overload_report)
#define PIPE_IOC_RESET_OVERLOAD _IO('P', 0x54)
