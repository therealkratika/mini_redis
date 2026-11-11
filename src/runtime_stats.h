#ifndef RUNTIME_STATS_H
#define RUNTIME_STATS_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>

struct RuntimeStats {
    std::chrono::steady_clock::time_point started_at =
        std::chrono::steady_clock::now();
    std::atomic<std::uint64_t> total_commands_processed{0};
    std::atomic<std::size_t> connected_clients{0};
};

#endif
