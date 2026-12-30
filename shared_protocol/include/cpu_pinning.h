#pragma once
// ============================================================================
//  cpu_pinning.h — CPU Core Affinity and Isolation Utilities
// ============================================================================
//
//  Pin threads to specific CPU cores to eliminate context switch jitter
//  and ensure cache locality. Critical for latency-sensitive hot paths.
//
//  Usage:
//    pin_to_core(4);  // Pin current thread to core 4
//
//  Recommended core layout (single-host):
//    Core 0:   OS + misc
//    Core 1:   Trader Client Simulators
//    Core 2-3: Order Gateway (acceptor + I/O)
//    Core 4:   Matching Engine (ISOLATED — most critical)
//    Core 5:   Market Data Publisher
//
//  Kernel boot: isolcpus=2,3,4,5 nohz_full=2,3,4,5 rcu_nocbs=2,3,4,5
//
// ============================================================================

#include <cstdint>
#include <cstdio>
#include <cerrno>
#include <cstring>
#include <sched.h>
#include <pthread.h>
#include <unistd.h>

namespace exchange {

// ─── Pin current thread to a specific CPU core ──────────────────────────────
inline bool pin_to_core(int core_id) noexcept {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);

    int rc = sched_setaffinity(0, sizeof(cpu_set_t), &cpuset);
    if (rc != 0) [[unlikely]] {
        std::fprintf(stderr,
            "[CPU_PIN] Failed to pin to core %d: %s\n",
            core_id, std::strerror(errno));
        return false;
    }

    std::printf("[CPU_PIN] Pinned thread (tid=%d) to core %d\n",
                static_cast<int>(gettid()), core_id);
    return true;
}

// ─── Pin a specific pthread to a core ───────────────────────────────────────
inline bool pin_thread_to_core(pthread_t thread, int core_id) noexcept {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);

    int rc = pthread_setaffinity_np(thread, sizeof(cpu_set_t), &cpuset);
    if (rc != 0) [[unlikely]] {
        std::fprintf(stderr,
            "[CPU_PIN] pthread_setaffinity_np failed for core %d: %s\n",
            core_id, std::strerror(rc));
        return false;
    }
    return true;
}

// ─── Set real-time FIFO scheduling priority ─────────────────────────────────
inline bool set_realtime_priority(int priority = 50) noexcept {
    sched_param param{};
    param.sched_priority = priority;

    int rc = sched_setscheduler(0, SCHED_FIFO, &param);
    if (rc != 0) [[unlikely]] {
        std::fprintf(stderr,
            "[CPU_PIN] Failed to set SCHED_FIFO priority %d: %s\n",
            priority, std::strerror(errno));
        return false;
    }

    std::printf("[CPU_PIN] Set SCHED_FIFO priority %d\n", priority);
    return true;
}

// ─── Query current core assignment ──────────────────────────────────────────
inline int get_current_core() noexcept {
    return sched_getcpu();
}

// ─── Get number of available cores ──────────────────────────────────────────
inline int get_num_cores() noexcept {
    return static_cast<int>(sysconf(_SC_NPROCESSORS_ONLN));
}

// ─── Default core assignments ───────────────────────────────────────────────
struct CoreLayout {
    int gateway_acceptor = 2;
    int gateway_io       = 3;
    int matching_engine  = 4;   // Most critical — should be isolated
    int market_data_pub  = 5;
    int trader_client    = 1;
};

inline constexpr CoreLayout DEFAULT_CORES{};

} // namespace exchange
