#pragma once
// ============================================================================
//  numa_allocator.h — NUMA-Aware Memory Allocation Utilities
// ============================================================================
//
//  Provides NUMA-local memory allocation for latency-critical data structures.
//  All allocations are initialization-time only — zero hot-path impact.
//
//  When EXCHANGE_USE_NUMA is defined (and libnuma is linked):
//    • numa_alloc_local()  allocates on the NUMA node of the given CPU core
//    • numa_free_local()   frees NUMA-allocated memory
//    • numa_bind_thread()  sets the calling thread's preferred NUMA node
//
//  When EXCHANGE_USE_NUMA is NOT defined:
//    • All functions gracefully fall back to mmap(MAP_ANONYMOUS)
//    • No libnuma dependency required
//    • Identical API — callers don't need #ifdef guards
//
//  Usage:
//    void* buf = numa_alloc_local(size, cpu_core);
//    // ... use buf on thread pinned to cpu_core ...
//    numa_free_local(buf, size);
//
//  Thread binding (call after pin_to_core):
//    pin_to_core(core_id);
//    numa_bind_thread(core_id);  // future allocations prefer local node
//
// ============================================================================

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cerrno>

// Linux mmap fallback
#include <sys/mman.h>

#ifdef EXCHANGE_USE_NUMA
#include <numa.h>
#include <numaif.h>
#endif

namespace exchange {

// ============================================================================
//  NUMA Node Discovery
// ============================================================================
//
//  Determine which NUMA node a CPU core belongs to.
//  Returns 0 (default node) if NUMA is unavailable.
//

inline int numa_node_for_cpu(int cpu_core) noexcept {
#ifdef EXCHANGE_USE_NUMA
    if (numa_available() < 0) {
        return 0;
    }
    int node = numa_node_of_cpu(cpu_core);
    return (node >= 0) ? node : 0;
#else
    (void)cpu_core;
    return 0;
#endif
}

// ============================================================================
//  numa_alloc_local — Allocate memory on the NUMA node of a CPU core
// ============================================================================
//
//  1. Determine NUMA node for cpu_core
//  2. Allocate with numa_alloc_onnode() for node-local placement
//  3. Fallback to mmap(MAP_ANONYMOUS) if NUMA unavailable
//
//  Memory is page-aligned and zero-initialized in both paths.
//
//  IMPORTANT: Only call during initialization. Never on the hot path.
//

inline void* numa_alloc_local(size_t size, int cpu_core) noexcept {
#ifdef EXCHANGE_USE_NUMA
    if (numa_available() >= 0) {
        int node = numa_node_of_cpu(cpu_core);
        if (node < 0) node = 0;

        void* ptr = numa_alloc_onnode(size, static_cast<unsigned>(node));
        if (ptr) {
            std::printf("[NUMA] Allocated %zu bytes on node %d (cpu %d)\n",
                        size, node, cpu_core);
            return ptr;
        }
        // Fall through to mmap fallback
        std::fprintf(stderr,
            "[NUMA] numa_alloc_onnode failed for %zu bytes on node %d, "
            "falling back to mmap\n", size, node);
    }
#else
    (void)cpu_core;
#endif

    // Fallback: standard anonymous mmap
    void* ptr = ::mmap(nullptr, size,
                       PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS,
                       -1, 0);
    if (ptr == MAP_FAILED) {
        std::fprintf(stderr,
            "[NUMA] mmap fallback failed for %zu bytes: %s\n",
            size, std::strerror(errno));
        return nullptr;
    }

    std::printf("[NUMA] Allocated %zu bytes via mmap fallback (cpu hint %d)\n",
                size, cpu_core);
    return ptr;
}

// ============================================================================
//  numa_free_local — Free NUMA-allocated (or mmap-fallback) memory
// ============================================================================

inline void numa_free_local(void* ptr, size_t size) noexcept {
    if (!ptr) return;

#ifdef EXCHANGE_USE_NUMA
    if (numa_available() >= 0) {
        numa_free(ptr, size);
        return;
    }
#endif

    ::munmap(ptr, size);
}

// ============================================================================
//  numa_bind_thread — Set preferred NUMA node for future allocations
// ============================================================================
//
//  Call after pin_to_core() in shard thread startup.
//  All subsequent memory allocations by this thread will prefer the
//  NUMA node local to cpu_core.
//
//  This affects:
//    • malloc/new (via default allocator libc hooks)
//    • mmap (first-touch policy on the local node)
//    • stack growth pages
//

inline void numa_bind_thread(int cpu_core) noexcept {
#ifdef EXCHANGE_USE_NUMA
    if (numa_available() >= 0) {
        int node = numa_node_of_cpu(cpu_core);
        if (node < 0) node = 0;

        numa_set_preferred(node);
        std::printf("[NUMA] Thread bound to node %d (cpu %d)\n",
                    node, cpu_core);
        return;
    }
#endif

    (void)cpu_core;
    std::printf("[NUMA] NUMA not available, thread binding skipped (cpu %d)\n",
                cpu_core);
}

// ============================================================================
//  numa_get_num_nodes — Query total NUMA nodes in the system
// ============================================================================

inline int numa_get_num_nodes() noexcept {
#ifdef EXCHANGE_USE_NUMA
    if (numa_available() >= 0) {
        return numa_max_node() + 1;
    }
#endif
    return 1;
}

// ============================================================================
//  numa_prefault — Touch all pages to fault them onto the local node
// ============================================================================
//
//  After NUMA allocation, pages may still be lazily mapped. This forces
//  all pages into physical memory on the correct NUMA node.
//

inline void numa_prefault(void* ptr, size_t size) noexcept {
    if (!ptr) return;
    volatile char* p = static_cast<volatile char*>(ptr);
    for (size_t off = 0; off < size; off += 4096) {
        p[off] = p[off];
    }
}

} // namespace exchange
