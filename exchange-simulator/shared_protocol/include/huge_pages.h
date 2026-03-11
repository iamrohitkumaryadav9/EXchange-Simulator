#pragma once
// ============================================================================
//  huge_pages.h — Huge Page Memory Allocation Utilities
// ============================================================================
//
//  Uses 2MB huge pages to reduce TLB misses on large data structures:
//    - Order pool (2M orders × 64B = 128MB)
//    - SPSC ring buffers (64K × 128B = 8MB)
//    - Price level arrays
//
//  Prerequisites:
//    echo 256 > /proc/sys/vm/nr_hugepages   (reserve 256 × 2MB = 512MB)
//    or: hugeadm --pool-pages-min 2MB:256
//
// ============================================================================

#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sys/mman.h>

namespace exchange {

// ─── Allocate memory using huge pages (2MB) ─────────────────────────────────
//
// Falls back to regular mmap if huge pages are unavailable.
// Returns nullptr on complete failure.
//
inline void* alloc_huge(size_t size) noexcept {
    // Round up to 2MB boundary
    constexpr size_t HUGE_PAGE_SIZE = 2 * 1024 * 1024;
    size_t aligned = (size + HUGE_PAGE_SIZE - 1) & ~(HUGE_PAGE_SIZE - 1);

    // Try MAP_HUGETLB first
    void* ptr = mmap(
        nullptr,
        aligned,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB,
        -1, 0);

    if (ptr != MAP_FAILED) {
        std::printf("[HUGE_PAGES] Allocated %zu bytes (%zu MB) using huge pages\n",
                    aligned, aligned / (1024 * 1024));
        return ptr;
    }

    // Fallback: try madvise with MADV_HUGEPAGE (transparent huge pages)
    ptr = mmap(
        nullptr,
        aligned,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS,
        -1, 0);

    if (ptr != MAP_FAILED) {
#ifdef MADV_HUGEPAGE
        madvise(ptr, aligned, MADV_HUGEPAGE);
        std::printf("[HUGE_PAGES] Allocated %zu bytes using mmap + MADV_HUGEPAGE (THP fallback)\n",
                    aligned);
#else
        std::printf("[HUGE_PAGES] Allocated %zu bytes using regular mmap (no THP support)\n",
                    aligned);
#endif
        return ptr;
    }

    std::fprintf(stderr, "[HUGE_PAGES] Failed to allocate %zu bytes\n", aligned);
    return nullptr;
}

// ─── Free huge page allocation ──────────────────────────────────────────────
inline void free_huge(void* ptr, size_t size) noexcept {
    if (ptr && ptr != MAP_FAILED) {
        constexpr size_t HUGE_PAGE_SIZE = 2 * 1024 * 1024;
        size_t aligned = (size + HUGE_PAGE_SIZE - 1) & ~(HUGE_PAGE_SIZE - 1);
        munmap(ptr, aligned);
    }
}

// ─── Lock pages in memory (prevent swapping) ────────────────────────────────
inline bool lock_memory(void* ptr, size_t size) noexcept {
    if (mlock(ptr, size) != 0) {
        std::fprintf(stderr,
            "[HUGE_PAGES] mlock failed (hint: run with CAP_IPC_LOCK or increase RLIMIT_MEMLOCK)\n");
        return false;
    }
    return true;
}

// ─── Prefault pages to avoid page faults on hot path ────────────────────────
inline void prefault_pages(void* ptr, size_t size) noexcept {
    volatile char* p = static_cast<volatile char*>(ptr);
    for (size_t offset = 0; offset < size; offset += 4096) {
        p[offset] = 0;
    }
}

} // namespace exchange
