#pragma once
// ============================================================================
//  shm_utils.h — Shared Memory Utilities (Production-Grade)
// ============================================================================
//
//  Helper functions to abstract shm_open, ftruncate, and mmap for
//  inter-process communication structures like SPSC queues.
//
//  Optimizations:
//    1. Huge page support (MAP_HUGETLB + MADV_HUGEPAGE fallback)
//    2. mlock to prevent swapping
//    3. Prefault all pages to avoid page faults on hot path
//    4. O_CLOEXEC to prevent fd leaks
//
// ============================================================================

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <stdexcept>
#include <string>

namespace exchange {

// ─── Prefault all pages in a region ─────────────────────────────────────────
inline void shm_prefault_pages(void* ptr, size_t size) noexcept {
    volatile char* p = static_cast<volatile char*>(ptr);
    for (size_t offset = 0; offset < size; offset += 4096) {
        p[offset] = p[offset];  // Read+write to trigger COW and page allocation
    }
}

template <typename T>
T* init_shm(const char* shm_name, bool create) {
    int flags = O_RDWR | O_CLOEXEC;
    if (create) {
        flags |= O_CREAT | O_EXCL;
    }

    // Unlink first if creating to ensure fresh state
    if (create) {
        shm_unlink(shm_name);
    }

    int fd = shm_open(shm_name, flags, 0666);
    if (fd < 0) {
        if (!create && errno == ENOENT) {
            return nullptr; // Not created yet, consumer might wait
        }
        std::fprintf(stderr, "[SHM] shm_open failed for %s: %s\n",
                     shm_name, std::strerror(errno));
        throw std::runtime_error("shm_open failed");
    }

    // Round up to 2MB boundary for huge page compatibility
    constexpr size_t HUGE_PAGE_SIZE = 2 * 1024 * 1024;
    const size_t raw_size = sizeof(T);
    const size_t aligned_size = (raw_size + HUGE_PAGE_SIZE - 1) & ~(HUGE_PAGE_SIZE - 1);

    if (create) {
        if (ftruncate(fd, static_cast<off_t>(aligned_size)) < 0) {
            std::fprintf(stderr, "[SHM] ftruncate failed for %s: %s\n",
                         shm_name, std::strerror(errno));
            close(fd);
            shm_unlink(shm_name);
            throw std::runtime_error("ftruncate failed");
        }
    }

    // ─── Try MAP_HUGETLB first for TLB efficiency ───────────────────────
    void* ptr = mmap(nullptr, aligned_size, PROT_READ | PROT_WRITE,
                     MAP_SHARED | MAP_HUGETLB, fd, 0);

    if (ptr == MAP_FAILED) {
        // Fallback: regular mmap + MADV_HUGEPAGE (transparent huge pages)
        ptr = mmap(nullptr, aligned_size, PROT_READ | PROT_WRITE,
                   MAP_SHARED, fd, 0);

        if (ptr == MAP_FAILED) {
            std::fprintf(stderr, "[SHM] mmap failed for %s: %s\n",
                         shm_name, std::strerror(errno));
            close(fd);
            if (create) shm_unlink(shm_name);
            throw std::runtime_error("mmap failed");
        }

#ifdef MADV_HUGEPAGE
        madvise(ptr, aligned_size, MADV_HUGEPAGE);
#endif
        std::printf("[SHM] Mapped %s (%zu bytes, THP fallback)\n",
                    shm_name, aligned_size);
    } else {
        std::printf("[SHM] Mapped %s (%zu bytes, huge pages)\n",
                    shm_name, aligned_size);
    }

    close(fd);

    // ─── Lock pages to prevent swapping ─────────────────────────────────
    if (mlock(ptr, aligned_size) != 0) {
        // Non-fatal: may require CAP_IPC_LOCK or increased RLIMIT_MEMLOCK
        std::fprintf(stderr, "[SHM] mlock hint failed for %s (non-fatal): %s\n",
                     shm_name, std::strerror(errno));
    }

    if (create) {
        // Placement new to initialize lock-free structures (std::atomic)
        T* obj = new (ptr) T();

        // Prefault all pages to avoid page faults on hot path
        shm_prefault_pages(ptr, aligned_size);

        return obj;
    }

    // Prefault even for the consumer side
    shm_prefault_pages(ptr, aligned_size);

    return static_cast<T*>(ptr);
}

} // namespace exchange
