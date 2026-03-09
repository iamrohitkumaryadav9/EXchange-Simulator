#pragma once
// ============================================================================
//  shm_utils.h — Shared Memory Utilities
// ============================================================================
//
//  Helper functions to abstract shm_open, ftruncate, and mmap for 
//  inter-process communication structures like SPSC queues.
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

template <typename T>
T* init_shm(const char* shm_name, bool create) {
    int flags = O_RDWR;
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

    if (create) {
        if (ftruncate(fd, sizeof(T)) < 0) {
            std::fprintf(stderr, "[SHM] ftruncate failed for %s: %s\n",
                         shm_name, std::strerror(errno));
            close(fd);
            shm_unlink(shm_name);
            throw std::runtime_error("ftruncate failed");
        }
    }

    void* ptr = mmap(nullptr, sizeof(T), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        std::fprintf(stderr, "[SHM] mmap failed for %s: %s\n",
                     shm_name, std::strerror(errno));
        close(fd);
        if (create) shm_unlink(shm_name);
        throw std::runtime_error("mmap failed");
    }

    close(fd);

    if (create) {
        // Placement new to initialize lock-free structures like std::atomic
        return new (ptr) T();
    }

    return static_cast<T*>(ptr);
}

} // namespace exchange
