// ============================================================================
//  publisher.cpp — Market Data Publisher implementation
// ============================================================================

#include "publisher.h"
#include <socket_utils.h>
#include <serialization.h>
#include <timestamp.h>
#include <shm_utils.h>
#include <cstdio>
#include <cstring>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#include <immintrin.h>
#endif

namespace exchange {

Publisher::Publisher() = default;

void Publisher::run(const char* multicast_group, uint16_t multicast_port) {
    std::printf("[MDP] Starting market data publisher on %s:%u\n",
                multicast_group, multicast_port);

    mcast_fd_ = create_multicast_sender();
    running_  = true;

    std::printf("[MDP] Publisher ready. Waiting for Engine SPSC queue...\n");

    while (running_) {
        // Wait until Engine creates the shared memory segment
        try {
            mdp_queue_ = init_shm<SPSCQueue<MDMessage, 1024>>("/mdp_queue", false);
            if (mdp_queue_) break;
        } catch (...) {}
        
        usleep(100'000); // Poll every 100ms
    }

    if (!running_) return;
    std::printf("[MDP] Connected to Engine SPSC queue!\n");

    while (running_) {
        auto msg = mdp_queue_->try_pop();
        if (msg) {
            // Stamp UDP tracking sequence number onto the payload header
            msg->seq_num = sequence_++;
            
            // Blast exact struct bytes (+ seq_num and length header sizes)
            size_t send_len = sizeof(uint64_t) + sizeof(uint16_t) + msg->length;
            multicast_send(&(*msg), send_len, multicast_group, multicast_port);
        } else {
            // Spin loop back-off to prevent 100% CPU burn during idle
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
            _mm_pause(); // HFT microsecond pause without kernel context switch
#else
            usleep(1);
#endif
        }
    }

    close(mcast_fd_);
    std::printf("[MDP] Stopped.\n");
}

void Publisher::multicast_send(const void* data, size_t len,
                                const char* group, uint16_t port)
{
    sockaddr_in dest{};
    dest.sin_family = AF_INET;
    dest.sin_port   = htons(port);
    inet_pton(AF_INET, group, &dest.sin_addr);

    ssize_t sent = sendto(mcast_fd_, data, len, 0,
                          reinterpret_cast<sockaddr*>(&dest), sizeof(dest));
    if (sent < 0) {
        std::printf("[MDP] Multicast send failed\n");
    }
}

} // namespace exchange
