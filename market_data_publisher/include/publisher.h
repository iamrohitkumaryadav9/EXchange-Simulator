#pragma once
// ============================================================================
//  publisher.h — Market Data Publisher: multicast book updates and trades
// ============================================================================

#include <cstdint>
#include <messages.h>
#include <spsc_queue.h>

namespace exchange {

class Publisher {
public:
    Publisher();

    // Run the publisher event loop
    void run(const char* multicast_group, uint16_t multicast_port);

    // Stop the publisher
    void stop() noexcept { running_ = false; }

private:
    bool     running_ = false;
    int      mcast_fd_ = -1;
    uint64_t sequence_ = 1;
    SPSCQueue<MDMessage, 1024>* mdp_queue_ = nullptr;

    // Multicast a message to all subscribers
    void multicast_send(const void* data, size_t len,
                        const char* group, uint16_t port);
};

} // namespace exchange
