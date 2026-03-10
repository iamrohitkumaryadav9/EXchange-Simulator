#pragma once
// ============================================================================
//  gateway.h — Order Gateway: TCP front-end for trader clients
// ============================================================================

#include <cstdint>
#include <vector>
#include <unordered_map>
#include <messages.h>
#include <serialization.h>
#include <deque>

namespace exchange {

struct ClientSession {
    int      fd;
    uint32_t session_id;
    uint32_t client_id;
    uint64_t next_seq;
    bool     logged_in;
    TcpRecvBuffer recv_buf;

    // Preserve full original client_order_id through bitmask routing.
    // Key = lower 32 bits (routed via engine), Value = original full 64-bit ID.
    std::unordered_map<uint32_t, uint64_t> original_ids;

    std::deque<std::vector<uint8_t>> send_queue;

    ClientSession() : fd(-1), session_id(0), client_id(0), next_seq(1), logged_in(false) {}
};

class Gateway {
public:
    Gateway();

    // Run the gateway event loop
    void run(uint16_t client_port, const char* engine_socket_path);

    // Stop the gateway
    void stop() noexcept { running_ = false; }

private:
    bool running_ = false;
    int  engine_fd_ = -1;     // UNIX socket to matching engine
    TcpRecvBuffer engine_recv_buf_; // Buffer for engine ExecutionReports

    // O(1) array routing, indexed directly by fd.
    // Capacity expanded as needed. `fd == -1` means inactive.
    std::vector<ClientSession> sessions_;

    // Handle new TCP client connection
    void on_client_connect(int epoll_fd, int listen_fd);

    // Handle data from a client
    void on_client_data(int epoll_fd, int client_fd);

    // Handle data from the engine
    void on_engine_data(int epoll_fd);

    // Forward validated order to engine
    void forward_to_engine(const void* msg, size_t len);

    // Enqueue message to client send queue
    void enqueue_send(int epoll_fd, int client_fd, const void* data, size_t len);

    // Flush pending messages to client
    void flush_client(int epoll_fd, int client_fd);

    // Validation
    bool validate_new_order(const NewOrder& msg);
    bool validate_cancel(const CancelOrder& msg);
    bool validate_modify(const ModifyOrder& msg);

    // Send reject back to client
    void send_reject(int client_fd, uint64_t client_order_id,
                     RejectReason reason);
};

} // namespace exchange
