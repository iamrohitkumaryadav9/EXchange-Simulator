#pragma once
// ============================================================================
//  gateway.h — Order Gateway: TCP + SHM front-end + Sharded SPSC IPC
// ============================================================================
//
//  Architecture (sharded):
//    Trader Clients ←(TCP or SHM)→ Gateway ←(N SPSC queues)→ Shard[0..N-1]
//
//  The gateway:
//    1. Accepts TCP connections AND SHM connections from trader clients
//    2. Validates and rate-limits incoming orders
//    3. Routes orders to the correct shard via symbol_to_shard(symbol_id)
//    4. Pushes validated orders to shard-specific gw_to_shard SPSC queue
//    5. Polls ALL shard_to_gw SPSC queues for execution reports
//    6. Routes execution reports back to the correct client (TCP or SHM)
//
//  The routing is deterministic and branchless:
//    shard_id = symbol_id & (NUM_SHARDS - 1)   // single AND instruction
//
// ============================================================================

#include <cstdint>
#include <vector>
#include <unordered_map>
#include <deque>
#include <messages.h>
#include <serialization.h>
#include <sharded_ipc.h>
#include <shard_config.h>
#include <rate_limiter.h>
#include <shm_client.h>
#include <journal.h>
#include <risk_engine.h>

namespace exchange {

// ============================================================================
//  Client session for TCP-connected traders
// ============================================================================
struct ClientSession {
    int      fd            = -1;
    uint32_t session_id    = 0;
    uint32_t client_id     = 0;
    uint64_t next_seq      = 1;
    bool     logged_in     = false;
    bool     is_shm        = false;  // True if this session is SHM-backed
    TcpRecvBuffer recv_buf;
    RateLimiter   rate_limiter;

    // Preserve full original client_order_id through bitmask routing
    std::unordered_map<uint32_t, uint64_t> original_ids;

    // TCP send queue
    std::deque<std::vector<uint8_t>> send_queue;
};

class Gateway {
public:
    Gateway();

    // Run the gateway event loop
    void run(uint16_t client_port);

    // Stop the gateway
    void stop() noexcept { running_ = false; }

    // Register a SHM client (co-located, zero-TCP)
    uint32_t register_shm_client(uint32_t client_id);

private:
    bool running_ = false;

    // ─── Sharded IPC: one SPSC queue pair per shard ─────────────────
    GatewayShardContext shard_ctx_{};

    // TCP client sessions (indexed by fd for O(1) access)
    std::vector<ClientSession> sessions_;

    // O(1) session_id → fd routing table (for TCP clients)
    std::vector<int> session_id_to_fd_;

    // SHM client slots (co-located traders)
    static constexpr size_t MAX_SHM_CLIENTS = 64;
    std::vector<SHMClientSlot> shm_clients_;

    // ─── Production upgrades ────────────────────────────────────────
    JournalWriter* journal_ = nullptr;
    RiskEngine*    risk_    = nullptr;

public:
    // Initialize journal (call before run())
    void init_journal(const std::string& path);

    // Initialize risk engine (call before run())
    void init_risk(uint32_t max_accounts);

private:
    // Handle new TCP client connection
    void on_client_connect(int epoll_fd, int listen_fd);

    // Handle data from a TCP client
    void on_client_data(int epoll_fd, int client_fd);

    // Poll ALL shard SPSC queues for execution reports
    void poll_engine_responses(int epoll_fd);

    // Poll SHM clients for incoming orders
    void poll_shm_clients();

    // Forward validated order to the correct shard via symbol-based routing
    void forward_to_shard(MsgType type, uint32_t session_id,
                          uint32_t symbol_id,
                          const void* msg, size_t len);

    // Enqueue message to TCP client send queue
    void enqueue_send(int epoll_fd, int client_fd, const void* data, size_t len);

    // Flush pending messages to client
    void flush_client(int epoll_fd, int client_fd);

    // Validation
    bool validate_order(const NewOrder& msg);

    // Send reject back to TCP client
    void send_reject(int epoll_fd, int client_fd, uint64_t client_order_id,
                     RejectReason reason);
};

} // namespace exchange
