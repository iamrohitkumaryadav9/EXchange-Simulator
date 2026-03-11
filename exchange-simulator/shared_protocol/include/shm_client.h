#pragma once
// ============================================================================
//  shm_client.h — Shared Memory Trader Client (Bypass TCP)
// ============================================================================
//
//  For co-located traders that run on the same host as the gateway,
//  this provides a direct SPSC queue interface that completely bypasses
//  TCP networking, eliminating ~6µs of round-trip TCP overhead.
//
//  Architecture:
//    Trader ←(SPSC shared memory)→ Gateway → Engine
//
//  The SHM client creates two additional SPSC queues per client:
//    - trader_to_gw: orders from trader to gateway
//    - gw_to_trader: execution reports from gateway to trader
//
//  SHM Name format: /exchange_shm_client_<client_id>
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <cstdio>
#include <string>
#include <messages.h>
#include <spsc_queue.h>
#include <shm_utils.h>
#include <ipc_queue.h>
#include <timestamp.h>

namespace exchange {

inline constexpr size_t SHM_CLIENT_QUEUE_CAPACITY = 16384;

// ============================================================================
//  SHMClientQueues — Per-client shared memory layout
// ============================================================================
struct SHMClientQueues {
    SPSCQueue<IPCMessage, SHM_CLIENT_QUEUE_CAPACITY> trader_to_gw;
    SPSCQueue<IPCMessage, SHM_CLIENT_QUEUE_CAPACITY> gw_to_trader;
    uint32_t client_id;
    uint32_t session_id;
    std::atomic<bool> connected{false};
};

// ============================================================================
//  SHM Client Name Helper
// ============================================================================
inline std::string shm_client_name(uint32_t client_id) {
    return "/exchange_shm_client_" + std::to_string(client_id);
}

// ============================================================================
//  SHMTraderClient — Zero-TCP trader client for co-located strategies
// ============================================================================
class SHMTraderClient {
public:
    explicit SHMTraderClient(uint32_t client_id)
        : client_id_(client_id)
    {}

    // Connect to the gateway's SHM interface
    bool connect() {
        std::string name = shm_client_name(client_id_);
        try {
            queues_ = init_shm<SHMClientQueues>(name.c_str(), true);
            queues_->client_id = client_id_;
            queues_->connected.store(true, std::memory_order_release);
            std::printf("[SHM_CLIENT %u] Connected via shared memory: %s\n",
                        client_id_, name.c_str());
            return true;
        } catch (...) {
            std::fprintf(stderr,
                "[SHM_CLIENT %u] Failed to create SHM: %s\n",
                client_id_, name.c_str());
            return false;
        }
    }

    // Send a new order (zero-copy, zero-syscall)
    bool send_order(const NewOrder& order) noexcept {
        if (!queues_) [[unlikely]] return false;

        IPCMessage msg{};
        msg.set(MsgType::NEW_ORDER, queues_->session_id, order);

        return queues_->trader_to_gw.try_push(msg);
    }

    // Send a cancel order
    bool send_cancel(const CancelOrder& cancel) noexcept {
        if (!queues_) [[unlikely]] return false;

        IPCMessage msg{};
        msg.set(MsgType::CANCEL_ORDER, queues_->session_id, cancel);

        return queues_->trader_to_gw.try_push(msg);
    }

    // Send a modify order
    bool send_modify(const ModifyOrder& modify) noexcept {
        if (!queues_) [[unlikely]] return false;

        IPCMessage msg{};
        msg.set(MsgType::MODIFY_ORDER, queues_->session_id, modify);

        return queues_->trader_to_gw.try_push(msg);
    }

    // Poll for execution reports (returns nullptr if none available)
    std::optional<IPCMessage> poll_response() noexcept {
        if (!queues_) [[unlikely]] return std::nullopt;
        return queues_->gw_to_trader.try_pop();
    }

    // Busy-wait for an execution report with latency measurement
    IPCMessage wait_for_response() noexcept {
        while (true) {
            auto resp = poll_response();
            if (resp) return *resp;

#if defined(__x86_64__) || defined(_M_X64)
            __builtin_ia32_pause();
#endif
        }
    }

    uint32_t client_id() const noexcept { return client_id_; }

private:
    uint32_t client_id_;
    SHMClientQueues* queues_ = nullptr;
};

// ============================================================================
//  SHMClientSlot — Gateway-side per-client SHM connection
// ============================================================================
struct SHMClientSlot {
    uint32_t         client_id   = 0;
    uint32_t         session_id  = 0;
    SHMClientQueues* queues      = nullptr;
    bool             active      = false;
};

} // namespace exchange
