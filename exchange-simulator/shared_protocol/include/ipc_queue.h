#pragma once
// ============================================================================
//  ipc_queue.h — Shared Memory IPC Queue for Gateway ↔ Engine Communication
// ============================================================================
//
//  Replaces UNIX domain socket IPC with zero-syscall lock-free SPSC queues.
//  Each message is exactly 128 bytes (2 cache lines) for optimal throughput.
//
//  Architecture:
//    Gateway → Engine:  orders (NewOrder, CancelOrder, ModifyOrder)
//    Engine → Gateway:  execution reports
//
//  Both queues are located in a single shared memory segment.
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <type_traits>
#include <messages.h>
#include <spsc_queue.h>
#include <shm_utils.h>

namespace exchange {

// ============================================================================
//  IPCMessage — Fixed 128-byte IPC container (2 cache lines)
// ============================================================================
//
//  Must fit any message type: NewOrder(48B), CancelOrder(40B),
//  ModifyOrder(56B), ExecutionReport(64B).
//
//  Layout:
//  ┌───────────┬───────────┬──────────┬──────────┬─────────────────────┐
//  │ msg_type  │ msg_len   │ session  │ seq_num  │ payload (116 bytes) │
//  │  2 bytes  │  2 bytes  │  4 bytes │  4 bytes │                     │
//  └───────────┴───────────┴──────────┴──────────┴─────────────────────┘
//
#pragma pack(push, 1)
struct alignas(128) IPCMessage {
    uint16_t msg_type;      // MsgType enum
    uint16_t msg_len;       // Payload length
    uint32_t session_id;    // Session routing info (for return path)
    uint32_t seq_num;       // Monotonic sequence number (gap detection)
    uint8_t  payload[116];  // Fits all message types (was 120, 4B moved to seq)

    // Zero-copy read accessor with prefetch hint
    template <typename T>
    const T* as() const noexcept {
        static_assert(sizeof(T) <= sizeof(payload));
        __builtin_prefetch(payload, 0, 3);  // Prefetch into L1 for read
        return reinterpret_cast<const T*>(payload);
    }

    template <typename T>
    T* as_mut() noexcept {
        static_assert(sizeof(T) <= sizeof(payload));
        return reinterpret_cast<T*>(payload);
    }

    // Populate from a message struct
    template <typename T>
    void set(MsgType type, uint32_t sid, const T& msg) noexcept {
        static_assert(std::is_trivially_copyable_v<T>);
        static_assert(sizeof(T) <= sizeof(payload));
        msg_type   = static_cast<uint16_t>(type);
        msg_len    = static_cast<uint16_t>(sizeof(T));
        session_id = sid;
        // seq_num is set externally by the caller if needed
        std::memcpy(payload, &msg, sizeof(T));
    }
};
#pragma pack(pop)
static_assert(sizeof(IPCMessage) == 128);
static_assert(std::is_trivially_copyable_v<IPCMessage>);

// ============================================================================
//  IPC Queue Capacities
// ============================================================================
//
//  64K slots × 128B = 8 MB per queue, 16 MB total.
//  Power-of-2 for bitwise masking.
//  At 1M msg/s, provides 65ms of buffering before overflow.
//  Fits in 4 × 2MB huge pages, reducing TLB pressure.
//
inline constexpr size_t IPC_QUEUE_CAPACITY = 65536;  // 64K slots, power of 2

// ============================================================================
//  IPCQueues — Shared memory layout containing both directional queues
// ============================================================================
struct alignas(CACHE_LINE_SIZE) IPCQueues {
    SPSCQueue<IPCMessage, IPC_QUEUE_CAPACITY> gw_to_engine;
    SPSCQueue<IPCMessage, IPC_QUEUE_CAPACITY> engine_to_gw;
};

// ============================================================================
//  Shared Memory Names
// ============================================================================
inline constexpr const char* SHM_IPC_QUEUES = "/exchange_ipc_queues";

// ============================================================================
//  Helper: Initialize the IPC queues
// ============================================================================

// Creates (producer side) or attaches (consumer side) to shared memory queues
inline IPCQueues* init_ipc_queues(bool create) {
    return init_shm<IPCQueues>(SHM_IPC_QUEUES, create);
}

} // namespace exchange
