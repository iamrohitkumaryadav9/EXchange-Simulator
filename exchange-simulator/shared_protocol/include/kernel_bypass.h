#pragma once
// ============================================================================
//  kernel_bypass.h — Kernel Bypass Networking (DPDK / io_uring)
// ============================================================================
//
//  Replaces the TCP + epoll gateway with a kernel bypass networking stack
//  to eliminate syscall overhead and kernel TCP processing.
//
//  Two modes:
//    1. DPDK (primary):    full NIC control via userspace poll-mode driver
//    2. io_uring (fallback): reduced syscall overhead via io_uring
//
//  Build-time selection:
//    -DEXCHANGE_USE_DPDK    → compile DPDK path (requires libdpdk)
//    -DEXCHANGE_USE_IOURING → compile io_uring path (kernel ≥ 5.6)
//    neither                → header-only types (for testing/simulation)
//
//  Architecture:
//    NIC RX Queue → Poll Loop → Parse → Journal → Risk → Shard Router
//    Shard SPSC → Exec Report → TX Queue → NIC TX
//
//  Performance goals:
//    • Sub-10µs end-to-end network latency
//    • <1µs gateway processing
//    • Zero syscalls on the hot path
//    • Zero-copy parsing from NIC buffers
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <array>
#include <type_traits>
#include <messages.h>
#include <shard_config.h>

namespace exchange {

// ============================================================================
//  Wire Protocol Header (UDP-based for kernel bypass)
// ============================================================================
//
//  Replaces TCP framing with a simple fixed-header UDP protocol.
//  Zero-copy: reinterpret_cast directly from NIC buffer.
//
//  Layout (16 bytes):
//  ┌──────────┬──────────┬──────────┬──────────┐
//  │ magic    │ msg_type │ msg_len  │ seq_num  │
//  │ 4 bytes  │ 2 bytes  │ 2 bytes  │ 8 bytes  │
//  └──────────┴──────────┴──────────┴──────────┘
//
#pragma pack(push, 1)
struct alignas(8) WireHeader {
    uint32_t magic;      // 0x45584348 ("EXCH")
    uint16_t msg_type;   // MsgType enum
    uint16_t msg_len;    // payload length (excluding this header)
    uint64_t seq_num;    // monotonic sequence number
};
#pragma pack(pop)
static_assert(sizeof(WireHeader) == 16, "WireHeader must be 16 bytes");
static_assert(std::is_trivially_copyable_v<WireHeader>);

inline constexpr uint32_t WIRE_MAGIC = 0x45584348U; // "EXCH"


// ============================================================================
//  Packet Buffer Pool — Pre-allocated ring of packet buffers
// ============================================================================
//
//  For io_uring mode: pre-allocated buffers for registered I/O.
//  For DPDK mode: DPDK's rte_mempool handles this.
//
inline constexpr size_t PACKET_BUF_SIZE  = 2048;   // MTU + headroom
inline constexpr size_t PACKET_POOL_SIZE = 8192;    // 16MB total

struct alignas(64) PacketBuffer {
    uint16_t data_offset;     // offset to start of payload data
    uint16_t data_len;        // length of valid data
    uint32_t pool_idx;        // index in pool (for O(1) return)
    uint32_t flags;           // status flags
    uint32_t _pad;
    uint8_t  data[PACKET_BUF_SIZE];  // raw packet data
};
static_assert(std::is_trivially_copyable_v<PacketBuffer>);

// ============================================================================
//  PacketBufferPool — O(1) alloc/free without heap
// ============================================================================
//
//  Lock-free (single-threaded, no contention).
//  Uses a simple free-list with mmap backing.
//
class PacketBufferPool {
public:
    explicit PacketBufferPool(size_t capacity);
    ~PacketBufferPool();

    // Non-copyable
    PacketBufferPool(const PacketBufferPool&) = delete;
    PacketBufferPool& operator=(const PacketBufferPool&) = delete;

    // Allocate a buffer (O(1), no syscall)
    [[nodiscard]] PacketBuffer* allocate() noexcept;

    // Return a buffer to the pool (O(1))
    void release(PacketBuffer* buf) noexcept;

    // Accessors
    [[nodiscard]] size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] size_t available() const noexcept { return free_count_; }

private:
    PacketBuffer* buffers_  = nullptr;     // mmap-backed buffer array
    uint32_t*     free_list_ = nullptr;    // free index stack
    size_t        capacity_  = 0;
    size_t        free_count_ = 0;
    size_t        map_size_  = 0;
    void*         map_base_  = nullptr;
};


// ============================================================================
//  NIC Configuration
// ============================================================================
//
//  Describes the NIC port, queue counts, ring sizes, and RSS configuration.
//
struct NICConfig {
    uint16_t port_id;           // DPDK port ID (0 for first NIC)
    uint16_t num_rx_queues;     // Number of RX queues (typically 1)
    uint16_t num_tx_queues;     // Number of TX queues (typically 1)
    uint16_t rx_ring_size;      // RX descriptor ring size (4096)
    uint16_t tx_ring_size;      // TX descriptor ring size (4096)
    uint16_t _pad;

    // RSS (Receive Side Scaling) configuration
    // Steers UDP flows to specific RX queues based on hash
    uint32_t rss_key_len;       // RSS hash key length (40 for Toeplitz)
    uint8_t  rss_key[40];      // RSS hash key

    // Default configuration for single-core gateway
    static NICConfig default_config() noexcept {
        NICConfig cfg{};
        cfg.port_id       = 0;
        cfg.num_rx_queues = 1;
        cfg.num_tx_queues = 1;
        cfg.rx_ring_size  = 4096;
        cfg.tx_ring_size  = 4096;
        cfg.rss_key_len   = 0;  // RSS disabled for single-queue
        return cfg;
    }
};


// ============================================================================
//  Ethernet / IP / UDP Headers (for zero-copy parsing)
// ============================================================================
//
//  Minimal protocol headers for direct NIC buffer parsing.
//
#pragma pack(push, 1)

struct EthernetHeader {
    uint8_t  dst_mac[6];
    uint8_t  src_mac[6];
    uint16_t ether_type;        // 0x0800 = IPv4
};
static_assert(sizeof(EthernetHeader) == 14);

struct IPv4Header {
    uint8_t  version_ihl;       // version (4) + IHL (4)
    uint8_t  dscp_ecn;
    uint16_t total_length;
    uint16_t identification;
    uint16_t flags_fragment;
    uint8_t  ttl;
    uint8_t  protocol;          // 17 = UDP
    uint16_t header_checksum;
    uint32_t src_addr;
    uint32_t dst_addr;
};
static_assert(sizeof(IPv4Header) == 20);

struct UDPHeader {
    uint16_t src_port;
    uint16_t dst_port;
    uint16_t length;
    uint16_t checksum;
};
static_assert(sizeof(UDPHeader) == 8);

#pragma pack(pop)

// Total L2+L3+L4 header size for direct offset calculation
inline constexpr size_t L234_HEADER_SIZE =
    sizeof(EthernetHeader) + sizeof(IPv4Header) + sizeof(UDPHeader);
// = 14 + 20 + 8 = 42 bytes


// ============================================================================
//  Gateway Processing Statistics
// ============================================================================
struct alignas(64) GatewayStats {
    uint64_t rx_packets;         // total packets received
    uint64_t tx_packets;         // total packets sent
    uint64_t rx_bytes;           // total bytes received
    uint64_t tx_bytes;           // total bytes sent
    uint64_t parse_errors;       // malformed packet count
    uint64_t risk_rejects;       // orders rejected by risk engine
    uint64_t journal_writes;     // successful journal appends
    uint64_t _pad;
};
static_assert(sizeof(GatewayStats) == 64);


// ============================================================================
//  DPDKGateway — DPDK Poll-Mode Driver Gateway
// ============================================================================
//
//  Full userspace NIC control via DPDK. Requires:
//    - DPDK libraries (libdpdk-dev)
//    - Hugepages configured
//    - NIC bound to vfio-pci or igb_uio driver
//
//  Core loop (zero syscalls):
//    while (running) {
//        int n = rte_eth_rx_burst(port_id, queue_id, pkts, BURST_SIZE);
//        for each packet:
//            skip L2/L3/L4 headers (42 bytes)
//            reinterpret_cast<WireHeader*>(payload)
//            validate magic
//            journal_append()
//            risk_check()
//            forward_to_shard()
//        flush_tx_queue();
//    }
//
#ifdef EXCHANGE_USE_DPDK

class DPDKGateway {
public:
    bool init(const NICConfig& config);
    void run();
    void stop() noexcept { running_ = false; }

    [[nodiscard]] const GatewayStats& stats() const noexcept { return stats_; }

private:
    static constexpr uint16_t BURST_SIZE = 32;

    bool     running_   = false;
    uint16_t port_id_   = 0;
    uint16_t queue_id_  = 0;

    GatewayStats stats_{};

    void poll_loop();
    void process_packet(void* mbuf);
    void flush_tx_queue();
};

#endif // EXCHANGE_USE_DPDK


// ============================================================================
//  IoUringGateway — io_uring-based Gateway (kernel ≥ 5.6 fallback)
// ============================================================================
//
//  Uses io_uring for reduced syscall overhead. Not true kernel bypass
//  (still uses kernel TCP/UDP stack) but eliminates read()/write() syscalls
//  via submission/completion ring buffers.
//
//  Core loop:
//    1. Submit recv SQEs with pre-registered buffers
//    2. Reap CQEs without syscalls (when entries available)
//    3. Parse received data, process through pipeline
//    4. Submit send SQEs for responses
//
//  Performance: ~2-5µs improvement over epoll (vs ~8µs for full DPDK)
//
class IoUringGateway {
public:
    IoUringGateway();
    ~IoUringGateway();

    // Initialize with UDP listener on given port
    bool init(uint16_t port);

    // Run the poll loop (blocking)
    void run();

    // Stop the gateway
    void stop() noexcept { running_ = false; }

    [[nodiscard]] const GatewayStats& stats() const noexcept { return stats_; }

    // Configuration
    static constexpr uint32_t RING_SIZE       = 4096;
    static constexpr uint32_t NUM_BUFFERS     = 4096;
    static constexpr uint32_t BUFFER_SIZE     = 2048;
    static constexpr uint16_t BURST_SIZE      = 32;

private:
    bool     running_    = false;
    int      socket_fd_  = -1;
    uint16_t port_       = 0;

    // io_uring state (opaque — implementation in .cpp)
    void*    ring_       = nullptr;  // struct io_uring*
    uint8_t* bufs_       = nullptr;  // pre-registered buffer pool

    GatewayStats stats_{};

    // Core poll loop
    void poll_loop();

    // Process a received packet
    void process_received(const uint8_t* data, size_t len);

    // Submit a send operation
    void submit_send(const void* data, size_t len,
                     const void* addr, size_t addr_len);
};


// ============================================================================
//  Wire protocol helpers
// ============================================================================

// Validate a wire header from raw buffer
[[nodiscard]] inline bool validate_wire_header(const void* data,
                                                size_t len) noexcept
{
    if (len < sizeof(WireHeader)) return false;
    const auto* hdr = static_cast<const WireHeader*>(data);
    if (hdr->magic != WIRE_MAGIC) return false;
    if (hdr->msg_len + sizeof(WireHeader) > len) return false;
    return true;
}

// Parse a wire message: returns pointer to payload after WireHeader
[[nodiscard]] inline const void* parse_wire_payload(
    const void* data, size_t len,
    WireHeader& out_header) noexcept
{
    if (!validate_wire_header(data, len)) return nullptr;
    std::memcpy(&out_header, data, sizeof(WireHeader));
    return static_cast<const uint8_t*>(data) + sizeof(WireHeader);
}

// Build a wire response (for TX)
inline size_t build_wire_response(uint8_t* buf, size_t buf_size,
                                   MsgType type, uint64_t seq_num,
                                   const void* payload,
                                   uint16_t payload_len) noexcept
{
    size_t total = sizeof(WireHeader) + payload_len;
    if (total > buf_size) return 0;

    auto* hdr = reinterpret_cast<WireHeader*>(buf);
    hdr->magic    = WIRE_MAGIC;
    hdr->msg_type = static_cast<uint16_t>(type);
    hdr->msg_len  = payload_len;
    hdr->seq_num  = seq_num;

    std::memcpy(buf + sizeof(WireHeader), payload, payload_len);
    return total;
}

} // namespace exchange
