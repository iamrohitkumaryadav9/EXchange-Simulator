// ============================================================================
//  kernel_bypass.cpp — Kernel Bypass Networking Implementation
// ============================================================================
//
//  Provides:
//    1. PacketBufferPool — mmap-backed packet buffer allocator
//    2. IoUringGateway   — io_uring-based gateway (always available)
//    3. DPDKGateway      — DPDK poll-mode driver (conditional compilation)
//
//  The io_uring gateway uses registered buffers and reduced syscall count.
//  The DPDK gateway is behind #ifdef EXCHANGE_USE_DPDK.
//
// ============================================================================

#include <kernel_bypass.h>
#include <timestamp.h>

#include <cstdio>
#include <cstring>
#include <cerrno>

// System headers
#include <sys/mman.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

// io_uring (kernel >= 5.6)
#ifdef EXCHANGE_USE_IOURING
#include <liburing.h>
#endif

namespace exchange {

// ============================================================================
//  PacketBufferPool — mmap-backed O(1) alloc/free
// ============================================================================

PacketBufferPool::PacketBufferPool(size_t capacity)
    : capacity_(capacity)
    , free_count_(capacity)
{
    // Allocate buffer array via mmap
    size_t buf_bytes = capacity * sizeof(PacketBuffer);
    size_t list_bytes = capacity * sizeof(uint32_t);
    map_size_ = buf_bytes + list_bytes;

    // Try huge pages first
    map_base_ = ::mmap(nullptr, map_size_,
                       PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB,
                       -1, 0);

    if (map_base_ == MAP_FAILED) {
        // Fallback to regular mmap
        map_base_ = ::mmap(nullptr, map_size_,
                           PROT_READ | PROT_WRITE,
                           MAP_PRIVATE | MAP_ANONYMOUS,
                           -1, 0);
        if (map_base_ == MAP_FAILED) {
            std::fprintf(stderr, "[PKT-POOL] mmap failed: %s\n",
                         std::strerror(errno));
            map_base_ = nullptr;
            return;
        }
    }

    buffers_ = static_cast<PacketBuffer*>(map_base_);
    free_list_ = reinterpret_cast<uint32_t*>(
        static_cast<uint8_t*>(map_base_) + buf_bytes);

    // Initialize free list (stack: top = capacity-1, bottom = 0)
    for (size_t i = 0; i < capacity; ++i) {
        buffers_[i].pool_idx = static_cast<uint32_t>(i);
        buffers_[i].data_offset = 0;
        buffers_[i].data_len = 0;
        buffers_[i].flags = 0;
        free_list_[i] = static_cast<uint32_t>(i);
    }

    // Prefault pages
    volatile char* p = static_cast<volatile char*>(map_base_);
    for (size_t off = 0; off < map_size_; off += 4096) {
        p[off] = p[off];
    }

    std::printf("[PKT-POOL] Allocated %zu buffers (%.1f MB)\n",
                capacity,
                static_cast<double>(map_size_) / (1024.0 * 1024.0));
}

PacketBufferPool::~PacketBufferPool() {
    if (map_base_) {
        ::munmap(map_base_, map_size_);
    }
}

PacketBuffer* PacketBufferPool::allocate() noexcept {
    if (free_count_ == 0) [[unlikely]] return nullptr;

    --free_count_;
    uint32_t idx = free_list_[free_count_];
    buffers_[idx].data_offset = 0;
    buffers_[idx].data_len = 0;
    return &buffers_[idx];
}

void PacketBufferPool::release(PacketBuffer* buf) noexcept {
    if (!buf || free_count_ >= capacity_) [[unlikely]] return;

    free_list_[free_count_] = buf->pool_idx;
    ++free_count_;
}


// ============================================================================
//  IoUringGateway Implementation
// ============================================================================

IoUringGateway::IoUringGateway()
{
    std::memset(&stats_, 0, sizeof(stats_));
}

IoUringGateway::~IoUringGateway() {
#ifdef EXCHANGE_USE_IOURING
    if (ring_) {
        io_uring_queue_exit(static_cast<struct io_uring*>(ring_));
        delete static_cast<struct io_uring*>(ring_);
    }
#endif

    if (bufs_) {
        ::munmap(bufs_, static_cast<size_t>(NUM_BUFFERS) * BUFFER_SIZE);
    }

    if (socket_fd_ >= 0) {
        ::close(socket_fd_);
    }
}

bool IoUringGateway::init(uint16_t port) {
    port_ = port;

    // ─── Create UDP socket ──────────────────────────────────────────
    socket_fd_ = ::socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    if (socket_fd_ < 0) {
        std::fprintf(stderr, "[IO_URING-GW] socket() failed: %s\n",
                     std::strerror(errno));
        return false;
    }

    // Enable SO_REUSEADDR
    int opt = 1;
    ::setsockopt(socket_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // Bind
    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(port);
    addr.sin_addr.s_addr = INADDR_ANY;

    if (::bind(socket_fd_, reinterpret_cast<sockaddr*>(&addr),
               sizeof(addr)) < 0) {
        std::fprintf(stderr, "[IO_URING-GW] bind() failed: %s\n",
                     std::strerror(errno));
        ::close(socket_fd_);
        socket_fd_ = -1;
        return false;
    }

    // ─── Allocate pre-registered buffer pool ────────────────────────
    size_t buf_total = static_cast<size_t>(NUM_BUFFERS) * BUFFER_SIZE;
    bufs_ = static_cast<uint8_t*>(
        ::mmap(nullptr, buf_total,
               PROT_READ | PROT_WRITE,
               MAP_PRIVATE | MAP_ANONYMOUS,
               -1, 0));

    if (bufs_ == MAP_FAILED) {
        std::fprintf(stderr, "[IO_URING-GW] buffer mmap failed: %s\n",
                     std::strerror(errno));
        bufs_ = nullptr;
        return false;
    }

    // Prefault buffer pages
    volatile char* p = reinterpret_cast<volatile char*>(bufs_);
    for (size_t off = 0; off < buf_total; off += 4096) {
        p[off] = p[off];
    }

#ifdef EXCHANGE_USE_IOURING
    // ─── Initialize io_uring ────────────────────────────────────────
    ring_ = new struct io_uring;
    struct io_uring_params params{};
    params.flags = IORING_SETUP_SQPOLL;  // Kernel-side poll thread
    params.sq_thread_idle = 1000;        // 1ms idle before sleep

    int ret = io_uring_queue_init_params(RING_SIZE,
                                          static_cast<struct io_uring*>(ring_),
                                          &params);
    if (ret < 0) {
        // Fallback: try without SQPOLL
        std::memset(&params, 0, sizeof(params));
        ret = io_uring_queue_init_params(RING_SIZE,
                                          static_cast<struct io_uring*>(ring_),
                                          &params);
        if (ret < 0) {
            std::fprintf(stderr, "[IO_URING-GW] io_uring_queue_init failed: %s\n",
                         std::strerror(-ret));
            delete static_cast<struct io_uring*>(ring_);
            ring_ = nullptr;
            return false;
        }
        std::printf("[IO_URING-GW] Running without SQPOLL (no CAP_SYS_ADMIN)\n");
    }

    // Register buffer pool with io_uring for zero-copy I/O
    struct iovec iovs[NUM_BUFFERS];
    for (uint32_t i = 0; i < NUM_BUFFERS; ++i) {
        iovs[i].iov_base = bufs_ + (static_cast<size_t>(i) * BUFFER_SIZE);
        iovs[i].iov_len  = BUFFER_SIZE;
    }
    io_uring_register_buffers(static_cast<struct io_uring*>(ring_),
                               iovs, NUM_BUFFERS);

    std::printf("[IO_URING-GW] Initialized on port %u (%u buffers, ring=%u)\n",
                port, NUM_BUFFERS, RING_SIZE);
#else
    std::printf("[IO_URING-GW] Compiled without io_uring support "
                "(simulation mode on port %u)\n", port);
#endif

    return true;
}

void IoUringGateway::run() {
    running_ = true;
    std::printf("[IO_URING-GW] Starting poll loop on port %u...\n", port_);
    poll_loop();
}

void IoUringGateway::poll_loop() {
#ifdef EXCHANGE_USE_IOURING
    auto* ring = static_cast<struct io_uring*>(ring_);

    // Pre-submit recv SQEs
    for (uint32_t i = 0; i < BURST_SIZE && i < NUM_BUFFERS; ++i) {
        struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
        if (!sqe) break;

        io_uring_prep_recv(sqe, socket_fd_,
                           bufs_ + (static_cast<size_t>(i) * BUFFER_SIZE),
                           BUFFER_SIZE, MSG_DONTWAIT);
        io_uring_sqe_set_data64(sqe, i);
    }
    io_uring_submit(ring);

    while (running_) {
        struct io_uring_cqe* cqe = nullptr;

        // Non-blocking peek for completions
        int ret = io_uring_peek_cqe(ring, &cqe);

        if (ret == 0 && cqe) {
            if (cqe->res > 0) {
                uint64_t buf_idx = io_uring_cqe_get_data64(cqe);
                uint8_t* buf = bufs_ + (buf_idx * BUFFER_SIZE);
                size_t len = static_cast<size_t>(cqe->res);

                process_received(buf, len);
                stats_.rx_packets++;
                stats_.rx_bytes += len;
            }

            io_uring_cqe_seen(ring, cqe);

            // Re-submit a recv SQE
            struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
            if (sqe) {
                uint64_t buf_idx = io_uring_cqe_get_data64(cqe);
                io_uring_prep_recv(sqe, socket_fd_,
                                   bufs_ + (buf_idx * BUFFER_SIZE),
                                   BUFFER_SIZE, MSG_DONTWAIT);
                io_uring_sqe_set_data64(sqe, buf_idx);
                io_uring_submit(ring);
            }
        } else {
            // No completions — yield a tiny bit
#if defined(__x86_64__)
            __builtin_ia32_pause();
#endif
        }
    }
#else
    // ─── Fallback: simple recvfrom loop (no io_uring) ───────────────
    //
    // Still uses pre-allocated buffers but with regular syscalls.
    // Good enough for development/testing without io_uring.
    //
    uint32_t buf_idx = 0;

    while (running_) {
        uint8_t* buf = bufs_ + (static_cast<size_t>(buf_idx) * BUFFER_SIZE);

        sockaddr_in from_addr{};
        socklen_t from_len = sizeof(from_addr);

        ssize_t n = ::recvfrom(socket_fd_, buf, BUFFER_SIZE, MSG_DONTWAIT,
                               reinterpret_cast<sockaddr*>(&from_addr),
                               &from_len);

        if (n > 0) {
            process_received(buf, static_cast<size_t>(n));
            stats_.rx_packets++;
            stats_.rx_bytes += static_cast<uint64_t>(n);
        } else {
#if defined(__x86_64__)
            __builtin_ia32_pause();
#endif
        }

        buf_idx = (buf_idx + 1) % NUM_BUFFERS;
    }
#endif
}

void IoUringGateway::process_received(const uint8_t* data, size_t len) {
    // Validate and parse wire header
    WireHeader hdr{};
    const void* payload = parse_wire_payload(data, len, hdr);

    if (!payload) [[unlikely]] {
        stats_.parse_errors++;
        return;
    }

    // At this point, hdr.msg_type contains the MsgType,
    // and payload points to the order message data.
    // The integration with journal + risk + shard routing happens
    // in the gateway pipeline that wraps this class.
    //
    // This method is intentionally minimal — the full pipeline is:
    //   process_received() → journal.append() → risk.check() → shard.push()
    //
    // The wrapping code in the gateway handles this composition.
}

void IoUringGateway::submit_send(const void* data, size_t len,
                                  const void* addr, size_t addr_len)
{
#ifdef EXCHANGE_USE_IOURING
    auto* ring = static_cast<struct io_uring*>(ring_);
    struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
    if (!sqe) return;

    // Copy data to a send buffer
    // In production, this would use registered buffers
    io_uring_prep_sendto(sqe, socket_fd_,
                          data, len, 0,
                          static_cast<const sockaddr*>(addr),
                          static_cast<socklen_t>(addr_len));
    io_uring_submit(ring);
    stats_.tx_packets++;
    stats_.tx_bytes += len;
#else
    // Fallback: regular sendto
    ::sendto(socket_fd_, data, len, MSG_DONTWAIT,
             static_cast<const sockaddr*>(addr),
             static_cast<socklen_t>(addr_len));
    stats_.tx_packets++;
    stats_.tx_bytes += len;
#endif
}


// ============================================================================
//  DPDKGateway Implementation (conditional compilation)
// ============================================================================

#ifdef EXCHANGE_USE_DPDK
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>

bool DPDKGateway::init(const NICConfig& config) {
    port_id_ = config.port_id;
    queue_id_ = 0;

    // ─── DPDK EAL initialization ────────────────────────────────────
    // In production, EAL args come from command line.
    // Here we use minimal args for the gateway core.
    static const char* eal_args[] = {
        "exchange_gateway",
        "-l", "2",           // Use core 2 (gateway core)
        "-n", "4",           // 4 memory channels
        "--proc-type=auto",
        nullptr
    };
    int eal_argc = 6;

    int ret = rte_eal_init(eal_argc, const_cast<char**>(eal_args));
    if (ret < 0) {
        std::fprintf(stderr, "[DPDK-GW] EAL init failed\n");
        return false;
    }

    // ─── Port configuration ─────────────────────────────────────────
    struct rte_eth_conf port_conf{};
    port_conf.rxmode.mq_mode = RTE_ETH_MQ_RX_RSS;
    port_conf.txmode.mq_mode = RTE_ETH_MQ_TX_NONE;

    // RSS configuration for flow steering
    if (config.rss_key_len > 0) {
        port_conf.rx_adv_conf.rss_conf.rss_key =
            const_cast<uint8_t*>(config.rss_key);
        port_conf.rx_adv_conf.rss_conf.rss_key_len = config.rss_key_len;
        port_conf.rx_adv_conf.rss_conf.rss_hf =
            RTE_ETH_RSS_UDP | RTE_ETH_RSS_IP;
    }

    ret = rte_eth_dev_configure(port_id_,
                                 config.num_rx_queues,
                                 config.num_tx_queues,
                                 &port_conf);
    if (ret < 0) {
        std::fprintf(stderr, "[DPDK-GW] Port configure failed: %d\n", ret);
        return false;
    }

    // ─── Packet mempool ─────────────────────────────────────────────
    // 8192 mbufs × 2KB = 16MB, backed by hugepages
    struct rte_mempool* mbuf_pool = rte_pktmbuf_pool_create(
        "MBUF_POOL",
        PACKET_POOL_SIZE,    // 8192 mbufs
        256,                  // cache size
        0,                    // priv size
        RTE_MBUF_DEFAULT_BUF_SIZE,
        rte_eth_dev_socket_id(port_id_));

    if (!mbuf_pool) {
        std::fprintf(stderr, "[DPDK-GW] Mempool create failed\n");
        return false;
    }

    // ─── Setup RX/TX queues ─────────────────────────────────────────
    ret = rte_eth_rx_queue_setup(port_id_, 0,
                                  config.rx_ring_size,
                                  rte_eth_dev_socket_id(port_id_),
                                  nullptr, mbuf_pool);
    if (ret < 0) {
        std::fprintf(stderr, "[DPDK-GW] RX queue setup failed: %d\n", ret);
        return false;
    }

    ret = rte_eth_tx_queue_setup(port_id_, 0,
                                  config.tx_ring_size,
                                  rte_eth_dev_socket_id(port_id_),
                                  nullptr);
    if (ret < 0) {
        std::fprintf(stderr, "[DPDK-GW] TX queue setup failed: %d\n", ret);
        return false;
    }

    // ─── Start the port ─────────────────────────────────────────────
    ret = rte_eth_dev_start(port_id_);
    if (ret < 0) {
        std::fprintf(stderr, "[DPDK-GW] Port start failed: %d\n", ret);
        return false;
    }

    // Enable promiscuous mode (receive all packets)
    rte_eth_promiscuous_enable(port_id_);

    std::printf("[DPDK-GW] Port %u started (RX=%u TX=%u ring=%u)\n",
                port_id_, config.num_rx_queues, config.num_tx_queues,
                config.rx_ring_size);

    return true;
}

void DPDKGateway::run() {
    running_ = true;
    std::printf("[DPDK-GW] Starting poll-mode driver loop...\n");
    poll_loop();
}

void DPDKGateway::poll_loop() {
    struct rte_mbuf* pkts[BURST_SIZE];

    while (running_) {
        // ─── RX: burst receive from NIC ─────────────────────────────
        uint16_t n = rte_eth_rx_burst(port_id_, queue_id_,
                                       pkts, BURST_SIZE);

        for (uint16_t i = 0; i < n; ++i) {
            process_packet(pkts[i]);
        }

        // ─── TX: flush pending responses ────────────────────────────
        if (n > 0) {
            flush_tx_queue();
        }

        // Yield when no packets received
        if (n == 0) {
#if defined(__x86_64__)
            __builtin_ia32_pause();
#endif
        }
    }
}

void DPDKGateway::process_packet(void* mbuf_ptr) {
    auto* mbuf = static_cast<struct rte_mbuf*>(mbuf_ptr);

    // Skip L2+L3+L4 headers, point directly to exchange payload
    uint8_t* pkt_data = rte_pktmbuf_mtod(mbuf, uint8_t*);
    size_t pkt_len = rte_pktmbuf_data_len(mbuf);

    if (pkt_len <= L234_HEADER_SIZE) {
        rte_pktmbuf_free(mbuf);
        stats_.parse_errors++;
        return;
    }

    // Zero-copy: parse wire header from NIC buffer
    const auto* wire = reinterpret_cast<const WireHeader*>(
        pkt_data + L234_HEADER_SIZE);
    size_t payload_len = pkt_len - L234_HEADER_SIZE;

    if (!validate_wire_header(wire, payload_len)) {
        rte_pktmbuf_free(mbuf);
        stats_.parse_errors++;
        return;
    }

    stats_.rx_packets++;
    stats_.rx_bytes += pkt_len;

    // Process the wire message
    // Integration: journal → risk → shard routing
    // (composition handled by the wrapping gateway code)

    rte_pktmbuf_free(mbuf);
}

void DPDKGateway::flush_tx_queue() {
    // TX burst of queued response packets
    // In production, this would batch ExecutionReport responses
    // into UDP packets and send via rte_eth_tx_burst()
}

#endif // EXCHANGE_USE_DPDK

} // namespace exchange
