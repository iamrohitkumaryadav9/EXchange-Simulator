// ============================================================================
//  gateway.cpp — Order Gateway (Sharded: symbol-based routing to N shards)
// ============================================================================
//
//  Hot paths:
//    TCP:  TCP recv → validate → symbol_to_shard() → SPSC push
//    SHM:  SPSC poll → validate → symbol_to_shard() → SPSC push
//  Return:
//    Round-robin poll ALL shard_to_gw queues → route by session_id → TCP/SHM
//
// ============================================================================

#include "gateway.h"
#include <socket_utils.h>
#include <timestamp.h>
#include <serialization.h>
#include <cpu_pinning.h>
#include <cstdio>
#include <cstring>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>

namespace exchange {

Gateway::Gateway() {
    session_id_to_fd_.resize(1024, -1);
    shm_clients_.resize(MAX_SHM_CLIENTS);
}

void Gateway::init_journal(const std::string& path) {
    journal_ = new JournalWriter(path);
    std::printf("[GATEWAY] Journal initialized: %s\n", path.c_str());
}

void Gateway::init_risk(uint32_t max_accounts) {
    risk_ = new RiskEngine(max_accounts);
    std::printf("[GATEWAY] Risk engine initialized (%u accounts)\n",
                max_accounts);
}

static uint32_t NEXT_SESSION_ID = 1;

// ============================================================================
//  Register an SHM client (co-located, zero-TCP)
// ============================================================================
uint32_t Gateway::register_shm_client(uint32_t client_id) {
    std::string name = shm_client_name(client_id);
    try {
        auto* queues = init_shm<SHMClientQueues>(name.c_str(), false);
        if (!queues) return 0;

        uint32_t sid = NEXT_SESSION_ID++;

        for (auto& slot : shm_clients_) {
            if (!slot.active) {
                slot.client_id  = client_id;
                slot.session_id = sid;
                slot.queues     = queues;
                slot.active     = true;

                queues->session_id = sid;
                queues->connected.store(true, std::memory_order_release);

                std::printf("[GATEWAY] SHM client %u registered (session=%u)\n",
                            client_id, sid);
                return sid;
            }
        }
    } catch (...) {}

    std::fprintf(stderr, "[GATEWAY] Failed to register SHM client %u\n", client_id);
    return 0;
}

void Gateway::run(uint16_t client_port) {

    std::printf("[GATEWAY] Starting on port %u (sharded mode, %u shards)\n",
                static_cast<unsigned>(client_port), NUM_SHARDS);

    // ─── Pin gateway to its designated core ─────────────────────────
    pin_to_core(SHARD_CORES.gateway);

    // ─── Attach to all shard IPC queues ─────────────────────────────
    std::printf("[GATEWAY] Waiting for shard IPC queues...\n");
    bool all_attached = false;
    while (!all_attached) {
        all_attached = true;
        for (uint32_t i = 0; i < NUM_SHARDS; ++i) {
            if (shard_ctx_.shards[i]) continue;
            try {
                shard_ctx_.shards[i] = init_shard_ipc(i, false);
                if (shard_ctx_.shards[i]) {
                    std::printf("[GATEWAY] Connected to shard %u IPC\n", i);
                } else {
                    all_attached = false;
                }
            } catch (...) {
                all_attached = false;
            }
        }
        if (!all_attached) usleep(100'000);
    }
    std::printf("[GATEWAY] All %u shard IPC queues connected!\n", NUM_SHARDS);

    int listen_fd = create_tcp_listener(client_port);
    int epoll_fd  = epoll_create1(0);

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = listen_fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev);

    running_ = true;

    std::printf("[GATEWAY] Listening on port %u (core %d, %u shards)...\n",
                static_cast<unsigned>(client_port),
                get_current_core(), NUM_SHARDS);

    while (running_) {

        // ─── 1. Poll for TCP events (busy-poll, timeout=0) ──────────
        epoll_event events[64];
        int nfds = epoll_wait(epoll_fd, events, 64, 0);

        for (int i = 0; i < nfds; ++i) {

            int fd = events[i].data.fd;

            if (fd == listen_fd) {
                on_client_connect(epoll_fd, listen_fd);
            }
            else {
                if (events[i].events & EPOLLIN)
                    on_client_data(epoll_fd, fd);

                if (events[i].events & EPOLLOUT)
                    flush_client(epoll_fd, fd);
            }
        }

        // ─── 2. Poll SHM clients for incoming orders ────────────────
        poll_shm_clients();

        // ─── 3. Poll ALL shard SPSC queues for execution reports ────
        poll_engine_responses(epoll_fd);
    }
}

void Gateway::on_client_connect(int epoll_fd, int listen_fd) {

    sockaddr_in addr{};
    socklen_t len = sizeof(addr);

    int client_fd = accept(listen_fd,
                           reinterpret_cast<sockaddr*>(&addr),
                           &len);

    if (client_fd < 0)
        return;

    set_nonblocking(client_fd);
    set_tcp_nodelay(client_fd);

    // ─── Enable SO_BUSY_POLL on client TCP sockets ──────────────────
    {
        int busy_poll_us = 50;
        setsockopt(client_fd, SOL_SOCKET, SO_BUSY_POLL,
                   &busy_poll_us, sizeof(busy_poll_us));
    }

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = client_fd;

    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &ev);

    if (client_fd >= static_cast<int>(sessions_.size()))
        sessions_.resize(static_cast<size_t>(client_fd) + 1);

    sessions_[client_fd] = ClientSession{};
    sessions_[client_fd].fd = client_fd;
    sessions_[client_fd].session_id = NEXT_SESSION_ID++;

    // O(1) session_id → fd routing table
    uint32_t sid = sessions_[client_fd].session_id;
    if (sid >= session_id_to_fd_.size())
        session_id_to_fd_.resize(sid + 256, -1);
    session_id_to_fd_[sid] = client_fd;

    std::printf("[GATEWAY] TCP client connected (fd=%d session=%u)\n",
                client_fd, sessions_[client_fd].session_id);
}

void Gateway::on_client_data(int epoll_fd, int client_fd) {

    if (client_fd >= static_cast<int>(sessions_.size()))
        return;

    auto& session = sessions_[client_fd];

    ssize_t n = read(client_fd,
                     session.recv_buf.write_ptr(),
                     session.recv_buf.write_avail());

    if (n <= 0) return;

    session.recv_buf.commit(static_cast<size_t>(n));

    while (true) {

        size_t msg_len = session.recv_buf.next_msg_len();

        if (msg_len == 0)
            break;

        if (msg_len == SIZE_MAX) [[unlikely]]
            break;

        auto [hdr, valid] =
            Parser::peek_header(
                session.recv_buf.read_ptr(),
                session.recv_buf.readable());

        if (!valid)
            break;

        auto msg_type = static_cast<MsgType>(hdr.msg_type);

        // ── Zero-copy parsing + symbol-based shard routing ──────────

        if (msg_type == MsgType::NEW_ORDER) {
            auto msg = Parser::view<NewOrder>(
                session.recv_buf.read_ptr(),
                session.recv_buf.readable());

            if (msg) {
                if (!session.rate_limiter.try_consume()) [[unlikely]] {
                    send_reject(epoll_fd, client_fd, msg->client_order_id,
                                RejectReason::RATE_LIMIT_EXCEEDED);
                } else {
                    uint32_t lower = static_cast<uint32_t>(msg->client_order_id);
                    session.original_ids[lower] = msg->client_order_id;

                    uint64_t masked =
                        (static_cast<uint64_t>(session.session_id) << 32) | lower;

                    NewOrder patched = *msg;
                    patched.client_order_id = masked;

                    // Route to correct shard based on symbol_id
                    forward_to_shard(MsgType::NEW_ORDER, session.session_id,
                                     msg->symbol_id,
                                     &patched, sizeof(NewOrder));
                }
            }
        }
        else if (msg_type == MsgType::CANCEL_ORDER) {
            auto msg = Parser::view<CancelOrder>(
                session.recv_buf.read_ptr(),
                session.recv_buf.readable());

            if (msg) {
                uint32_t lower = static_cast<uint32_t>(msg->client_order_id);
                session.original_ids[lower] = msg->client_order_id;

                uint64_t masked =
                    (static_cast<uint64_t>(session.session_id) << 32) | lower;

                CancelOrder patched = *msg;
                patched.client_order_id = masked;

                forward_to_shard(MsgType::CANCEL_ORDER, session.session_id,
                                 msg->symbol_id,
                                 &patched, sizeof(CancelOrder));
            }
        }
        else if (msg_type == MsgType::MODIFY_ORDER) {
            auto msg = Parser::view<ModifyOrder>(
                session.recv_buf.read_ptr(),
                session.recv_buf.readable());

            if (msg) {
                uint32_t lower = static_cast<uint32_t>(msg->client_order_id);
                session.original_ids[lower] = msg->client_order_id;

                uint64_t masked =
                    (static_cast<uint64_t>(session.session_id) << 32) | lower;

                ModifyOrder patched = *msg;
                patched.client_order_id = masked;

                forward_to_shard(MsgType::MODIFY_ORDER, session.session_id,
                                 msg->symbol_id,
                                 &patched, sizeof(ModifyOrder));
            }
        }

        session.recv_buf.consume(msg_len);
    }
}

// ============================================================================
//  Poll SHM clients for incoming orders
// ============================================================================
void Gateway::poll_shm_clients() {
    for (auto& slot : shm_clients_) {
        if (!slot.active || !slot.queues) continue;

        for (int batch = 0; batch < 16; ++batch) {
            auto msg_opt = slot.queues->trader_to_gw.try_pop();
            if (!msg_opt) break;

            const IPCMessage& ipc_msg = *msg_opt;
            const auto type = static_cast<MsgType>(ipc_msg.msg_type);

            // Extract symbol_id from the message payload for routing
            uint32_t symbol_id = 0;
            if (type == MsgType::NEW_ORDER) {
                symbol_id = ipc_msg.as<NewOrder>()->symbol_id;
            } else if (type == MsgType::CANCEL_ORDER) {
                symbol_id = ipc_msg.as<CancelOrder>()->symbol_id;
            } else if (type == MsgType::MODIFY_ORDER) {
                symbol_id = ipc_msg.as<ModifyOrder>()->symbol_id;
            }

            forward_to_shard(type, slot.session_id, symbol_id,
                             ipc_msg.payload, ipc_msg.msg_len);
        }
    }
}

// ============================================================================
//  Poll ALL shard SPSC queues for execution reports (round-robin)
// ============================================================================
void Gateway::poll_engine_responses(int epoll_fd) {
    alignas(128) IPCMessage ipc_msg{};

    // Round-robin across all shards, draining up to 16 messages per shard
    for (uint32_t shard = 0; shard < NUM_SHARDS; ++shard) {
        if (!shard_ctx_.shards[shard]) [[unlikely]] continue;

        auto& queue = shard_ctx_.shards[shard]->shard_to_gw;

        for (int batch = 0; batch < 16; ++batch) {
            if (!queue.try_pop(&ipc_msg)) break;

            if (static_cast<MsgType>(ipc_msg.msg_type) != MsgType::EXECUTION_REPORT)
                continue;

            const auto* rpt = ipc_msg.as<ExecutionReport>();
            uint32_t session_id = ipc_msg.session_id;

            // ─── Check if this goes to a SHM client ────────────────
            bool routed_to_shm = false;
            for (auto& slot : shm_clients_) {
                if (slot.active && slot.session_id == session_id && slot.queues) {
                    IPCMessage reply{};
                    reply.msg_type   = ipc_msg.msg_type;
                    reply.msg_len    = ipc_msg.msg_len;
                    reply.session_id = session_id;
                    std::memcpy(reply.payload, ipc_msg.payload, ipc_msg.msg_len);
                    slot.queues->gw_to_trader.try_push(reply);
                    routed_to_shm = true;
                    break;
                }
            }
            if (routed_to_shm) continue;

            // ─── Route to TCP client ───────────────────────────────
            uint64_t masked = rpt->client_order_id;
            uint32_t lower = static_cast<uint32_t>(masked);

            int client_fd = -1;
            if (session_id < session_id_to_fd_.size())
                client_fd = session_id_to_fd_[session_id];

            if (client_fd < 0 || client_fd >= static_cast<int>(sessions_.size()))
                continue;

            auto& session = sessions_[client_fd];

            auto it = session.original_ids.find(lower);
            uint64_t restored = (it != session.original_ids.end())
                ? it->second : lower;

            if (it != session.original_ids.end()) {
                if (rpt->exec_type == ExecType::REJECTED ||
                    rpt->exec_type == ExecType::CANCELED ||
                    rpt->exec_type == ExecType::FILL) {
                    session.original_ids.erase(it);
                }
            }

            alignas(64) uint8_t send_buf[sizeof(ExecutionReport)];
            std::memcpy(send_buf, rpt, sizeof(ExecutionReport));

            auto* out_rpt = reinterpret_cast<ExecutionReport*>(send_buf);
            out_rpt->client_order_id = restored;
            out_rpt->header.msg_type = static_cast<uint16_t>(MsgType::EXECUTION_REPORT);
            out_rpt->header.msg_len  = sizeof(ExecutionReport);

            enqueue_send(epoll_fd, client_fd, send_buf, sizeof(ExecutionReport));
        }
    }
}

// ============================================================================
//  Forward order to correct shard via symbol-based routing (zero syscalls)
// ============================================================================
void Gateway::forward_to_shard(MsgType type, uint32_t session_id,
                                uint32_t symbol_id,
                                const void* msg, size_t len) {
    // ─── Deterministic shard routing ────────────────────────────────
    uint32_t shard_id = symbol_to_shard(symbol_id);

    if (!shard_ctx_.shards[shard_id]) [[unlikely]] return;

    // ─── Journal: append before matching (crash recovery) ───────────
    if (journal_) [[likely]] {
        journal_->append(type, shard_id, msg,
                         static_cast<uint16_t>(len));
    }

    // ─── Risk check (for new orders only) ───────────────────────────
    if (risk_ && type == MsgType::NEW_ORDER) [[likely]] {
        const auto* order = static_cast<const NewOrder*>(msg);
        uint32_t acct = session_id;  // session maps to account
        auto reject = risk_->check_order(
            acct, order->symbol_id,
            order->side, order->price, order->quantity);
        if (reject != RiskRejectReason::NONE) [[unlikely]] {
            // Order rejected by risk engine — do not forward to shard
            return;
        }
    }

    IPCMessage ipc_msg{};
    ipc_msg.msg_type   = static_cast<uint16_t>(type);
    ipc_msg.msg_len    = static_cast<uint16_t>(len);
    ipc_msg.session_id = session_id;
    std::memcpy(ipc_msg.payload, msg, len);

    if (!shard_ctx_.shards[shard_id]->gw_to_shard.try_push(ipc_msg)) [[unlikely]] {
#ifdef EXCHANGE_DEBUG
        std::fprintf(stderr, "[GATEWAY] Shard %u queue full! Dropping message.\n",
                     shard_id);
#endif
    }

    // ─── Queue fullness monitoring (periodic) ───────────────────────
    static uint32_t check_counter = 0;
    if ((++check_counter & 0xFFFF) == 0) [[unlikely]] {
        auto& q = shard_ctx_.shards[shard_id]->gw_to_shard;
        size_t fill = q.size();
        size_t cap  = q.capacity();
        if (fill > (cap * 3) / 4) {
            std::fprintf(stderr,
                "[GATEWAY] WARNING: Shard %u queue fill level %zu/%zu (%.1f%%)\n",
                shard_id, fill, cap,
                100.0 * static_cast<double>(fill) / static_cast<double>(cap));
        }
    }
}


void Gateway::enqueue_send(int epoll_fd, int client_fd,
                           const void* data, size_t len) {

    auto& session = sessions_[client_fd];

    const uint8_t* p = static_cast<const uint8_t*>(data);
    session.send_queue.emplace_back(p, p + len);

    flush_client(epoll_fd, client_fd);
}

void Gateway::flush_client(int /*epoll_fd*/, int client_fd) {

    auto& session = sessions_[client_fd];

    while (!session.send_queue.empty()) {

        auto& msg = session.send_queue.front();

        ssize_t sent = write(client_fd, msg.data(), msg.size());

        if (sent < 0)
            return;

        if (static_cast<size_t>(sent) < msg.size()) {
            msg.erase(msg.begin(), msg.begin() + sent);
            return;
        }

        session.send_queue.pop_front();
    }
}

bool Gateway::validate_order(const NewOrder& msg) {
    if (msg.price <= 0) return false;
    if (msg.quantity == 0 || msg.quantity > 1'000'000) return false;
    if (msg.symbol_id == 0 || msg.symbol_id >= MAX_SYMBOLS_TOTAL) return false;
    return true;
}

void Gateway::send_reject(int epoll_fd, int client_fd,
                          uint64_t client_order_id, RejectReason reason) {
    ExecutionReport rpt{};
    rpt.header.msg_type = static_cast<uint16_t>(MsgType::EXECUTION_REPORT);
    rpt.header.msg_len  = sizeof(ExecutionReport);
    rpt.header.timestamp_ns = clock_ns();
    rpt.client_order_id = client_order_id;
    rpt.exec_type       = ExecType::REJECTED;
    rpt.reject_reason   = reason;

    enqueue_send(epoll_fd, client_fd, &rpt, sizeof(ExecutionReport));
}

} // namespace exchange