// ============================================================================
//  gateway.cpp — Order Gateway implementation
// ============================================================================

#include "gateway.h"
#include <socket_utils.h>
#include <timestamp.h>
#include <cstdio>
#include <cstring>
#include <sys/epoll.h>
#include <unistd.h>

namespace exchange {

Gateway::Gateway() = default;

void Gateway::run(uint16_t client_port, const char* engine_socket_path) {
    std::printf("[GATEWAY] Starting on port %u, engine at %s\n",
                client_port, engine_socket_path);

    // Connect to matching engine via UNIX socket
    engine_fd_ = connect_unix(engine_socket_path);
    set_nonblocking(engine_fd_);
    std::printf("[GATEWAY] Connected to matching engine.\n");

    // Create TCP listener for trader clients
    int listen_fd = create_tcp_listener(client_port);
    int epoll_fd  = epoll_create1(0);

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = listen_fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev);

    // Also monitor engine socket for responses
    ev.data.fd = engine_fd_;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, engine_fd_, &ev);

    running_ = true;
    std::printf("[GATEWAY] Listening for trader connections on port %u...\n",
                client_port);

    while (running_) {
        epoll_event events[64];
        int nfds = epoll_wait(epoll_fd, events, 64, 100);

        for (int i = 0; i < nfds; ++i) {
            int fd = events[i].data.fd;

            if (fd == listen_fd) {
                on_client_connect(epoll_fd, listen_fd);
            } else if (fd == engine_fd_) {
                on_engine_data();
            } else {
                on_client_data(epoll_fd, fd);
            }
        }
    }

    // Cleanup
    for (auto& s : sessions_) {
        if (s.fd != -1) close(s.fd);
    }
    close(engine_fd_);
    close(epoll_fd);
    close(listen_fd);
    std::printf("[GATEWAY] Stopped.\n");
}

void Gateway::on_client_connect(int epoll_fd, int listen_fd) {
    sockaddr_in client_addr{};
    socklen_t   addr_len = sizeof(client_addr);
    int client_fd = accept(listen_fd,
                           reinterpret_cast<sockaddr*>(&client_addr),
                           &addr_len);
    if (client_fd < 0) return;

    set_nonblocking(client_fd);
    set_tcp_nodelay(client_fd);

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = client_fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &ev);

    if (static_cast<size_t>(client_fd) >= sessions_.size()) {
        sessions_.resize(client_fd + 1);
    }
    
    sessions_[client_fd] = ClientSession{};
    sessions_[client_fd].fd = client_fd;

    std::printf("[GATEWAY] Client connected (fd=%d)\n", client_fd);
}

void Gateway::on_client_data(int epoll_fd, int client_fd) {
    if (static_cast<size_t>(client_fd) >= sessions_.size() || sessions_[client_fd].fd == -1) {
        return;
    }

    auto& session = sessions_[client_fd];
    ssize_t n = read(client_fd,
                     session.recv_buf.write_ptr(),
                     session.recv_buf.write_avail());

    if (n <= 0) {
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, nullptr);
        close(client_fd);
        session.fd = -1; // Mark inactive
        std::printf("[GATEWAY] Client disconnected (fd=%d)\n", client_fd);
        return;
    }

    session.recv_buf.commit(static_cast<size_t>(n));

    // Process all complete messages in the buffer
    while (size_t msg_len = session.recv_buf.next_msg_len()) {
        // Protocol violation — corrupted stream
        if (msg_len == SIZE_MAX) {
            std::printf("[GATEWAY] Protocol violation from fd=%d, disconnecting\n", client_fd);
            epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, nullptr);
            close(client_fd);
            session.fd = -1;
            return;
        }

        auto [hdr, valid] = Parser::peek_header(
            session.recv_buf.read_ptr(), session.recv_buf.readable());
        if (!valid) break;

        switch (static_cast<MsgType>(hdr.msg_type)) {
        case MsgType::NEW_ORDER: {
            auto msg = Parser::parse<NewOrder>(
                session.recv_buf.read_ptr(), session.recv_buf.readable());
            if (msg && validate_new_order(*msg)) {
                // Save full original ID before bitmask mutation
                uint32_t lower = static_cast<uint32_t>(msg->client_order_id & 0xFFFFFFFF);
                session.original_ids[lower] = msg->client_order_id;

                // Apply O(1) Bitmask Routing
                uint64_t masked_id = (static_cast<uint64_t>(client_fd) << 32) | lower;
                msg->client_order_id = masked_id;
                
                forward_to_engine(session.recv_buf.read_ptr(), msg_len);
#ifndef NDEBUG
                std::printf("[GATEWAY] Forwarded NewOrder coid=%lx (fd=%d)\n",
                            masked_id, client_fd);
#endif
            }
            break;
        }
        case MsgType::CANCEL_ORDER: {
            auto msg = Parser::parse<CancelOrder>(
                session.recv_buf.read_ptr(), session.recv_buf.readable());
            if (msg && validate_cancel(*msg)) {
                uint32_t lower = static_cast<uint32_t>(msg->client_order_id & 0xFFFFFFFF);
                session.original_ids[lower] = msg->client_order_id;
                msg->client_order_id = (static_cast<uint64_t>(client_fd) << 32) | lower;
                forward_to_engine(session.recv_buf.read_ptr(), msg_len);
            }
            break;
        }
        case MsgType::MODIFY_ORDER: {
            auto msg = Parser::parse<ModifyOrder>(
                session.recv_buf.read_ptr(), session.recv_buf.readable());
            if (msg && validate_modify(*msg)) {
                uint32_t lower = static_cast<uint32_t>(msg->client_order_id & 0xFFFFFFFF);
                session.original_ids[lower] = msg->client_order_id;
                msg->client_order_id = (static_cast<uint64_t>(client_fd) << 32) | lower;
                forward_to_engine(session.recv_buf.read_ptr(), msg_len);
            }
            break;
        }
        default:
            std::printf("[GATEWAY] Unknown msg_type=0x%04x from fd=%d\n",
                        hdr.msg_type, client_fd);
            break;
        }

        session.recv_buf.consume(msg_len);
    }
}

void Gateway::on_engine_data() {
    ssize_t n = read(engine_fd_,
                     engine_recv_buf_.write_ptr(),
                     engine_recv_buf_.write_avail());

    if (n <= 0) {
        std::printf("[GATEWAY] Engine disconnected!\n");
        running_ = false;
        return;
    }

    engine_recv_buf_.commit(static_cast<size_t>(n));

    // Process all complete messages framed from the UNIX stream
    while (size_t msg_len = engine_recv_buf_.next_msg_len()) {
        // Protocol violation — corrupted stream from engine
        if (msg_len == SIZE_MAX) {
            std::printf("[GATEWAY] Protocol violation from engine, resetting buffer\n");
            running_ = false;
            return;
        }

        auto msg = Parser::parse<ExecutionReport>(
            engine_recv_buf_.read_ptr(), engine_recv_buf_.readable());

        if (msg) {
            // Unpack O(1) Bitmask Route
            uint64_t masked_id = msg->client_order_id;
            int client_fd = static_cast<int>(masked_id >> 32);
            uint32_t lower = static_cast<uint32_t>(masked_id & 0xFFFFFFFF);

            // Restore FULL original client_order_id (Option A)
            if (static_cast<size_t>(client_fd) < sessions_.size() &&
                sessions_[client_fd].fd == client_fd) {
                auto id_it = sessions_[client_fd].original_ids.find(lower);
                if (id_it != sessions_[client_fd].original_ids.end()) {
                    msg->client_order_id = id_it->second;  // Full original ID
                    sessions_[client_fd].original_ids.erase(id_it);
                } else {
                    msg->client_order_id = lower;  // Fallback
                }
                
                ssize_t sent = write(client_fd, engine_recv_buf_.read_ptr(), msg_len);
                if (sent < 0) {
                    std::printf("[GATEWAY] Failed to route ExecutionReport to fd=%d\n", client_fd);
                }
            } else {
                std::printf("[GATEWAY] Dropped ExecutionReport for dead fd=%d\n", client_fd);
            }
        }

        engine_recv_buf_.consume(msg_len);
    }
}

void Gateway::forward_to_engine(const void* msg, size_t len) {
    ssize_t sent = write(engine_fd_, msg, len);
    if (sent < 0) {
#ifndef NDEBUG
        std::printf("[GATEWAY] Failed to forward to engine\n");
#endif
    }
}

bool Gateway::validate_new_order(const NewOrder& msg) {
    if (msg.quantity == 0) {
        std::printf("[GATEWAY] REJECT: zero quantity\n");
        return false;
    }
    if (msg.order_type == OrderType::LIMIT && msg.price <= 0) {
        std::printf("[GATEWAY] REJECT: invalid price for limit order\n");
        return false;
    }
    return true;
}

bool Gateway::validate_cancel(const CancelOrder& msg) {
    if (msg.exchange_order_id == 0) {
        std::printf("[GATEWAY] REJECT: missing exchange_order_id\n");
        return false;
    }
    return true;
}

bool Gateway::validate_modify(const ModifyOrder& msg) {
    if (msg.exchange_order_id == 0 || msg.new_quantity == 0) {
        std::printf("[GATEWAY] REJECT: invalid modify request\n");
        return false;
    }
    return true;
}

void Gateway::send_reject(int client_fd, uint64_t client_order_id,
                           RejectReason reason)
{
    ExecutionReport rpt{};
    rpt.client_order_id = client_order_id;
    rpt.exec_type       = ExecType::REJECTED;
    rpt.reject_reason   = reason;

    alignas(64) uint8_t buf[128];
    size_t n = Serializer::serialize(
        buf, sizeof(buf), rpt, MsgType::EXECUTION_REPORT, 0);
    if (n > 0) {
        (void)write(client_fd, buf, n);
    }
}

} // namespace exchange
