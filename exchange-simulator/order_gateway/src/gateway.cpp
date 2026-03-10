// ============================================================================
//  gateway.cpp — Order Gateway implementation
// ============================================================================

#include "gateway.h"
#include <socket_utils.h>
#include <timestamp.h>
#include <serialization.h>
#include <cstdio>
#include <cstring>
#include <sys/epoll.h>
#include <unistd.h>

namespace exchange {

Gateway::Gateway() = default;

void Gateway::run(uint16_t client_port, const char* engine_socket_path) {

    std::printf("[GATEWAY] Starting on port %u, engine at %s\n",
                client_port, engine_socket_path);

    engine_fd_ = connect_unix(engine_socket_path);
    set_nonblocking(engine_fd_);

    std::printf("[GATEWAY] Connected to matching engine.\n");

    int listen_fd = create_tcp_listener(client_port);
    int epoll_fd  = epoll_create1(0);

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = listen_fd;

    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev);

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
            }
            else if (fd == engine_fd_) {
                on_engine_data(epoll_fd);
            }
            else {
                if (events[i].events & EPOLLIN) {
                    on_client_data(epoll_fd, fd);
                }
                if (events[i].events & EPOLLOUT) {
                    flush_client(epoll_fd, fd);
                }
            }
        }
    }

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
    socklen_t addr_len = sizeof(client_addr);

    int client_fd = accept(
        listen_fd,
        reinterpret_cast<sockaddr*>(&client_addr),
        &addr_len);

    if (client_fd < 0) return;

    set_nonblocking(client_fd);
    set_tcp_nodelay(client_fd);

    epoll_event ev{};
    ev.events = EPOLLIN;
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

    if (static_cast<size_t>(client_fd) >= sessions_.size() ||
        sessions_[client_fd].fd == -1)
        return;

    auto& session = sessions_[client_fd];

    ssize_t n = read(
        client_fd,
        session.recv_buf.write_ptr(),
        session.recv_buf.write_avail());

    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return;
    }

    if (n <= 0) {

        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, nullptr);
        close(client_fd);
        session.fd = -1;

        std::printf("[GATEWAY] Client disconnected (fd=%d)\n", client_fd);

        return;
    }

    session.recv_buf.commit(static_cast<size_t>(n));

    while (true) {

        size_t msg_len = session.recv_buf.next_msg_len();

        if (msg_len == 0)
            break;

        if (msg_len == SIZE_MAX) {

            std::printf("[GATEWAY] Protocol violation from fd=%d\n",
                        client_fd);

            epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, nullptr);
            close(client_fd);
            session.fd = -1;
            return;
        }

        auto [hdr, valid] =
            Parser::peek_header(
                session.recv_buf.read_ptr(),
                session.recv_buf.readable());

        if (!valid) break;

        switch (static_cast<MsgType>(hdr.msg_type)) {

        case MsgType::NEW_ORDER: {

            printf("[GATEWAY] Received NEW_ORDER\n");

            auto msg =
                Parser::parse<NewOrder>(
                    session.recv_buf.read_ptr(),
                    session.recv_buf.readable());

            if (msg) {

                printf("[GATEWAY] Validation passed\n");

                uint32_t lower =
                    static_cast<uint32_t>(msg->client_order_id);

                session.original_ids[lower] =
                    msg->client_order_id;

                uint64_t masked =
                    (static_cast<uint64_t>(client_fd) << 32) | lower;

                msg->client_order_id = masked;

                forward_to_engine(
                    session.recv_buf.read_ptr(),
                    msg_len);
            }

            break;
        }

        case MsgType::CANCEL_ORDER:
        case MsgType::MODIFY_ORDER:
            break;

        default:
            break;
        }

        session.recv_buf.consume(msg_len);
    }
}

void Gateway::on_engine_data(int epoll_fd) {

    ssize_t n = read(
        engine_fd_,
        engine_recv_buf_.write_ptr(),
        engine_recv_buf_.write_avail());

    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return;
    }

    if (n <= 0) {

        std::printf("[GATEWAY] Engine disconnected\n");
        running_ = false;
        return;
    }

    engine_recv_buf_.commit(static_cast<size_t>(n));

    while (true) {

        size_t msg_len = engine_recv_buf_.next_msg_len();

        if (msg_len == 0)
            break;

        if (msg_len == SIZE_MAX) {

            std::printf("[GATEWAY] Engine protocol violation\n");
            running_ = false;
            return;
        }

        auto msg =
            Parser::parse<ExecutionReport>(
                engine_recv_buf_.read_ptr(),
                engine_recv_buf_.readable());

        if (msg) {

            printf("[GATEWAY] Received execution report from engine\n");

            uint64_t masked = msg->client_order_id;

            int client_fd =
                static_cast<int>(masked >> 32);

            uint32_t lower =
                static_cast<uint32_t>(masked);

            if (static_cast<size_t>(client_fd) < sessions_.size() &&
                sessions_[client_fd].fd == client_fd) {

                auto it =
                    sessions_[client_fd]
                        .original_ids.find(lower);

                uint64_t restored = lower;

                if (it != sessions_[client_fd].original_ids.end()) {

                    restored = it->second;
                    sessions_[client_fd].original_ids.erase(it);
                }

                alignas(64) uint8_t send_buf[256];

                memcpy(send_buf,
                       engine_recv_buf_.read_ptr(),
                       msg_len);

                ExecutionReport* rpt =
                    reinterpret_cast<ExecutionReport*>(
                        send_buf + sizeof(MessageHeader));

                rpt->client_order_id = restored;

                printf("[GATEWAY] Forwarding execution report to client fd=%d\n",
                       client_fd);

                enqueue_send(epoll_fd, client_fd, send_buf, msg_len);
            }
        }

        engine_recv_buf_.consume(msg_len);
    }
}

void Gateway::enqueue_send(int epoll_fd, int client_fd, const void* data, size_t len) {

    if (static_cast<size_t>(client_fd) >= sessions_.size() ||
        sessions_[client_fd].fd == -1)
        return;

    auto& session = sessions_[client_fd];

    const uint8_t* p = static_cast<const uint8_t*>(data);
    session.send_queue.emplace_back(p, p + len);

    flush_client(epoll_fd, client_fd);
}

void Gateway::flush_client(int epoll_fd, int client_fd) {

    if (static_cast<size_t>(client_fd) >= sessions_.size() ||
        sessions_[client_fd].fd == -1)
        return;

    auto& session = sessions_[client_fd];

    while (!session.send_queue.empty()) {

        auto& msg = session.send_queue.front();

        ssize_t sent = write(client_fd, msg.data(), msg.size());

        if (sent < 0) {

            if (errno == EAGAIN || errno == EWOULDBLOCK) {

                epoll_event ev{};
                ev.events = EPOLLIN | EPOLLOUT;
                ev.data.fd = client_fd;
                epoll_ctl(epoll_fd, EPOLL_CTL_MOD, client_fd, &ev);
                return;

            } else {

                epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, nullptr);
                close(client_fd);
                session.fd = -1;
                return;
            }
        }

        else if (static_cast<size_t>(sent) < msg.size()) {

            msg.erase(msg.begin(), msg.begin() + sent);

            epoll_event ev{};
            ev.events = EPOLLIN | EPOLLOUT;
            ev.data.fd = client_fd;
            epoll_ctl(epoll_fd, EPOLL_CTL_MOD, client_fd, &ev);
            return;
        }

        else {
            session.send_queue.pop_front();
        }
    }

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = client_fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_MOD, client_fd, &ev);
}

void Gateway::forward_to_engine(const void* msg, size_t len) {

    ssize_t sent = write(engine_fd_, msg, len);

    if (sent < 0)
        printf("[GATEWAY] ENGINE WRITE FAILED errno=%d\n", errno);
    else
        printf("[GATEWAY] Forwarded order to engine\n");
}

} // namespace exchange
