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

static uint32_t NEXT_SESSION_ID = 1;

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

                if (events[i].events & EPOLLIN)
                    on_client_data(epoll_fd, fd);

                if (events[i].events & EPOLLOUT)
                    flush_client(epoll_fd, fd);
            }
        }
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

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = client_fd;

    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &ev);

    if (client_fd >= (int)sessions_.size())
        sessions_.resize(client_fd + 1);

    sessions_[client_fd] = ClientSession{};
    sessions_[client_fd].fd = client_fd;
    sessions_[client_fd].session_id = NEXT_SESSION_ID++;

    std::printf("[GATEWAY] Client connected (fd=%d session=%u)\n",
                client_fd,
                sessions_[client_fd].session_id);
}

void Gateway::on_client_data(int epoll_fd, int client_fd) {

    if (client_fd >= (int)sessions_.size())
        return;

    auto& session = sessions_[client_fd];

    ssize_t n =
        read(client_fd,
             session.recv_buf.write_ptr(),
             session.recv_buf.write_avail());

    if (n <= 0)
        return;

    session.recv_buf.commit(n);

    while (true) {

        size_t msg_len = session.recv_buf.next_msg_len();

        if (msg_len == 0)
            break;

        auto [hdr, valid] =
            Parser::peek_header(
                session.recv_buf.read_ptr(),
                session.recv_buf.readable());

        if (!valid)
            break;

        if (hdr.msg_type ==
            static_cast<uint16_t>(MsgType::NEW_ORDER)) {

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
                    (static_cast<uint64_t>(session.session_id) << 32)
                    | lower;

                msg->client_order_id = masked;

                forward_to_engine(
                    session.recv_buf.read_ptr(),
                    msg_len);
            }
        }

        session.recv_buf.consume(msg_len);
    }
}

void Gateway::on_engine_data(int epoll_fd) {

    ssize_t n =
        read(engine_fd_,
             engine_recv_buf_.write_ptr(),
             engine_recv_buf_.write_avail());

    if (n <= 0)
        return;

    engine_recv_buf_.commit(n);

    while (true) {

        size_t msg_len = engine_recv_buf_.next_msg_len();

        if (msg_len == 0)
            break;

        auto msg =
            Parser::parse<ExecutionReport>(
                engine_recv_buf_.read_ptr(),
                engine_recv_buf_.readable());

        if (msg) {

            printf("[GATEWAY] Received execution report from engine\n");

            uint64_t masked = msg->client_order_id;

            uint32_t session_id =
                static_cast<uint32_t>(masked >> 32);

            uint32_t lower =
                static_cast<uint32_t>(masked);

            int client_fd = -1;

            for (auto& s : sessions_) {
                if (s.session_id == session_id) {
                    client_fd = s.fd;
                    break;
                }
            }

            if (client_fd != -1) {

                auto& session = sessions_[client_fd];

                auto it =
                    session.original_ids.find(lower);

                uint64_t restored =
                    (it != session.original_ids.end())
                    ? it->second
                    : lower;

                if (it != session.original_ids.end())
                    session.original_ids.erase(it);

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

                enqueue_send(epoll_fd,
                             client_fd,
                             send_buf,
                             msg_len);
            }
        }

        engine_recv_buf_.consume(msg_len);
    }
}

void Gateway::enqueue_send(int epoll_fd,
                           int client_fd,
                           const void* data,
                           size_t len) {

    auto& session = sessions_[client_fd];

    const uint8_t* p =
        static_cast<const uint8_t*>(data);

    session.send_queue.emplace_back(p, p + len);

    flush_client(epoll_fd, client_fd);
}

void Gateway::flush_client(int epoll_fd, int client_fd) {

    auto& session = sessions_[client_fd];

    while (!session.send_queue.empty()) {

        auto& msg = session.send_queue.front();

        ssize_t sent =
            write(client_fd,
                  msg.data(),
                  msg.size());

        if (sent < 0)
            return;

        if ((size_t)sent < msg.size()) {

            msg.erase(msg.begin(),
                      msg.begin() + sent);

            return;
        }

        session.send_queue.pop_front();
    }
}

void Gateway::forward_to_engine(const void* msg,
                                size_t len) {

    ssize_t sent =
        write(engine_fd_, msg, len);

    if (sent < 0)
        printf("[GATEWAY] ENGINE WRITE FAILED errno=%d\n", errno);
    else
        printf("[GATEWAY] Forwarded order to engine\n");
}

} // namespace exchange