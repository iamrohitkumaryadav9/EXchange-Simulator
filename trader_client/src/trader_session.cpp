// ============================================================================
//  trader_session.cpp — Individual algorithmic trader instance
// ============================================================================

#include "trader_session.h"
#include "order_generator.h"
#include <socket_utils.h>
#include <serialization.h>
#include <timestamp.h>
#include <sys/epoll.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <cstdio>
#include <cstring>

namespace exchange {

TraderSession::TraderSession(
    uint32_t client_id,
    const char* gateway_ip,
    uint16_t gateway_port,
    size_t total_orders)
    : client_id_(client_id),
      gateway_ip_(gateway_ip),
      gateway_port_(gateway_port),
      total_orders_(total_orders)
{}

void TraderSession::run() {

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(gateway_port_);
    inet_pton(AF_INET, gateway_ip_.c_str(), &addr.sin_addr);

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::fprintf(stderr, "[TRADER] Client %u failed to connect\n", client_id_);
        close(fd);
        return;
    }

    set_tcp_nodelay(fd);

    int epoll_fd = epoll_create1(0);

    epoll_event ev{};
    ev.events = EPOLLIN | EPOLLOUT;
    ev.data.fd = fd;

    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);

    OrderGenerator gen(1, 100'00000000LL, client_id_ ^ 0xDEADBEEF);
    TcpRecvBuffer recv_buf;

    uint64_t next_coid =
        (static_cast<uint64_t>(client_id_) << 32) + 1;

    alignas(64) uint8_t send_buf[256];

    while (orders_sent_ < total_orders_ ||
           !in_flight_times_.empty()) {

        epoll_event events[4];

        int nfds = epoll_wait(epoll_fd, events, 4, -1);

        for (int i = 0; i < nfds; ++i) {

            uint32_t revents = events[i].events;

            // =====================
            // RECEIVE EXEC REPORTS
            // =====================

            if (revents & EPOLLIN) {

                ssize_t n =
                    read(fd,
                         recv_buf.write_ptr(),
                         recv_buf.write_avail());

                if (n <= 0)
                    continue;

                recv_buf.commit(static_cast<size_t>(n));

                while (true) {

                    size_t msg_len = recv_buf.next_msg_len();

                    if (msg_len == 0)
                        break;

                    if (msg_len == SIZE_MAX)
                        return;

                    auto [hdr, valid] =
                        Parser::peek_header(
                            recv_buf.read_ptr(),
                            recv_buf.readable());

                    if (!valid)
                        break;

                    if (hdr.msg_type ==
                        static_cast<uint16_t>(MsgType::EXECUTION_REPORT)) {

                        // Zero-copy: view directly into recv buffer
                        auto rpt =
                            Parser::view<ExecutionReport>(
                                recv_buf.read_ptr(),
                                recv_buf.readable());

                        if (rpt) {

                            reports_received_++;

                            auto it =
                                in_flight_times_.find(
                                    rpt->client_order_id);

                            if (it != in_flight_times_.end()) {

                                uint64_t now = clock_ns();

                                latency_.record(
                                    now - it->second);

                                // Only remove when lifecycle ends
                                if (rpt->exec_type == ExecType::NEW ||
                                    rpt->exec_type == ExecType::REJECTED ||
                                    rpt->exec_type == ExecType::CANCELED)
                                {
                                    in_flight_times_.erase(it);
                                }
                            }

                            if (rpt->exec_type == ExecType::NEW) {

                                resting_orders_.push_back(
                                    rpt->exchange_order_id);
                            }
                        }
                    }

                    recv_buf.consume(msg_len);
                }
            }

            // =====================
            // SEND NEW ORDERS
            // =====================

            if (orders_sent_ < total_orders_) {

                ActionType act = gen.next_action();
                size_t sz = 0;

                uint64_t tracking_coid = next_coid;

                if (act == ActionType::NEW ||
                    resting_orders_.empty()) {

                    auto msg =
                        gen.generate_new_order(next_coid);

                    sz = Serializer::serialize(
                        send_buf,
                        sizeof(send_buf),
                        msg,
                        MsgType::NEW_ORDER,
                        0);

                    next_coid++;
                }

                else if (act == ActionType::CANCEL) {

                    CancelOrder msg{};
                    msg.client_order_id = next_coid;
                    msg.exchange_order_id =
                        resting_orders_.back();
                    msg.symbol_id = 1;

                    sz = Serializer::serialize(
                        send_buf,
                        sizeof(send_buf),
                        msg,
                        MsgType::CANCEL_ORDER,
                        0);

                    next_coid++;
                }

                else {

                    ModifyOrder msg{};
                    msg.client_order_id = next_coid;
                    msg.exchange_order_id =
                        resting_orders_.back();
                    msg.symbol_id = 1;
                    msg.new_price = 101'00000000LL;
                    msg.new_quantity = 50;
                    msg.side = Side::BUY;

                    sz = Serializer::serialize(
                        send_buf,
                        sizeof(send_buf),
                        msg,
                        MsgType::MODIFY_ORDER,
                        0);

                    next_coid++;
                }

                if (sz > 0) {

                    ssize_t sent = write(fd, send_buf, sz);

                    if (sent == static_cast<ssize_t>(sz)) {

#ifdef EXCHANGE_DEBUG
                        printf("[TRADER %u] Sent order %lu\n",
                               client_id_,
                               tracking_coid);
#endif

                        in_flight_times_[tracking_coid] =
                            clock_ns();

                        orders_sent_++;
                    }
                }
            }
        }
    }

    close(epoll_fd);
    close(fd);
}

} // namespace exchange