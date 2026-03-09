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
#include <fcntl.h>
#include <arpa/inet.h>
#include <cstdio>
#include <cstring>
#include <random>
#include <iostream>

namespace exchange {

TraderSession::TraderSession(uint32_t client_id, const char* gateway_ip, uint16_t gateway_port, size_t total_orders)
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

    set_nonblocking(fd);
    set_tcp_nodelay(fd);

    int epoll_fd = epoll_create1(0);
    epoll_event ev{};
    ev.events = EPOLLIN | EPOLLOUT;
    ev.data.fd = fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);

    OrderGenerator gen(1 /*symbol AAPL*/, 100'00000000LL, client_id_ ^ 0xDEADBEEF);
    TcpRecvBuffer recv_buf;

    uint64_t next_coid = (static_cast<uint64_t>(client_id_) << 32) + 1;
    alignas(64) uint8_t send_io_buf[256];

    int empty_epoll_count = 0;

    while (orders_sent_ < total_orders_ || in_flight_times_.size() > 0) {
        epoll_event events[2];
        
        // Timeout 10ms so we don't stall forever if gateway drops something
        int nfds = epoll_wait(epoll_fd, events, 2, 10);

        if (nfds == 0 && orders_sent_ >= total_orders_) {
            empty_epoll_count++;
            if (empty_epoll_count > 100) { // 100 * 10ms = 1s timeout
                break;
            }
        } else if (nfds > 0) {
            empty_epoll_count = 0;
        }

        for (int i = 0; i < nfds; ++i) {
            uint32_t revents = events[i].events;

            if (revents & EPOLLIN) {
                ssize_t n = read(fd, recv_buf.write_ptr(), recv_buf.write_avail());
                if (n <= 0) {
                    close(fd);
                    close(epoll_fd);
                    return; // disconnected
                }
                recv_buf.commit(static_cast<size_t>(n));

                while (size_t ms_len = recv_buf.next_msg_len()) {
                    if (ms_len == SIZE_MAX) {
                        close(fd);
                        close(epoll_fd);
                        return; // corrupted stream
                    }
                    auto [hdr, valid] = Parser::peek_header(recv_buf.read_ptr(), recv_buf.readable());
                    if (valid && hdr.msg_type == static_cast<uint16_t>(MsgType::EXECUTION_REPORT)) {
                        auto rpt = Parser::parse<ExecutionReport>(recv_buf.read_ptr(), recv_buf.readable());
                        if (rpt) {
                            reports_received_++;
                            uint64_t coid = rpt->client_order_id;
                            auto it = in_flight_times_.find(coid);
                            if (it != in_flight_times_.end()) {
                                uint64_t sent = it->second;
                                uint64_t now  = clock_ns();
                                latency_.record(now - sent);
                                in_flight_times_.erase(it);
                            }

                            // If new order was accepted, track resting to modify/cancel later
                            if (rpt->exec_type == ExecType::NEW) {
                                resting_orders_.push_back(rpt->exchange_order_id);
                            } else if (rpt->exec_type == ExecType::FILL || rpt->exec_type == ExecType::CANCELED || rpt->exec_type == ExecType::REJECTED) {
                                auto rest_it = std::find(resting_orders_.begin(), resting_orders_.end(), rpt->exchange_order_id);
                                if (rest_it != resting_orders_.end()) resting_orders_.erase(rest_it);
                            }
                        }
                    }
                    recv_buf.consume(ms_len);
                }
            }

            if ((revents & EPOLLOUT) && orders_sent_ < total_orders_) {
                ActionType act = gen.next_action();
                size_t sz = 0;
                uint64_t tracking_coid = next_coid;

                if (act == ActionType::NEW || resting_orders_.empty()) {
                    auto msg = gen.generate_new_order(next_coid);
                    sz = Serializer::serialize(send_io_buf, sizeof(send_io_buf), msg, MsgType::NEW_ORDER, 0);
                    next_coid++;
                } else if (act == ActionType::CANCEL) {
                    CancelOrder msg{};
                    msg.client_order_id = next_coid;
                    msg.exchange_order_id = resting_orders_.back(); // Just pick last for quick hit
                    msg.symbol_id = 1;

                    sz = Serializer::serialize(send_io_buf, sizeof(send_io_buf), msg, MsgType::CANCEL_ORDER, 0);
                    next_coid++;
                } else if (act == ActionType::MODIFY) {
                    ModifyOrder msg{};
                    msg.client_order_id = next_coid;
                    msg.exchange_order_id = resting_orders_.back();
                    msg.symbol_id = 1;
                    msg.new_price = 101'00000000LL;
                    msg.new_quantity = 50;
                    msg.side = Side::BUY; // stub for matching validation
                    sz = Serializer::serialize(send_io_buf, sizeof(send_io_buf), msg, MsgType::MODIFY_ORDER, 0);
                    next_coid++;
                }

                if (sz > 0) {
                    ssize_t sent = write(fd, send_io_buf, sz);
                    if (sent == static_cast<ssize_t>(sz)) {
                        // Timestamp AFTER write to exclude outbound syscall cost
                        in_flight_times_[tracking_coid] = clock_ns();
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
