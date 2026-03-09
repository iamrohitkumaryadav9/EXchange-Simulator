// ============================================================================
//  client.cpp — Trader Client Simulator implementation
// ============================================================================

#include "client.h"
#include <socket_utils.h>
#include <timestamp.h>
#include <cstdio>
#include <cstring>
#include <unistd.h>
#include <random>

namespace exchange {

TraderClient::TraderClient(uint32_t client_id,
                           const std::string& gateway_host,
                           uint16_t gateway_port)
    : client_id_(client_id)
    , gateway_host_(gateway_host)
    , gateway_port_(gateway_port)
{}

void TraderClient::run(uint32_t num_orders, uint32_t symbol_id) {
    std::printf("[CLIENT-%u] Connecting to gateway %s:%u\n",
                client_id_, gateway_host_.c_str(), gateway_port_);

    gw_fd_ = create_tcp_connection(gateway_host_.c_str(), gateway_port_);
    set_tcp_nodelay(gw_fd_);
    set_nonblocking(gw_fd_);

    running_ = true;
    std::printf("[CLIENT-%u] Connected. Sending %u orders for symbol %u\n",
                client_id_, num_orders, symbol_id);

    // Simple strategy: alternating buy/sell limit orders
    std::mt19937 rng(client_id_);  // Deterministic seed per client
    std::uniform_int_distribution<int64_t> price_dist(
        99'00000000LL, 101'00000000LL);  // $99.00 - $101.00
    std::uniform_int_distribution<uint32_t> qty_dist(1, 100);

    uint64_t total_latency_ns = 0;
    uint32_t orders_sent = 0;

    for (uint32_t i = 0; i < num_orders && running_; ++i) {
        Side side = (i % 2 == 0) ? Side::BUY : Side::SELL;
        int64_t  price = price_dist(rng);
        uint32_t qty   = qty_dist(rng);

        uint64_t t0 = clock_ns();
        send_new_order(symbol_id, price, qty, side);
        uint64_t t1 = clock_ns();

        total_latency_ns += (t1 - t0);
        ++orders_sent;

        // Brief pause between orders (configurable)
        usleep(100);  // 100 µs between orders

        // Check for responses
        process_responses();
    }

    // Drain remaining responses
    for (int i = 0; i < 10 && running_; ++i) {
        usleep(10'000);
        process_responses();
    }

    double avg_latency_us = static_cast<double>(total_latency_ns)
                          / static_cast<double>(orders_sent) / 1000.0;

    std::printf("[CLIENT-%u] Done. %u orders sent, avg send latency: %.2f µs\n",
                client_id_, orders_sent, avg_latency_us);

    close(gw_fd_);
}

void TraderClient::send_new_order(uint32_t symbol_id, int64_t price,
                                   uint32_t quantity, Side side)
{
    auto order = msg::make_new_order(
        next_order_id_++, symbol_id, price, quantity, side);

    alignas(64) uint8_t buf[64];
    size_t n = Serializer::serialize(
        buf, sizeof(buf), order, MsgType::NEW_ORDER, next_seq_++);

    if (n > 0) {
        (void)write(gw_fd_, buf, n);
    }
}

void TraderClient::send_cancel(uint64_t client_order_id,
                                uint64_t exchange_order_id,
                                uint32_t symbol_id)
{
    auto cancel = msg::make_cancel_order(
        client_order_id, exchange_order_id, symbol_id);

    alignas(64) uint8_t buf[64];
    size_t n = Serializer::serialize(
        buf, sizeof(buf), cancel, MsgType::CANCEL_ORDER, next_seq_++);

    if (n > 0) {
        (void)write(gw_fd_, buf, n);
    }
}

void TraderClient::process_responses() {
    ssize_t n = read(gw_fd_, recv_buf_.write_ptr(), recv_buf_.write_avail());
    if (n <= 0) return;

    recv_buf_.commit(static_cast<size_t>(n));

    while (size_t msg_len = recv_buf_.next_msg_len()) {
        auto [hdr, valid] = Parser::peek_header(
            recv_buf_.read_ptr(), recv_buf_.readable());
        if (!valid) break;

        switch (static_cast<MsgType>(hdr.msg_type)) {
        case MsgType::EXECUTION_REPORT: {
            auto rpt = Parser::parse<ExecutionReport>(
                recv_buf_.read_ptr(), recv_buf_.readable());
            if (rpt) {
                const char* exec_str = "UNKNOWN";
                switch (rpt->exec_type) {
                    case ExecType::NEW:          exec_str = "NEW"; break;
                    case ExecType::FILL:         exec_str = "FILL"; break;
                    case ExecType::PARTIAL_FILL: exec_str = "PARTIAL"; break;
                    case ExecType::CANCELED:     exec_str = "CANCELED"; break;
                    case ExecType::REJECTED:     exec_str = "REJECTED"; break;
                    case ExecType::MODIFIED:     exec_str = "MODIFIED"; break;
                }
                std::printf("[CLIENT-%u] ExecReport: %s coid=%lu price=%ld qty=%u\n",
                            client_id_, exec_str,
                            rpt->client_order_id, rpt->exec_price, rpt->exec_qty);
            }
            break;
        }
        default:
            break;
        }

        recv_buf_.consume(msg_len);
    }
}

} // namespace exchange
