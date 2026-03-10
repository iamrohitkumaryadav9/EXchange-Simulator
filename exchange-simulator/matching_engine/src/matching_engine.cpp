// ============================================================================
//  matching_engine.cpp — Core engine orchestrator
// ============================================================================

#include "matching_engine.h"
#include <serialization.h>
#include <socket_utils.h>
#include <timestamp.h>
#include <shm_utils.h>
#include <cstdio>
#include <cstring>
#include <sys/epoll.h>
#include <unistd.h>

namespace exchange {

MatchingEngine::MatchingEngine() {

    books_.emplace(
        1,
        std::make_unique<OrderBook>(
            1,
            0,
            200'00000000LL,
            1'000000LL,
            2000000));
}

OrderBook& MatchingEngine::get_book(uint32_t symbol_id) {
    return *books_.at(symbol_id);
}

void MatchingEngine::on_new_order(int gw_fd, const NewOrder& msg)
{
    auto& book = get_book(msg.symbol_id);

    auto result =
        book.add_order(
            msg.client_order_id,
            msg.price,
            msg.quantity,
            msg.side,
            msg.order_type,
            msg.time_in_force);

    ExecutionReport rpt{};
    rpt.client_order_id = msg.client_order_id;
    rpt.exchange_order_id = result.exchange_order_id;
    rpt.exec_type = ExecType::NEW;
    rpt.symbol_id = msg.symbol_id;

    send_exec_report(gw_fd, rpt);

    for (const auto& fill : result.fills) {

        ExecutionReport fill_rpt{};
        fill_rpt.client_order_id = msg.client_order_id;
        fill_rpt.exchange_order_id = result.exchange_order_id;
        fill_rpt.exec_type = ExecType::FILL;
        fill_rpt.symbol_id = msg.symbol_id;

        send_exec_report(gw_fd, fill_rpt);

        TradeEvent trade{};
        trade.header.msg_type =
            static_cast<uint16_t>(MsgType::TRADE_EVENT);
        trade.header.msg_len = sizeof(TradeEvent);
        trade.header.timestamp_ns = clock_ns();

        trade.trade_id = fill.trade_id;
        trade.symbol_id = msg.symbol_id;
        trade.price = fill.price;
        trade.quantity = fill.quantity;
        trade.buy_order_id = fill.buy_order_id;
        trade.sell_order_id = fill.sell_order_id;
        trade.aggressor_side = fill.aggressor_side;

        publish_trade(trade);
    }

    publish_book_update(book.build_snapshot());
}

void MatchingEngine::on_cancel_order(int gw_fd, const CancelOrder& msg)
{
    auto& book = get_book(msg.symbol_id);

    bool ok =
        book.cancel_order(
            static_cast<uint32_t>(msg.exchange_order_id));

    ExecutionReport rpt{};
    rpt.client_order_id   = msg.client_order_id;
    rpt.exchange_order_id = msg.exchange_order_id;
    rpt.symbol_id         = msg.symbol_id;

    rpt.exec_type = ok ? ExecType::CANCELED : ExecType::REJECTED;

    send_exec_report(gw_fd, rpt);

    publish_book_update(book.build_snapshot());
}

void MatchingEngine::on_modify_order(
    int gw_fd,
    const ModifyOrder& msg)
{
    auto& book = get_book(msg.symbol_id);

    auto result =
        book.modify_order(
            static_cast<uint32_t>(msg.exchange_order_id),
            msg.new_price,
            msg.new_quantity);

    uint32_t new_oid = result.new_exchange_order_id;
    auto& fills      = result.fills;

    ExecutionReport rpt{};
    rpt.client_order_id   = msg.client_order_id;
    rpt.exchange_order_id = new_oid;
    rpt.symbol_id         = msg.symbol_id;

    rpt.exec_type =
        (new_oid != NULL_ORDER_IDX)
        ? ExecType::MODIFIED
        : ExecType::REJECTED;

    send_exec_report(gw_fd, rpt);

    for (const auto& fill : fills) {

        ExecutionReport fill_rpt{};
        fill_rpt.client_order_id   = msg.client_order_id;
        fill_rpt.exchange_order_id = new_oid;
        fill_rpt.exec_type         = ExecType::FILL;
        fill_rpt.symbol_id         = msg.symbol_id;

        send_exec_report(gw_fd, fill_rpt);

        TradeEvent trade{};
        trade.header.msg_type =
            static_cast<uint16_t>(MsgType::TRADE_EVENT);
        trade.header.msg_len = sizeof(TradeEvent);
        trade.header.timestamp_ns = clock_ns();

        trade.trade_id       = fill.trade_id;
        trade.symbol_id      = msg.symbol_id;
        trade.price          = fill.price;
        trade.quantity       = fill.quantity;
        trade.buy_order_id   = fill.buy_order_id;
        trade.sell_order_id  = fill.sell_order_id;
        trade.aggressor_side = fill.aggressor_side;

        publish_trade(trade);
    }

    publish_book_update(book.build_snapshot());
}

void MatchingEngine::send_exec_report(int gw_fd, ExecutionReport rpt)
{
    alignas(64) uint8_t buf[128];

    size_t n =
        Serializer::serialize(
            buf,
            sizeof(buf),
            rpt,
            MsgType::EXECUTION_REPORT,
            0);

    if (n > 0) {
        printf("[ENGINE] Sending execution report\n");
        if (write(gw_fd, buf, n) < 0) {
            std::fprintf(stderr,
                "[ENGINE] ExecReport send failed\n");
        }
    }
}

void MatchingEngine::run(const char* gateway_socket_path)
{
    std::printf("[ENGINE] Starting on UNIX socket: %s\n",
                gateway_socket_path);

    try {
        mdp_queue_ =
            init_shm<SPSCQueue<MDMessage,1024>>(
                "/mdp_queue",
                true);

        std::printf(
            "[ENGINE] Created SPSC queue at /dev/shm/mdp_queue\n");

    } catch (...) {
        std::fprintf(stderr,
            "[ENGINE] Failed to initialize MDP queue\n");
    }

    int listen_fd = create_unix_listener(gateway_socket_path);
    int epoll_fd  = epoll_create1(0);

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = listen_fd;

    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev);

    running_ = true;

    std::printf("[ENGINE] Listening for gateway connections...\n");

    while (running_) {

        epoll_event events[16];
        int nfds = epoll_wait(epoll_fd, events, 16, 100);

        for (int i = 0; i < nfds; ++i) {

            int fd = events[i].data.fd;

            if (fd == listen_fd) {

                int client_fd = accept(listen_fd, nullptr, nullptr);

                if (client_fd >= 0) {

                    set_nonblocking(client_fd);

                    epoll_event cev{};
                    cev.events  = EPOLLIN;
                    cev.data.fd = client_fd;

                    epoll_ctl(epoll_fd,
                              EPOLL_CTL_ADD,
                              client_fd,
                              &cev);

                    gateway_sessions_[client_fd] =
                        TcpRecvBuffer{};

                    std::printf(
                        "[ENGINE] Gateway connected (fd=%d)\n",
                        client_fd);
                }

            } else {

                auto& recv_buf =
                    gateway_sessions_[fd];

                ssize_t n =
                    read(
                        fd,
                        recv_buf.write_ptr(),
                        recv_buf.write_avail());

                if (n < 0) {
                    if (errno == EAGAIN ||
                        errno == EWOULDBLOCK)
                        continue;
                }

                if (n <= 0) {

                    epoll_ctl(epoll_fd,
                              EPOLL_CTL_DEL,
                              fd,
                              nullptr);

                    close(fd);

                    gateway_sessions_.erase(fd);

                    if (gateway_sessions_.empty())
                        std::printf(
                            "[ENGINE] All gateways disconnected\n");

                    std::printf(
                        "[ENGINE] Gateway disconnected (fd=%d)\n",
                        fd);

                    continue;
                }

                recv_buf.commit(
                    static_cast<size_t>(n));

while (true) {

    size_t msg_len = recv_buf.next_msg_len();

    if (msg_len == 0)
        break;

    if (msg_len == SIZE_MAX) {
        std::printf("[ENGINE] Protocol violation\n");
        break;
    }

    auto [hdr, valid] =
        Parser::peek_header(
            recv_buf.read_ptr(),
            recv_buf.readable());

    if (!valid)
        break;

    switch (static_cast<MsgType>(hdr.msg_type)) {

      case MsgType::NEW_ORDER: {

    printf("[ENGINE] Received NEW_ORDER\n");

    auto msg =
        Parser::parse<NewOrder>(
            recv_buf.read_ptr(),
            recv_buf.readable());

    if (msg)
        on_new_order(fd, *msg);

    break;
}

        case MsgType::CANCEL_ORDER: {
            auto msg =
                Parser::parse<CancelOrder>(
                    recv_buf.read_ptr(),
                    recv_buf.readable());

            if (msg)
                on_cancel_order(fd, *msg);
            break;
        }

        case MsgType::MODIFY_ORDER: {
            auto msg =
                Parser::parse<ModifyOrder>(
                    recv_buf.read_ptr(),
                    recv_buf.readable());

            if (msg)
                on_modify_order(fd, *msg);
            break;
        }

        default:
            std::printf("[ENGINE] Unknown msg_type=%u\n", hdr.msg_type);
            break;
    }

    recv_buf.consume(msg_len);
}
            }
        }
    }

    close(epoll_fd);
    close(listen_fd);
}

void MatchingEngine::publish_trade(const TradeEvent& trade)
{
    if (!mdp_queue_) return;

    MDMessage msg{};
    msg.length = sizeof(TradeEvent);

    std::memcpy(
        msg.payload,
        &trade,
        sizeof(TradeEvent));

    if (!mdp_queue_->try_push(msg)) {
#ifndef NDEBUG
        std::fprintf(stderr,
            "[ENGINE] MDP queue full\n");
#endif
    }
}

void MatchingEngine::publish_book_update(
    const OrderBookUpdate& update)
{
    if (!mdp_queue_) return;

    MDMessage msg{};
    msg.length = sizeof(OrderBookUpdate);

    std::memcpy(
        msg.payload,
        &update,
        sizeof(OrderBookUpdate));

    if (!mdp_queue_->try_push(msg)) {
#ifndef NDEBUG
        std::fprintf(stderr,
            "[ENGINE] MDP queue full\n");
#endif
    }
}

} // namespace exchange