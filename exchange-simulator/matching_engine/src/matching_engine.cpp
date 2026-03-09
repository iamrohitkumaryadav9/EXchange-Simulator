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

MatchingEngine::MatchingEngine() = default;

OrderBook& MatchingEngine::get_book(uint32_t symbol_id) {
    auto it = books_.find(symbol_id);
    if (it == books_.end()) {
        // Instantiate book: Min $0.00, Max $200.00, tick size = $0.01 (1000000 in fixed-point)
        // Max orders = 100,000 per symbol
        auto [inserted, _] = books_.emplace(
            symbol_id, std::make_unique<OrderBook>(
                symbol_id, 0, 200'00000000LL, 1'000000LL, 100000));
        return *inserted->second;
    }
    return *it->second;
}

void MatchingEngine::on_new_order(const NewOrder& msg) {
    auto& book = get_book(msg.symbol_id);

    auto result = book.add_order(
        msg.client_order_id, msg.price, msg.quantity,
        msg.side, msg.order_type, msg.time_in_force);

#ifndef NDEBUG
    std::printf("[ENGINE] NewOrder coid=%lu price=%ld qty=%u → ex_oid=%u, %zu fills\n",
                msg.client_order_id, msg.price, msg.quantity,
                result.exchange_order_id, result.fills.size());
#endif

    // Publish trades
    for (const auto& fill : result.fills) {
        TradeEvent trade{};
        trade.header.msg_type = static_cast<uint16_t>(MsgType::TRADE_EVENT);
        trade.header.msg_len  = sizeof(TradeEvent);
        trade.header.timestamp_ns = clock_ns();
        trade.trade_id        = fill.trade_id;
        trade.symbol_id       = msg.symbol_id;
        trade.price           = fill.price;
        trade.quantity        = fill.quantity;
        trade.buy_order_id    = fill.buy_order_id;
        trade.sell_order_id   = fill.sell_order_id;
        trade.aggressor_side  = fill.aggressor_side;
        publish_trade(trade);
    }

    // Publish L2 snapshot
    publish_book_update(book.build_snapshot());
}

void MatchingEngine::on_cancel_order(const CancelOrder& msg) {
    auto& book = get_book(msg.symbol_id);
        bool ok = book.cancel_order(static_cast<uint32_t>(msg.exchange_order_id));
    if (ok) {
#ifndef NDEBUG
        std::printf("[ENGINE] CancelOrder oid=%lu success\n", msg.exchange_order_id);
#endif
        publish_book_update(book.build_snapshot());
    } else {
#ifndef NDEBUG
        std::printf("[ENGINE] CancelOrder oid=%lu failed (not found)\n", msg.exchange_order_id);
#endif
    }
}

void MatchingEngine::on_modify_order(const ModifyOrder& msg) {
    auto& book = get_book(msg.symbol_id);
    auto [new_oid, fills] = book.modify_order(
        static_cast<uint32_t>(msg.exchange_order_id), msg.new_price, msg.new_quantity);
#ifndef NDEBUG
    std::printf("[ENGINE] ModifyOrder oid=%lu → new_oid=%u, %zu new fills\n",
                msg.exchange_order_id, new_oid, fills.size());
#endif

    // Publish resulting trades
    for (const auto& fill : fills) {
        TradeEvent trade{};
        trade.header.msg_type = static_cast<uint16_t>(MsgType::TRADE_EVENT);
        trade.header.msg_len  = sizeof(TradeEvent);
        trade.header.timestamp_ns = clock_ns();
        trade.trade_id        = fill.trade_id;
        trade.symbol_id       = msg.symbol_id;
        trade.price           = fill.price;
        trade.quantity        = fill.quantity;
        trade.buy_order_id    = fill.buy_order_id;
        trade.sell_order_id   = fill.sell_order_id;
        trade.aggressor_side  = fill.aggressor_side;
        publish_trade(trade);
    }

    publish_book_update(book.build_snapshot());
}

void MatchingEngine::run(const char* gateway_socket_path) {
    std::printf("[ENGINE] Starting on UNIX socket: %s\n", gateway_socket_path);

    // Initialize the SPSC queue via shared memory (creator)
    try {
        mdp_queue_ = init_shm<SPSCQueue<MDMessage, 1024>>("/mdp_queue", true);
        std::printf("[ENGINE] Created SPSC queue at /dev/shm/mdp_queue\n");
    } catch (const std::exception& e) {
        std::fprintf(stderr, "[ENGINE] Failed to allocate SPSC queue: %s\n", e.what());
        return;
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
        int nfds = epoll_wait(epoll_fd, events, 16, 100 /*ms timeout*/);

        for (int i = 0; i < nfds; ++i) {
            int fd = events[i].data.fd;

            if (fd == listen_fd) {
                // Accept new gateway connection
                int client_fd = accept(listen_fd, nullptr, nullptr);
                if (client_fd >= 0) {
                    set_nonblocking(client_fd);
                    epoll_event cev{};
                    cev.events  = EPOLLIN;
                    cev.data.fd = client_fd;
                    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &cev);
                    gateway_sessions_[client_fd] = TcpRecvBuffer{};
                    std::printf("[ENGINE] Gateway connected (fd=%d)\n", client_fd);
                }
            } else {
                // Read from gateway
                auto& recv_buf = gateway_sessions_[fd];
                ssize_t n = read(fd, recv_buf.write_ptr(), recv_buf.write_avail());
                
                if (n <= 0) {
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
                    close(fd);
                    gateway_sessions_.erase(fd);
                    std::printf("[ENGINE] Gateway disconnected (fd=%d)\n", fd);
                    continue;
                }

                recv_buf.commit(static_cast<size_t>(n));

                // Parse and dispatch framed messages
                while (size_t msg_len = recv_buf.next_msg_len()) {
                    // Protocol violation — corrupted stream
                    if (msg_len == SIZE_MAX) {
                        std::printf("[ENGINE] Protocol violation from gw fd=%d, disconnecting\n", fd);
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
                        close(fd);
                        gateway_sessions_.erase(fd);
                        break;
                    }

                    auto [hdr, valid] = Parser::peek_header(recv_buf.read_ptr(), recv_buf.readable());
                    if (!valid) break;

                    switch (static_cast<MsgType>(hdr.msg_type)) {
                    case MsgType::NEW_ORDER:
                    case MsgType::INTERNAL_NEW_ORDER: {
                        auto msg = Parser::parse<NewOrder>(recv_buf.read_ptr(), recv_buf.readable());
                        if (msg) on_new_order(*msg);
                        break;
                    }
                    case MsgType::CANCEL_ORDER:
                    case MsgType::INTERNAL_CANCEL: {
                        auto msg = Parser::parse<CancelOrder>(recv_buf.read_ptr(), recv_buf.readable());
                        if (msg) on_cancel_order(*msg);
                        break;
                    }
                    case MsgType::MODIFY_ORDER:
                    case MsgType::INTERNAL_MODIFY: {
                        auto msg = Parser::parse<ModifyOrder>(recv_buf.read_ptr(), recv_buf.readable());
                        if (msg) on_modify_order(*msg);
                        break;
                    }
                    default:
                        std::printf("[ENGINE] Unknown msg_type=0x%04x\n", hdr.msg_type);
                        break;
                    }

                    recv_buf.consume(msg_len);
                }
            }
        }
    }

    close(epoll_fd);
    close(listen_fd);
    unlink(gateway_socket_path);
    std::printf("[ENGINE] Stopped.\n");
}

void MatchingEngine::send_exec_report(int /*fd*/,
                                       const ExecutionReport& rpt) {
    ExecutionReport rpt_copy = rpt;
    alignas(64) uint8_t buf[128];
    size_t n = Serializer::serialize(
        buf, sizeof(buf), rpt_copy, MsgType::EXECUTION_REPORT, 0);

    if (n > 0) {
        for (const auto& [gw_fd, _] : gateway_sessions_) {
            if (write(gw_fd, buf, n) < 0) {
                std::fprintf(stderr, "[ENGINE] Failed to send ExecReport to gw_fd=%d\n", gw_fd);
            }
        }
    }
}

void MatchingEngine::publish_trade(const TradeEvent& trade) {
    if (!mdp_queue_) return;
    
    MDMessage msg;
    msg.length = static_cast<uint16_t>(sizeof(TradeEvent));
    std::memcpy(msg.payload, &trade, sizeof(TradeEvent));

    if (!mdp_queue_->try_push(msg)) {
        // In a real system you'd count the drop or block/spin
#ifndef NDEBUG
        std::fprintf(stderr, "[ENGINE] WARNING: MDP queue full, dropping TradeEvent\n");
#endif
    }
}

void MatchingEngine::publish_book_update(const OrderBookUpdate& update) {
    if (!mdp_queue_) return;

    MDMessage msg;
    msg.length = static_cast<uint16_t>(sizeof(OrderBookUpdate));
    std::memcpy(msg.payload, &update, sizeof(OrderBookUpdate));

    if (!mdp_queue_->try_push(msg)) {
#ifndef NDEBUG
        std::fprintf(stderr, "[ENGINE] WARNING: MDP queue full, dropping BookUpdate\n");
#endif
    }
}

} // namespace exchange
