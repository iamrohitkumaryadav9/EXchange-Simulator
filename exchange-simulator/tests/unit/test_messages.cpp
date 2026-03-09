// ============================================================================
//  test_messages.cpp — Unit tests for binary message protocol
// ============================================================================

#include <messages.h>
#include <serialization.h>
#include <cstdio>
#include <cassert>
#include <cstring>

using namespace exchange;

static int tests_passed = 0;

#define TEST(name) \
    std::printf("  %-40s ", #name "..."); \
    test_##name(); \
    ++tests_passed; \
    std::printf("PASS\n");

// ─── Test: struct sizes match static_assert expectations ────────────────────
void test_struct_sizes() {
    assert(sizeof(MessageHeader)   == 20);
    assert(sizeof(NewOrder)        == 48);
    assert(sizeof(CancelOrder)     == 40);
    assert(sizeof(ModifyOrder)     == 56);
    assert(sizeof(TradeEvent)      == 64);
    assert(sizeof(OrderBookUpdate) == 348);
    assert(sizeof(ExecutionReport) == 64);
    assert(sizeof(Heartbeat)       == 20);
    assert(sizeof(Logon)           == 28);
    assert(sizeof(Logout)          == 24);
}

// ─── Test: serialize → parse round-trip for NewOrder ────────────────────────
void test_new_order_roundtrip() {
    auto order = msg::make_new_order(
        12345, 42, 150'00000000LL, 100, Side::BUY,
        OrderType::LIMIT, TimeInForce::IOC);

    alignas(64) uint8_t buf[128];
    size_t written = Serializer::serialize(
        buf, sizeof(buf), order, MsgType::NEW_ORDER, 7);

    assert(written == sizeof(NewOrder));

    auto parsed = Parser::parse<NewOrder>(buf, written);
    assert(parsed.has_value());
    assert(parsed->client_order_id == 12345);
    assert(parsed->symbol_id       == 42);
    assert(parsed->price           == 150'00000000LL);
    assert(parsed->quantity         == 100);
    assert(parsed->side            == Side::BUY);
    assert(parsed->order_type      == OrderType::LIMIT);
    assert(parsed->time_in_force   == TimeInForce::IOC);
    assert(parsed->header.sequence_num == 7);
    assert(parsed->header.msg_len  == sizeof(NewOrder));
}

// ─── Test: serialize → parse round-trip for CancelOrder ─────────────────────
void test_cancel_order_roundtrip() {
    auto cancel = msg::make_cancel_order(111, 222, 1);

    alignas(64) uint8_t buf[128];
    size_t written = Serializer::serialize(
        buf, sizeof(buf), cancel, MsgType::CANCEL_ORDER, 1);

    assert(written == sizeof(CancelOrder));

    auto parsed = Parser::parse<CancelOrder>(buf, written);
    assert(parsed.has_value());
    assert(parsed->client_order_id   == 111);
    assert(parsed->exchange_order_id == 222);
    assert(parsed->symbol_id         == 1);
}

// ─── Test: serialize → parse round-trip for ModifyOrder ─────────────────────
void test_modify_order_roundtrip() {
    auto modify = msg::make_modify_order(
        10, 20, 1, 200'00000000LL, 50, Side::SELL);

    alignas(64) uint8_t buf[128];
    size_t written = Serializer::serialize(
        buf, sizeof(buf), modify, MsgType::MODIFY_ORDER, 3);

    assert(written == sizeof(ModifyOrder));

    auto parsed = Parser::parse<ModifyOrder>(buf, written);
    assert(parsed.has_value());
    assert(parsed->new_price    == 200'00000000LL);
    assert(parsed->new_quantity == 50);
    assert(parsed->side         == Side::SELL);
}

// ─── Test: serialize → parse round-trip for TradeEvent ──────────────────────
void test_trade_event_roundtrip() {
    auto trade = msg::make_trade_event(
        999, 1, 100'50000000LL, 25, 100, 200, Side::BUY);

    alignas(64) uint8_t buf[128];
    size_t written = Serializer::serialize(
        buf, sizeof(buf), trade, MsgType::TRADE_EVENT, 1);

    assert(written == sizeof(TradeEvent));

    auto parsed = Parser::parse<TradeEvent>(buf, written);
    assert(parsed.has_value());
    assert(parsed->trade_id       == 999);
    assert(parsed->price          == 100'50000000LL);
    assert(parsed->quantity        == 25);
    assert(parsed->aggressor_side == Side::BUY);
}

// ─── Test: buffer too small → parse returns nullopt ─────────────────────────
void test_parse_insufficient_buffer() {
    uint8_t tiny_buf[4] = {0};
    auto result = Parser::parse<NewOrder>(tiny_buf, sizeof(tiny_buf));
    assert(!result.has_value());
}

// ─── Test: peek_header on valid data ────────────────────────────────────────
void test_peek_header() {
    auto hb = msg::make_heartbeat();

    alignas(64) uint8_t buf[64];
    size_t written = Serializer::serialize(
        buf, sizeof(buf), hb, MsgType::HEARTBEAT, 42);

    auto [hdr, valid] = Parser::peek_header(buf, written);
    assert(valid);
    assert(hdr.msg_type     == static_cast<uint16_t>(MsgType::HEARTBEAT));
    assert(hdr.msg_len      == sizeof(Heartbeat));
    assert(hdr.sequence_num == 42);
}

// ─── Test: TcpRecvBuffer accumulation ───────────────────────────────────────
void test_tcp_recv_buffer() {
    TcpRecvBuffer rbuf(4096);
    assert(rbuf.readable() == 0);
    assert(rbuf.next_msg_len() == 0);

    // Simulate receiving a NewOrder
    auto order = msg::make_new_order(1, 1, 100'00000000LL, 10, Side::BUY);
    alignas(64) uint8_t wire[64];
    size_t n = Serializer::serialize(
        wire, sizeof(wire), order, MsgType::NEW_ORDER, 1);

    std::memcpy(rbuf.write_ptr(), wire, n);
    rbuf.commit(n);

    assert(rbuf.readable()    == n);
    assert(rbuf.next_msg_len() == n);

    rbuf.consume(n);
    assert(rbuf.readable()    == 0);
    assert(rbuf.next_msg_len() == 0);
}

// ─── Test: msg_wire_size runtime lookup ─────────────────────────────────────
void test_msg_wire_size() {
    assert(msg_wire_size(MsgType::NEW_ORDER)         == sizeof(NewOrder));
    assert(msg_wire_size(MsgType::CANCEL_ORDER)      == sizeof(CancelOrder));
    assert(msg_wire_size(MsgType::MODIFY_ORDER)      == sizeof(ModifyOrder));
    assert(msg_wire_size(MsgType::TRADE_EVENT)        == sizeof(TradeEvent));
    assert(msg_wire_size(MsgType::ORDER_BOOK_UPDATE)  == sizeof(OrderBookUpdate));
    assert(msg_wire_size(MsgType::EXECUTION_REPORT)   == sizeof(ExecutionReport));
}

// ─── Main ───────────────────────────────────────────────────────────────────
int main() {
    std::printf("Running message protocol tests:\n");

    TEST(struct_sizes)
    TEST(new_order_roundtrip)
    TEST(cancel_order_roundtrip)
    TEST(modify_order_roundtrip)
    TEST(trade_event_roundtrip)
    TEST(parse_insufficient_buffer)
    TEST(peek_header)
    TEST(tcp_recv_buffer)
    TEST(msg_wire_size)

    std::printf("\n%d tests passed.\n", tests_passed);
    return 0;
}
