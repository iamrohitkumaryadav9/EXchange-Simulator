// ============================================================================
//  test_messages.cpp — Unit tests for binary message protocol
// ============================================================================

#include <messages.h>
#include <serialization.h>
#include <ipc_queue.h>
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

// ─── Test: structs are trivially copyable and pack(1) preserves wire size ───
void test_struct_alignment() {
    // Pack(1) structs have natural alignof=1, alignment is at point-of-use.
    // Verify all structs are trivially copyable for reinterpret_cast safety.
    static_assert(std::is_trivially_copyable_v<MessageHeader>);
    static_assert(std::is_trivially_copyable_v<NewOrder>);
    static_assert(std::is_trivially_copyable_v<CancelOrder>);
    static_assert(std::is_trivially_copyable_v<ModifyOrder>);
    static_assert(std::is_trivially_copyable_v<TradeEvent>);
    static_assert(std::is_trivially_copyable_v<OrderBookUpdate>);
    static_assert(std::is_trivially_copyable_v<ExecutionReport>);
    static_assert(std::is_trivially_copyable_v<Heartbeat>);
    static_assert(std::is_trivially_copyable_v<Logon>);
    static_assert(std::is_trivially_copyable_v<Logout>);

    // Verify point-of-use aligned buffers satisfy MSG_ALIGN
    alignas(64) uint8_t buf[256];
    assert(reinterpret_cast<uintptr_t>(buf) % MSG_ALIGN == 0);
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

// ─── Test: TcpRecvBuffer accumulation (ring buffer version) ─────────────────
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

    // Consume (should be O(1) with ring buffer — no memmove)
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

// ─── Test: zero-copy view returns valid pointer ─────────────────────────────
void test_zero_copy_view() {
    auto order = msg::make_new_order(
        42, 1, 100'00000000LL, 50, Side::BUY);

    // Serialize into an aligned buffer
    alignas(64) uint8_t buf[128];
    size_t written = Serializer::serialize(
        buf, sizeof(buf), order, MsgType::NEW_ORDER, 1);

    // View should return a pointer directly into buf (no copy)
    auto view = Parser::view<NewOrder>(buf, written);
    assert(view);
    assert(view->client_order_id == 42);
    assert(view->symbol_id       == 1);
    assert(view->price           == 100'00000000LL);
    assert(view->quantity         == 50);
    assert(view->side            == Side::BUY);

    // Verify the pointer is actually into buf, not a copy
    const auto* ptr = view.get();
    assert(ptr == reinterpret_cast<const NewOrder*>(buf));
}

// ─── Test: zero-copy view with insufficient buffer ──────────────────────────
void test_zero_copy_view_insufficient() {
    uint8_t tiny[4] = {0};
    auto view = Parser::view<NewOrder>(tiny, sizeof(tiny));
    assert(!view);
}

// ─── Test: write_in_place constructs message directly in buffer ─────────────
void test_write_in_place() {
    alignas(64) uint8_t buf[128];

    auto* msg = Serializer::write_in_place<NewOrder>(
        buf, sizeof(buf), MsgType::NEW_ORDER, 99);

    assert(msg != nullptr);
    assert(msg == reinterpret_cast<NewOrder*>(buf));

    // Fill fields directly (no intermediate struct)
    msg->client_order_id = 777;
    msg->symbol_id       = 3;
    msg->price           = 200'00000000LL;
    msg->quantity         = 25;
    msg->side            = Side::SELL;
    msg->order_type      = OrderType::LIMIT;
    msg->time_in_force   = TimeInForce::GTC;

    // Verify header was pre-stamped
    assert(msg->header.msg_type == static_cast<uint16_t>(MsgType::NEW_ORDER));
    assert(msg->header.msg_len  == sizeof(NewOrder));
    assert(msg->header.sequence_num == 99);

    // Verify fields are readable through a view
    auto view = Parser::view<NewOrder>(buf, sizeof(NewOrder));
    assert(view);
    assert(view->client_order_id == 777);
    assert(view->price           == 200'00000000LL);
    assert(view->side            == Side::SELL);
}

// ─── Test: IPCMessage emplace builds payload in-place ───────────────────────
void test_ipc_emplace() {
    IPCMessage ipc_msg{};

    auto* order = ipc_msg.emplace<NewOrder>(MsgType::NEW_ORDER, 42);
    assert(order != nullptr);

    // Fill directly
    order->client_order_id = 123;
    order->symbol_id       = 1;
    order->price           = 150'00000000LL;
    order->quantity         = 100;
    order->side            = Side::BUY;

    // Verify IPC envelope
    assert(ipc_msg.msg_type   == static_cast<uint16_t>(MsgType::NEW_ORDER));
    assert(ipc_msg.msg_len    == sizeof(NewOrder));
    assert(ipc_msg.session_id == 42);

    // Verify payload is readable through as<T>()
    const auto* view = ipc_msg.as<NewOrder>();
    assert(view->client_order_id == 123);
    assert(view->price           == 150'00000000LL);
    assert(view->side            == Side::BUY);
}

// ─── Test: TcpRecvBuffer multiple messages (ring buffer validation) ─────────
void test_tcp_recv_buffer_multi() {
    TcpRecvBuffer rbuf(4096);

    // Send 3 messages into the buffer
    for (int i = 0; i < 3; ++i) {
        auto order = msg::make_new_order(
            static_cast<uint64_t>(i), 1, 100'00000000LL, 10, Side::BUY);
        alignas(64) uint8_t wire[64];
        size_t n = Serializer::serialize(
            wire, sizeof(wire), order, MsgType::NEW_ORDER,
            static_cast<uint64_t>(i));

        std::memcpy(rbuf.write_ptr(), wire, n);
        rbuf.commit(n);
    }

    assert(rbuf.readable() == 3 * sizeof(NewOrder));

    // Consume one at a time (O(1) each, no memmove)
    for (int i = 0; i < 3; ++i) {
        size_t msg_len = rbuf.next_msg_len();
        assert(msg_len == sizeof(NewOrder));

        auto view = Parser::view<NewOrder>(rbuf.read_ptr(), rbuf.readable());
        assert(view);
        assert(view->client_order_id == static_cast<uint64_t>(i));

        rbuf.consume(msg_len);
    }

    assert(rbuf.readable() == 0);
}

// ─── Main ───────────────────────────────────────────────────────────────────
int main() {
    std::printf("Running message protocol tests:\n");

    TEST(struct_sizes)
    TEST(struct_alignment)
    TEST(new_order_roundtrip)
    TEST(cancel_order_roundtrip)
    TEST(modify_order_roundtrip)
    TEST(trade_event_roundtrip)
    TEST(parse_insufficient_buffer)
    TEST(peek_header)
    TEST(tcp_recv_buffer)
    TEST(msg_wire_size)
    TEST(zero_copy_view)
    TEST(zero_copy_view_insufficient)
    TEST(write_in_place)
    TEST(ipc_emplace)
    TEST(tcp_recv_buffer_multi)

    std::printf("\n%d tests passed.\n", tests_passed);
    return 0;
}
