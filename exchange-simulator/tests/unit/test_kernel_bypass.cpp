// ============================================================================
//  test_kernel_bypass.cpp — Unit Tests for Kernel Bypass Components
// ============================================================================
//
//  Tests:
//    1. WireHeader size and alignment
//    2. WireHeader parsing from raw buffer
//    3. PacketBufferPool alloc/free cycle
//    4. Wire response building
//    5. Protocol header sizes
//    6. Validate malformed packets
//
// ============================================================================

#include <kernel_bypass.h>
#include <cstdio>
#include <cstring>
#include <cassert>

using namespace exchange;

static int tests_passed = 0;
static int tests_failed = 0;

#define TEST(name) \
    std::printf("  TEST: %-50s ", #name); \
    if (test_##name()) { \
        std::printf("[PASS]\n"); tests_passed++; \
    } else { \
        std::printf("[FAIL]\n"); tests_failed++; \
    }

// ============================================================================
//  Tests
// ============================================================================

bool test_wire_header_size() {
    static_assert(sizeof(WireHeader) == 16);
    static_assert(sizeof(EthernetHeader) == 14);
    static_assert(sizeof(IPv4Header) == 20);
    static_assert(sizeof(UDPHeader) == 8);
    static_assert(L234_HEADER_SIZE == 42);
    return true;
}

bool test_wire_header_parse() {
    // Build a valid wire message
    uint8_t buf[128]{};

    auto* hdr = reinterpret_cast<WireHeader*>(buf);
    hdr->magic    = WIRE_MAGIC;
    hdr->msg_type = static_cast<uint16_t>(MsgType::NEW_ORDER);
    hdr->msg_len  = sizeof(NewOrder);
    hdr->seq_num  = 42;

    // Write a dummy NewOrder payload
    NewOrder order{};
    order.client_order_id = 12345;
    order.symbol_id = 1;
    order.price = 100'00000000LL;
    order.quantity = 50;
    order.side = Side::BUY;
    std::memcpy(buf + sizeof(WireHeader), &order, sizeof(NewOrder));

    // Parse it back
    WireHeader parsed{};
    const void* payload = parse_wire_payload(buf,
                                              sizeof(WireHeader) + sizeof(NewOrder),
                                              parsed);

    if (!payload) return false;
    if (parsed.magic != WIRE_MAGIC) return false;
    if (parsed.msg_type != static_cast<uint16_t>(MsgType::NEW_ORDER)) return false;
    if (parsed.msg_len != sizeof(NewOrder)) return false;
    if (parsed.seq_num != 42) return false;

    const auto* parsed_order = static_cast<const NewOrder*>(payload);
    if (parsed_order->client_order_id != 12345) return false;
    if (parsed_order->symbol_id != 1) return false;

    return true;
}

bool test_packet_buffer_pool() {
    PacketBufferPool pool(64);

    if (pool.capacity() != 64) return false;
    if (pool.available() != 64) return false;

    // Allocate all buffers
    PacketBuffer* bufs[64]{};
    for (int i = 0; i < 64; ++i) {
        bufs[i] = pool.allocate();
        if (!bufs[i]) return false;
    }

    if (pool.available() != 0) return false;

    // Next alloc should fail
    auto* extra = pool.allocate();
    if (extra != nullptr) return false;

    // Release all buffers
    for (int i = 0; i < 64; ++i) {
        pool.release(bufs[i]);
    }

    if (pool.available() != 64) return false;

    // Allocate again (should work)
    auto* buf = pool.allocate();
    if (!buf) return false;
    pool.release(buf);

    return true;
}

bool test_build_wire_response() {
    uint8_t buf[256]{};

    ExecutionReport rpt{};
    rpt.client_order_id = 99;
    rpt.exec_type = ExecType::NEW;

    size_t len = build_wire_response(buf, sizeof(buf),
                                      MsgType::EXECUTION_REPORT, 7,
                                      &rpt, sizeof(ExecutionReport));

    if (len != sizeof(WireHeader) + sizeof(ExecutionReport)) return false;

    auto* hdr = reinterpret_cast<WireHeader*>(buf);
    if (hdr->magic != WIRE_MAGIC) return false;
    if (hdr->seq_num != 7) return false;
    if (hdr->msg_len != sizeof(ExecutionReport)) return false;

    return true;
}

bool test_validate_malformed() {
    // Too short
    uint8_t short_buf[4]{};
    if (validate_wire_header(short_buf, 4)) return false;

    // Bad magic
    uint8_t bad_magic[32]{};
    auto* hdr = reinterpret_cast<WireHeader*>(bad_magic);
    hdr->magic = 0xDEADBEEF;
    hdr->msg_len = 0;
    if (validate_wire_header(bad_magic, 32)) return false;

    // Good header but msg_len too large
    hdr->magic = WIRE_MAGIC;
    hdr->msg_len = 200;  // > 32 - 16 = 16 available
    if (validate_wire_header(bad_magic, 32)) return false;

    // Valid minimal header
    hdr->msg_len = 0;
    if (!validate_wire_header(bad_magic, sizeof(WireHeader))) return false;

    return true;
}

bool test_gateway_stats_alignment() {
    static_assert(sizeof(GatewayStats) == 64);
    static_assert(alignof(GatewayStats) == 64);
    return true;
}

// ============================================================================
//  Main
// ============================================================================

int main() {
    std::printf("\n╔══════════════════════════════════════════╗\n");
    std::printf("║   Kernel Bypass Unit Tests                ║\n");
    std::printf("╠══════════════════════════════════════════╣\n");

    TEST(wire_header_size);
    TEST(wire_header_parse);
    TEST(packet_buffer_pool);
    TEST(build_wire_response);
    TEST(validate_malformed);
    TEST(gateway_stats_alignment);

    std::printf("╠══════════════════════════════════════════╣\n");
    std::printf("║  Results: %d passed, %d failed              ║\n",
                tests_passed, tests_failed);
    std::printf("╚══════════════════════════════════════════╝\n\n");

    return tests_failed > 0 ? 1 : 0;
}
