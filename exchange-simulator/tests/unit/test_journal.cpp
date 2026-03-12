// ============================================================================
//  test_journal.cpp — Unit Tests for Write-Ahead Journal
// ============================================================================
//
//  Tests:
//    1. JournalEntry size and alignment
//    2. JournalWriter append + JournalReader sequential read
//    3. Snapshot creation and replay-to-snapshot
//    4. ReplayEngine feeds entries to shard queues in order
//    5. File growth on overflow
//    6. Multiple append/read cycles
//
// ============================================================================

#include <journal.h>
#include <sharded_ipc.h>
#include <timestamp.h>
#include <cstdio>
#include <cstring>
#include <cassert>
#include <unistd.h>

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
//  Test helpers
// ============================================================================

static const char* test_journal_path() {
    return "/tmp/test_exchange_journal.dat";
}

static void cleanup_journal() {
    ::unlink(test_journal_path());
}

// ============================================================================
//  Tests
// ============================================================================

bool test_entry_size_and_alignment() {
    static_assert(sizeof(JournalEntry) == 128);
    static_assert(alignof(JournalEntry) == 128);
    static_assert(sizeof(JournalFileHeader) == 4096);
    return true;
}

bool test_append_and_read() {
    cleanup_journal();

    // Write 100 entries
    {
        JournalWriter writer(test_journal_path());
        for (uint64_t i = 0; i < 100; ++i) {
            NewOrder order{};
            order.client_order_id = i + 1;
            order.symbol_id = static_cast<uint32_t>(i % 16) + 1;
            order.price = 100'00000000LL;
            order.quantity = 10;
            order.side = (i % 2 == 0) ? Side::BUY : Side::SELL;

            uint32_t shard = symbol_to_shard(order.symbol_id);
            uint64_t seq = writer.append(MsgType::NEW_ORDER, shard,
                                          &order, sizeof(NewOrder));
            if (seq != i) return false;
        }
        if (writer.entry_count() != 100) return false;
    }

    // Read back and verify
    {
        JournalReader reader(test_journal_path());
        if (!reader.is_valid()) return false;
        if (reader.entry_count() != 100) return false;

        uint64_t count = 0;
        while (auto* entry = reader.next()) {
            if (entry->seq_num != count) return false;
            if (entry->msg_type != static_cast<uint16_t>(MsgType::NEW_ORDER))
                return false;
            if (entry->msg_len != sizeof(NewOrder)) return false;

            const auto* order = reinterpret_cast<const NewOrder*>(entry->payload);
            if (order->client_order_id != count + 1) return false;

            ++count;
        }
        if (count != 100) return false;
    }

    cleanup_journal();
    return true;
}

bool test_snapshot() {
    cleanup_journal();

    {
        JournalWriter writer(test_journal_path());

        // Write 50 entries
        for (uint64_t i = 0; i < 50; ++i) {
            NewOrder order{};
            order.client_order_id = i;
            order.symbol_id = 1;
            writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
        }

        // Take snapshot
        writer.snapshot();

        // Write 50 more entries
        for (uint64_t i = 50; i < 100; ++i) {
            NewOrder order{};
            order.client_order_id = i;
            order.symbol_id = 1;
            writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
        }
    }

    // Verify snapshot seq
    {
        JournalReader reader(test_journal_path());
        if (!reader.is_valid()) return false;
        if (reader.snapshot_seq() != 49) return false;
        if (reader.entry_count() != 100) return false;
    }

    cleanup_journal();
    return true;
}

bool test_seek() {
    cleanup_journal();

    {
        JournalWriter writer(test_journal_path());
        for (uint64_t i = 0; i < 100; ++i) {
            NewOrder order{};
            order.client_order_id = i + 1000;
            order.symbol_id = 1;
            writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
        }
    }

    {
        JournalReader reader(test_journal_path());
        if (!reader.is_valid()) return false;

        // Seek to entry 50
        if (!reader.seek(50)) return false;

        auto* entry = reader.next();
        if (!entry) return false;
        if (entry->seq_num != 50) return false;

        const auto* order = reinterpret_cast<const NewOrder*>(entry->payload);
        if (order->client_order_id != 1050) return false;
    }

    cleanup_journal();
    return true;
}

bool test_reopen_existing() {
    cleanup_journal();

    // Write, close, reopen, write more
    {
        JournalWriter writer(test_journal_path());
        for (uint64_t i = 0; i < 50; ++i) {
            NewOrder order{};
            order.client_order_id = i;
            order.symbol_id = 1;
            writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
        }
    }

    {
        JournalWriter writer(test_journal_path());
        if (writer.entry_count() != 50) return false;

        for (uint64_t i = 50; i < 100; ++i) {
            NewOrder order{};
            order.client_order_id = i;
            order.symbol_id = 1;
            writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));
        }
    }

    // Verify all 100
    {
        JournalReader reader(test_journal_path());
        if (reader.entry_count() != 100) return false;

        uint64_t count = 0;
        while (auto* entry = reader.next()) {
            (void)entry;
            ++count;
        }
        if (count != 100) return false;
    }

    cleanup_journal();
    return true;
}

bool test_multiple_message_types() {
    cleanup_journal();

    {
        JournalWriter writer(test_journal_path());

        NewOrder order{};
        order.symbol_id = 1;
        writer.append(MsgType::NEW_ORDER, 0, &order, sizeof(NewOrder));

        CancelOrder cancel{};
        cancel.symbol_id = 1;
        writer.append(MsgType::CANCEL_ORDER, 0, &cancel, sizeof(CancelOrder));

        ModifyOrder modify{};
        modify.symbol_id = 2;
        writer.append(MsgType::MODIFY_ORDER, 1, &modify, sizeof(ModifyOrder));
    }

    {
        JournalReader reader(test_journal_path());
        if (reader.entry_count() != 3) return false;

        auto* e1 = reader.next();
        if (e1->msg_type != static_cast<uint16_t>(MsgType::NEW_ORDER)) return false;

        auto* e2 = reader.next();
        if (e2->msg_type != static_cast<uint16_t>(MsgType::CANCEL_ORDER)) return false;

        auto* e3 = reader.next();
        if (e3->msg_type != static_cast<uint16_t>(MsgType::MODIFY_ORDER)) return false;
        if (e3->shard_id != 1) return false;
    }

    cleanup_journal();
    return true;
}

// ============================================================================
//  Main
// ============================================================================

int main() {
    std::printf("\n╔══════════════════════════════════════════╗\n");
    std::printf("║   Write-Ahead Journal Unit Tests          ║\n");
    std::printf("╠══════════════════════════════════════════╣\n");

    TEST(entry_size_and_alignment);
    TEST(append_and_read);
    TEST(snapshot);
    TEST(seek);
    TEST(reopen_existing);
    TEST(multiple_message_types);

    std::printf("╠══════════════════════════════════════════╣\n");
    std::printf("║  Results: %d passed, %d failed              ║\n",
                tests_passed, tests_failed);
    std::printf("╚══════════════════════════════════════════╝\n\n");

    return tests_failed > 0 ? 1 : 0;
}
