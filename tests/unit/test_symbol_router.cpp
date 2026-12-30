// ============================================================================
//  test_symbol_router.cpp — Unit tests for symbol-to-shard routing
// ============================================================================

#include <shard_config.h>
#include <cstdio>
#include <cassert>
#include <set>

using namespace exchange;

static int tests_passed = 0;

#define TEST(name) \
    std::printf("  %-50s ", #name "..."); \
    test_##name(); \
    ++tests_passed; \
    std::printf("PASS\n");

// ─── Test: deterministic routing ────────────────────────────────────────────
void test_deterministic_routing() {
    // Same symbol always maps to same shard
    for (uint32_t sym = 0; sym < MAX_SYMBOLS_TOTAL; ++sym) {
        uint32_t shard1 = symbol_to_shard(sym);
        uint32_t shard2 = symbol_to_shard(sym);
        assert(shard1 == shard2);
    }
}

// ─── Test: shard_id always < NUM_SHARDS ─────────────────────────────────────
void test_shard_range() {
    for (uint32_t sym = 0; sym < 100000; ++sym) {
        uint32_t shard = symbol_to_shard(sym);
        assert(shard < NUM_SHARDS);
    }
}

// ─── Test: all shards get symbols ───────────────────────────────────────────
void test_distribution() {
    std::set<uint32_t> seen_shards;
    for (uint32_t sym = 0; sym < NUM_SHARDS * 4; ++sym) {
        seen_shards.insert(symbol_to_shard(sym));
    }
    assert(seen_shards.size() == NUM_SHARDS);
}

// ─── Test: symbol_owned_by_shard consistency ────────────────────────────────
void test_ownership_consistency() {
    for (uint32_t sym = 0; sym < MAX_SYMBOLS_TOTAL; ++sym) {
        uint32_t shard = symbol_to_shard(sym);
        assert(symbol_owned_by_shard(sym, shard));

        // Should not be owned by any other shard
        for (uint32_t other = 0; other < NUM_SHARDS; ++other) {
            if (other != shard) {
                assert(!symbol_owned_by_shard(sym, other));
            }
        }
    }
}

// ─── Test: boundary values ──────────────────────────────────────────────────
void test_boundary_values() {
    // symbol_id = 0
    uint32_t s0 = symbol_to_shard(0);
    assert(s0 < NUM_SHARDS);

    // symbol_id = NUM_SHARDS - 1  →  should map to shard NUM_SHARDS-1
    uint32_t sn = symbol_to_shard(NUM_SHARDS - 1);
    assert(sn == NUM_SHARDS - 1);

    // symbol_id = NUM_SHARDS  →  should wrap to shard 0
    uint32_t sw = symbol_to_shard(NUM_SHARDS);
    assert(sw == 0);
}

// ─── Test: bitmask equivalence with modulo ──────────────────────────────────
void test_bitmask_modulo_equivalence() {
    // Verify bitmask routing matches modulo for all symbols
    for (uint32_t sym = 0; sym < 100000; ++sym) {
        uint32_t bitmask_result = sym & (NUM_SHARDS - 1);
        uint32_t modulo_result  = sym % NUM_SHARDS;
        assert(bitmask_result == modulo_result);
    }
}

// ─── Test: constexpr evaluation ─────────────────────────────────────────────
void test_constexpr_routing() {
    // Verify routing is constexpr-evaluable
    constexpr uint32_t s1 = symbol_to_shard(1);
    constexpr uint32_t s5 = symbol_to_shard(5);
    static_assert(s1 < NUM_SHARDS);
    static_assert(s5 < NUM_SHARDS);
    (void)s1; (void)s5;
}

// ─── Test: even distribution across shards ──────────────────────────────────
void test_even_distribution() {
    uint32_t counts[NUM_SHARDS] = {};
    uint32_t n = NUM_SHARDS * 100;

    for (uint32_t sym = 0; sym < n; ++sym) {
        counts[symbol_to_shard(sym)]++;
    }

    uint32_t expected = n / NUM_SHARDS;
    for (uint32_t i = 0; i < NUM_SHARDS; ++i) {
        assert(counts[i] == expected);
    }
}

int main() {
    std::printf("Running symbol router tests (NUM_SHARDS=%u):\n", NUM_SHARDS);

    TEST(deterministic_routing)
    TEST(shard_range)
    TEST(distribution)
    TEST(ownership_consistency)
    TEST(boundary_values)
    TEST(bitmask_modulo_equivalence)
    TEST(constexpr_routing)
    TEST(even_distribution)

    std::printf("\n%d tests passed.\n", tests_passed);
    return 0;
}
