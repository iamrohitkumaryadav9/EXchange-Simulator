#include <gtest/gtest.h>

#include <random>
#include <set>

#include "core/level_bitmap.h"

using exchange::LevelBitmap;

TEST(LevelBitmap, MatchesAnOrderedSet) {
    for (uint32_t size : {1u, 64u, 65u, 4096u, 4097u, 300'000u}) {
        LevelBitmap map(size);
        std::set<uint32_t> set;
        std::mt19937 rng(size);
        for (int i = 0; i < 20'000; ++i) {
            const uint32_t x = static_cast<uint32_t>(rng() % size);
            if (rng() % 2) {
                map.set(x);
                set.insert(x);
            } else {
                map.clear(x);
                set.erase(x);
            }
            const uint32_t q = static_cast<uint32_t>(rng() % size);
            auto above = set.upper_bound(q);
            ASSERT_EQ(map.next_above(q), above == set.end() ? LevelBitmap::kNone : *above);
            auto below = set.lower_bound(q);
            ASSERT_EQ(map.next_below(q), below == set.begin() ? LevelBitmap::kNone : *--below);
            ASSERT_EQ(map.test(q), set.contains(q));
        }
    }
}
