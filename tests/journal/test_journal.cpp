#include <gtest/gtest.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstring>
#include <filesystem>
#include <fstream>
#include <random>
#include <string_view>
#include <vector>

#include "common/crc32c.h"
#include "core/shard_core.h"
#include "journal/journal.h"

using namespace exchange;
namespace fs = std::filesystem;

namespace {

class JournalTest : public testing::Test {
protected:
    void SetUp() override {
        dir_ = fs::temp_directory_path() / ("exsim-" + std::to_string(::getpid()));
        fs::remove_all(dir_);
        fs::create_directories(dir_);
        path_ = dir_ / "j";
    }
    void TearDown() override { fs::remove_all(dir_); }

    static std::vector<Command> commands(size_t n, uint64_t from = 0) {
        std::vector<Command> v(n);
        for (size_t i = 0; i < n; ++i) v[i].client_order_id = 1000 + from + i;
        return v;
    }
    static std::vector<uint64_t> read_ids(const Journal& j) {
        std::vector<uint64_t> ids;
        j.replay([&](const Command& c) { ids.push_back(c.client_order_id); });
        return ids;
    }
    static std::vector<uint64_t> ids_from(uint64_t first, size_t n) {
        std::vector<uint64_t> v(n);
        for (size_t i = 0; i < n; ++i) v[i] = first + i;
        return v;
    }
    void damage(uint64_t record, size_t byte, char flip) {
        std::fstream f(path_, std::ios::in | std::ios::out | std::ios::binary);
        const auto at = static_cast<std::streamoff>(4096 + record * 64 + byte);
        char c = 0;
        f.seekg(at).get(c);
        f.seekp(at).put(static_cast<char>(c ^ flip));
    }
    void zero(uint64_t record) {
        std::fstream f(path_, std::ios::in | std::ios::out | std::ios::binary);
        const char zeros[64] = {};
        f.seekp(static_cast<std::streamoff>(4096 + record * 64)).write(zeros, 64);
    }

    fs::path dir_, path_;
};

}  // namespace

TEST(Crc32c, KnownValueAndBothVersionsAgree) {
    constexpr std::string_view s = "123456789";
    EXPECT_EQ(crc32c(s.data(), s.size()), 0xE3069283u);
    EXPECT_EQ(crc32c_portable(s.data(), s.size()), 0xE3069283u);
}

TEST_F(JournalTest, ReopenReturnsEverythingInOrder) {
    {
        Journal j(path_, 1, Durability::Sync);
        for (int i = 0; i < 10; ++i) {
            auto b = commands(100, static_cast<uint64_t>(i) * 100);
            j.append(b);
        }
    }
    Journal j(path_, 1, Durability::Sync);
    EXPECT_EQ(j.torn_records(), 0u);
    EXPECT_EQ(read_ids(j), ids_from(1000, 1000));
}

TEST_F(JournalTest, RefusesOtherSettingsAndASecondWriter) {
    Journal j(path_, 1, Durability::Async);
    EXPECT_THROW(Journal(path_, 1, Durability::Async), JournalError);
    fs::copy_file(path_, dir_ / "copy");
    EXPECT_THROW(Journal(dir_ / "copy", 2, Durability::Async), JournalError);
}

// A power cut can lose any part of the batch that was being written, in any
// order. What was accepted before it must survive, and the journal must go on.
TEST_F(JournalTest, AnyDamageToTheLastBatchKeepsAllEarlierOnes) {
    std::mt19937 rng(3);
    for (int round = 0; round < 200; ++round) {
        fs::remove(path_);
        {
            Journal j(path_, 1, Durability::Async);
            auto a = commands(300 % Journal::kMaxBatch + 50), b = commands(100, 94);
            j.append(a);
            j.append(b);
        }
        uint64_t first_bad = UINT64_MAX;
        for (int k = 0; k < 1 + round % 5; ++k) {
            const uint64_t r = 94 + rng() % 100;
            if (rng() % 2)
                zero(r);
            else
                damage(r, rng() % 64, static_cast<char>(1 << (rng() % 8)));
            first_bad = std::min(first_bad, r);
        }
        // Damaging the same bit twice repairs it, so at least first_bad records remain.
        size_t kept;
        {
            Journal j(path_, 1, Durability::Async);
            const auto ids = read_ids(j);
            kept = ids.size();
            ASSERT_GE(kept, 94u) << "an accepted command was lost";
            ASSERT_GE(kept, first_bad);
            ASSERT_EQ(ids, ids_from(1000, kept));
            auto c = commands(1, 5000);
            j.append(c);
        }
        // Old records from the torn batch must not come back to life.
        Journal j(path_, 1, Durability::Async);
        ASSERT_EQ(j.records(), kept + 1);
        ASSERT_EQ(read_ids(j).back(), 6000u);
    }
}

TEST_F(JournalTest, RefusesDamageInTheMiddle) {
    {
        Journal j(path_, 1, Durability::Async);
        for (uint64_t i = 0; i < 5; ++i) {
            auto b = commands(Journal::kMaxBatch, i * Journal::kMaxBatch);
            j.append(b);
        }
    }
    damage(10, 20, 1);
    EXPECT_THROW(Journal(path_, 1, Durability::Async), JournalError);
}

TEST_F(JournalTest, AHalfWrittenLastRecordIsCutOff) {
    {
        Journal j(path_, 1, Durability::Async);
        auto a = commands(10);
        j.append(a);
    }
    fs::resize_file(path_, 4096 + 9 * 64 + 17);
    Journal j(path_, 1, Durability::Async);
    EXPECT_EQ(j.records(), 9u);
}

// Kill a process with SIGKILL while it trades, then recover. Everything it had
// accepted must be there, and replay must give the same state.
TEST_F(JournalTest, SurvivesKillAtRandomMoments) {
    CoreConfig cfg;
    cfg.num_symbols = 2;
    cfg.max_accounts = 8;
    cfg.book.max_orders = 1 << 14;
    struct NullSink {
        uint64_t trades = 0;
        void report(const ExecReport& r) { trades += r.trade_id != 0; }
        void market_data(const MdEvent&) {}
    };
    const auto command = [](uint64_t i) {
        std::mt19937_64 rng(i);
        Command c;
        c.client_order_id = i;
        c.account = static_cast<uint32_t>(rng() % 8);
        c.symbol = static_cast<uint32_t>(rng() % 2);
        c.side = rng() % 2 ? Side::Buy : Side::Sell;
        c.price = (10'000 + static_cast<int64_t>(rng() % 21) - 10) * (kPriceScale / 100);
        c.quantity = 1 + static_cast<uint32_t>(rng() % 50);
        return c;
    };

    std::mt19937 rng(11);
    uint64_t done = 0, trades = 0;
    for (int round = 0; round < 25; ++round) {
        int pipe_fd[2];
        ASSERT_EQ(::pipe(pipe_fd), 0);
        const pid_t child = ::fork();
        if (child == 0) {
            Journal j(path_, cfg.fingerprint(), Durability::Async);
            ShardCore core(cfg);
            NullSink sink;
            j.replay([&](const Command& c) { core.process(c, sink); });
            for (uint64_t i = j.records();;) {
                std::vector<Command> batch;
                for (uint64_t k = 0; k < 1 + i % 40; ++k) batch.push_back(command(++i));
                j.append(batch);
                for (const Command& c : batch) core.process(c, sink);
                // Only now does anyone outside hear about it.
                if (::write(pipe_fd[1], &i, sizeof i) != sizeof i) ::_exit(1);
            }
        }
        ::close(pipe_fd[1]);
        uint64_t told = 0, v;
        const uint64_t target = done + 1 + rng() % 3000;
        while (::read(pipe_fd[0], &v, sizeof v) == sizeof v) {
            told = v;
            if (told >= target) break;
        }
        ::usleep(static_cast<useconds_t>(rng() % 300));
        ::kill(child, SIGKILL);
        ::waitpid(child, nullptr, 0);
        while (::read(pipe_fd[0], &v, sizeof v) == sizeof v) told = v;
        ::close(pipe_fd[0]);

        Journal j(path_, cfg.fingerprint(), Durability::Async);
        ASSERT_GE(j.records(), told) << "an accepted command was lost";
        ShardCore recovered(cfg), expected(cfg);
        NullSink a, b;
        j.replay([&](const Command& c) { recovered.process(c, a); });
        for (uint64_t i = 1; i <= j.records(); ++i) {
            Command c = command(i);
            expected.process(c, b);
        }
        recovered.check_invariants();
        ASSERT_EQ(recovered.digest(), expected.digest());
        done = j.records();
        trades = a.trades;
    }
    EXPECT_GT(trades, 1000u) << "a recovery test with no trades would prove little";
}
