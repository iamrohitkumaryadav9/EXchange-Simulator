// The matching engine: one thread per shard, plus the market data publisher.

#include <signal.h>
#include <sys/stat.h>

#include <cinttypes>
#include <memory>
#include <thread>
#include <vector>

#include "engine/shard.h"

using namespace exchange;

namespace {

constexpr const char* kUsage = R"(matching_engine [options]
  --instance NAME        shared memory name (default: exsim)
  --journal-dir DIR      where journals are kept (default: ./journal)
  --durability MODE      sync | async | off (default: sync)
  --shards N             matching threads (default: 1)
  --symbols N            symbols 0..N-1 (default: 16)
  --accounts N           accounts 0..N-1 (default: 1024)
  --min-price CENTS      (default: 1)
  --max-price CENTS      (default: 100000)
  --max-orders N         open orders per symbol (default: 65536)
  --max-order-qty N      risk: largest single order (default: 1000000)
  --max-position N       risk: per account and symbol (default: 100000000)
  --price-band-bps N     risk: distance from the last trade, 0 = off (default: 0)
  --md-interface IP      (default: 127.0.0.1)
  --md-group IP          (default: 239.1.1.1)
  --md-port N            shard i sends to port N+i (default: 9100)
  --md-recovery-port N   retransmits and snapshots (default: 9200)
  --first-core N         pin shards to N, N+1, ... and the publisher after them
  --spin                 never sleep: lowest latency, one full core per thread
)";

std::atomic<bool> g_stop{false};

}  // namespace

int main(int argc, char** argv) try {
    Args args(argc, argv, kUsage);
    const std::string instance = "/" + args.str("instance", "exsim");
    const std::string dir = args.str("journal-dir", "journal");
    const std::string mode = args.str("durability", "sync");
    CoreConfig cfg;
    cfg.num_shards = static_cast<uint32_t>(args.num("shards", 1, 1, kMaxShards));
    cfg.num_symbols = static_cast<uint32_t>(args.num("symbols", 16, 1, 4096));
    cfg.max_accounts = static_cast<uint32_t>(args.num("accounts", 1024, 1, 1 << 20));
    cfg.book.min_price = args.num("min-price", 1, 1, 1'000'000'000) * (kPriceScale / 100);
    cfg.book.max_price = args.num("max-price", 100'000, 1, 1'000'000'000) * (kPriceScale / 100);
    cfg.book.max_orders =
        static_cast<uint32_t>(args.num("max-orders", 65'536, 1, OrderBook::kSlotMask));
    cfg.risk.max_order_quantity =
        static_cast<uint32_t>(args.num("max-order-qty", 1'000'000, 1, UINT32_MAX));
    cfg.risk.max_position = args.num("max-position", 100'000'000, 1, INT64_MAX / 4);
    cfg.risk.price_band_bps = static_cast<uint32_t>(args.num("price-band-bps", 0, 0, 10'000));
    PublisherConfig pub;
    pub.interface_ip = args.str("md-interface", pub.interface_ip);
    pub.group = args.str("md-group", pub.group);
    pub.multicast_port = static_cast<uint16_t>(args.num("md-port", 9100, 1, 65'000));
    pub.recovery_port = static_cast<uint16_t>(args.num("md-recovery-port", 9200, 1, 65'535));
    const int first_core = static_cast<int>(args.num("first-core", -1, 0, 1023));
    const bool spin = args.flag("spin");
    args.done();
    pub.spin = spin;
    pub.core = first_core < 0 ? -1 : first_core + static_cast<int>(cfg.num_shards);

    Durability durability;
    if (mode == "sync")
        durability = Durability::Sync;
    else if (mode == "async")
        durability = Durability::Async;
    else if (mode == "off")
        durability = Durability::Off;
    else
        throw std::invalid_argument("--durability must be sync, async or off");

    // Every thread inherits this mask. main() then waits for the signal with
    // sigwait, so no code runs inside a signal handler.
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    if (durability != Durability::Off) ::mkdir(dir.c_str(), 0700);

    std::vector<std::unique_ptr<Shard>> shards;
    std::vector<std::unique_ptr<MdQueue>> queues;
    std::vector<std::string> sessions;
    std::vector<MdQueue*> queue_ptrs;
    for (uint32_t i = 0; i < cfg.num_shards; ++i) {
        cfg.shard = i;
        shards.push_back(std::make_unique<Shard>(
            cfg, dir + "/shard-" + std::to_string(i) + ".journal", durability));
        queues.push_back(std::make_unique<MdQueue>());
        queue_ptrs.push_back(queues.back().get());
        sessions.push_back(session_name(shards.back()->journal().created_ns(), i));
    }

    std::atomic<bool> stop_publisher{false};
    Publisher publisher(pub, sessions, queue_ptrs);
    std::thread publisher_thread([&] { publisher.run(stop_publisher); });

    const uint64_t recovery_start = mono_ns();
    {
        std::vector<std::thread> t;
        for (uint32_t i = 0; i < cfg.num_shards; ++i)
            t.emplace_back([&, i] { shards[i]->recover(*queues[i]); });
        for (auto& x : t) x.join();
    }
    for (const auto& s : shards)
        std::printf("shard %u: recovered %" PRIu64 " commands, dropped %" PRIu64
                    " torn records, state %016" PRIx64 "\n",
                    s->core().config().shard, s->stats().recovered, s->journal().torn_records(),
                    s->core().digest());
    std::printf("recovery took %.1f ms\n", static_cast<double>(mono_ns() - recovery_start) / 1e6);

    // Only now can the gateway reach us.
    ChannelMap channel = ChannelMap::create(instance, shards[0]->journal().created_ns(),
                                            cfg.num_shards, cfg.max_accounts);
    std::vector<std::thread> threads;
    for (uint32_t i = 0; i < cfg.num_shards; ++i)
        threads.emplace_back([&, i] {
            try {
                shards[i]->run(channel.shard(i), channel.header(), *queues[i], g_stop,
                               first_core < 0 ? -1 : first_core + static_cast<int>(i), spin);
            } catch (const std::exception& e) {
                // A journal that cannot be written: stop at once, and accept nothing more.
                std::fprintf(stderr, "shard %u: %s\n", i, e.what());
                std::_Exit(1);
            }
        });
    std::printf("ready: %u shards, %u symbols, durability %s\n", cfg.num_shards, cfg.num_symbols,
                mode.c_str());
    std::fflush(stdout);

    int sig = 0;
    sigwait(&signals, &sig);
    g_stop.store(true, std::memory_order_release);
    for (auto& t : threads) t.join();
    stop_publisher.store(true, std::memory_order_release);
    publisher_thread.join();

    for (const auto& s : shards) {
        const auto& st = s->stats();
        std::printf("shard %u: %" PRIu64 " commands in %" PRIu64 " batches, %" PRIu64
                    " undelivered reports, state %016" PRIx64 "\n",
                    s->core().config().shard, st.commands, st.batches, st.undelivered_reports,
                    s->core().digest());
        for (uint32_t sym = 0; sym < cfg.num_symbols; ++sym)
            if (const OrderBook* b = s->core().book(sym); b && b->serial() > 0)
                std::printf("book shard=%u next=%" PRIu64 " symbol=%u orders=%u digest=%016" PRIx64
                            "\n",
                            s->core().config().shard, st.market_data + 1, sym, b->open_orders(),
                            b->digest());
    }
    return 0;
} catch (const std::exception& e) {
    std::fprintf(stderr, "matching_engine: %s\n", e.what());
    return 1;
}
