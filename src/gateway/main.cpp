#include <signal.h>

#include <cinttypes>
#include <cstdio>
#include <exception>

#include "gateway/gateway.h"

using namespace exchange;

namespace {
constexpr const char* kUsage = R"(order_gateway [options]
  --instance NAME     the engine's shared memory name (default: exsim)
  --listen IP         (default: 127.0.0.1)
  --port N            (default: 9001)
  --rate-limit N      new orders and modifies per second and client, 0 = off
                      (default: 50000)
  --core N            pin to this core
  --spin              never sleep
)";
std::atomic<bool> g_stop{false};
}  // namespace

int main(int argc, char** argv) try {
    Args args(argc, argv, kUsage);
    GatewayConfig cfg;
    cfg.instance = "/" + args.str("instance", "exsim");
    cfg.listen_ip = args.str("listen", cfg.listen_ip);
    cfg.port = static_cast<uint16_t>(args.num("port", cfg.port, 1, 65'535));
    cfg.orders_per_second =
        static_cast<uint32_t>(args.num("rate-limit", cfg.orders_per_second, 0, 1'000'000'000));
    cfg.core = static_cast<int>(args.num("core", -1, 0, 1023));
    cfg.spin = args.flag("spin");
    args.done();

    struct sigaction sa {};
    sa.sa_handler = [](int) { g_stop.store(true, std::memory_order_release); };
    ::sigaction(SIGINT, &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);

    Gateway gateway(cfg);
    std::printf("listening on %s:%u\n", cfg.listen_ip.c_str(), cfg.port);
    std::fflush(stdout);
    gateway.run(g_stop);
    const auto& s = gateway.stats();
    std::printf(
        "commands %" PRIu64 ", rejected %" PRIu64 ", reports %" PRIu64 ", undelivered %" PRIu64
        ", slow clients %" PRIu64 ", protocol errors %" PRIu64 "\n",
        s.commands, s.rejected, s.reports, s.undelivered, s.slow_clients, s.protocol_errors);
    return 0;
} catch (const std::exception& e) {
    std::fprintf(stderr, "order_gateway: %s\n", e.what());
    return 1;
}
