// ============================================================================
//  main.cpp — Trader Client Simulator entry point
// ============================================================================

#include "client.h"
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <memory>

static std::unique_ptr<exchange::TraderClient> g_client;

static void signal_handler(int sig) {
    std::printf("\n[CLIENT] Caught signal %d, shutting down...\n", sig);
    if (g_client) g_client->stop();
}

int main(int argc, char* argv[]) {
    uint32_t    client_id    = 1;
    const char* gateway_host = "127.0.0.1";
    uint16_t    gateway_port = 9001;
    uint32_t    num_orders   = 1000;
    uint32_t    symbol_id    = 1;

    if (argc > 1) client_id    = static_cast<uint32_t>(std::atoi(argv[1]));
    if (argc > 2) gateway_host = argv[2];
    if (argc > 3) gateway_port = static_cast<uint16_t>(std::atoi(argv[3]));
    if (argc > 4) num_orders   = static_cast<uint32_t>(std::atoi(argv[4]));
    if (argc > 5) symbol_id    = static_cast<uint32_t>(std::atoi(argv[5]));

    std::signal(SIGINT,  signal_handler);
    std::signal(SIGTERM, signal_handler);

    g_client = std::make_unique<exchange::TraderClient>(
        client_id, gateway_host, gateway_port);
    g_client->run(num_orders, symbol_id);

    return 0;
}
