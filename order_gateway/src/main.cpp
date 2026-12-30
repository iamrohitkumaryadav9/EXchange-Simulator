// ============================================================================
//  main.cpp — Order Gateway entry point
// ============================================================================

#include "gateway.h"
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <memory>

static std::unique_ptr<exchange::Gateway> g_gateway;

static void signal_handler(int sig) {
    std::printf("\n[GATEWAY] Caught signal %d, shutting down...\n", sig);
    if (g_gateway) g_gateway->stop();
}

int main(int argc, char* argv[]) {
    uint16_t port = 9001;

    if (argc > 1) port = static_cast<uint16_t>(std::atoi(argv[1]));

    std::signal(SIGINT,  signal_handler);
    std::signal(SIGTERM, signal_handler);

    g_gateway = std::make_unique<exchange::Gateway>();
    g_gateway->run(port);

    return 0;
}
