// ============================================================================
//  main.cpp — Market Data Publisher entry point
// ============================================================================

#include "publisher.h"
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <memory>

static std::unique_ptr<exchange::Publisher> g_publisher;

static void signal_handler(int sig) {
    std::printf("\n[MDP] Caught signal %d, shutting down...\n", sig);
    if (g_publisher) g_publisher->stop();
}

int main(int argc, char* argv[]) {
    const char* mcast_group = "239.1.1.1";
    uint16_t    mcast_port  = 9002;

    if (argc > 1) mcast_group = argv[1];
    if (argc > 2) mcast_port  = static_cast<uint16_t>(std::atoi(argv[2]));

    std::signal(SIGINT,  signal_handler);
    std::signal(SIGTERM, signal_handler);

    g_publisher = std::make_unique<exchange::Publisher>();
    g_publisher->run(mcast_group, mcast_port);

    return 0;
}
