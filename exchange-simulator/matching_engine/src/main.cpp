// ============================================================================
//  main.cpp — Matching Engine entry point
// ============================================================================

#include "matching_engine.h"
#include <cstdio>
#include <csignal>
#include <memory>

static std::unique_ptr<exchange::MatchingEngine> g_engine;

static void signal_handler(int sig) {
    std::printf("\n[ENGINE] Caught signal %d, shutting down...\n", sig);
    if (g_engine) g_engine->stop();
}

int main(int argc, char* argv[]) {
    const char* socket_path = "/tmp/exchange_engine.sock";
    if (argc > 1) socket_path = argv[1];

    std::signal(SIGINT,  signal_handler);
    std::signal(SIGTERM, signal_handler);

    g_engine = std::make_unique<exchange::MatchingEngine>();
    g_engine->run(socket_path);

    return 0;
}
