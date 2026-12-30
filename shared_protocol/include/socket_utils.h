#pragma once
// ============================================================================
//  socket_utils.h — Non-blocking socket helpers for exchange components
// ============================================================================

#include <cstdint>
#include <cstring>
#include <string>
#include <stdexcept>

#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>

namespace exchange {

// ─── Set socket to non-blocking mode ────────────────────────────────────────
inline void set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) throw std::runtime_error("fcntl F_GETFL failed");
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
        throw std::runtime_error("fcntl F_SETFL O_NONBLOCK failed");
}

// ─── Disable Nagle's algorithm (TCP_NODELAY) ────────────────────────────────
inline void set_tcp_nodelay(int fd) {
    int flag = 1;
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag)) < 0)
        throw std::runtime_error("setsockopt TCP_NODELAY failed");
}

// ─── Allow address reuse ────────────────────────────────────────────────────
inline void set_reuse_addr(int fd) {
    int flag = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &flag, sizeof(flag)) < 0)
        throw std::runtime_error("setsockopt SO_REUSEADDR failed");
}

// ─── Create a TCP listener socket ───────────────────────────────────────────
[[nodiscard]] inline int create_tcp_listener(uint16_t port, int backlog = 128) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket() failed");

    set_reuse_addr(fd);
    set_nonblocking(fd);

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port);

    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
        throw std::runtime_error("bind() failed on port " + std::to_string(port));
    if (listen(fd, backlog) < 0)
        throw std::runtime_error("listen() failed");

    return fd;
}

// ─── Create a TCP client connection ─────────────────────────────────────────
[[nodiscard]] inline int create_tcp_connection(const char* host, uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket() failed");

    set_tcp_nodelay(fd);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) <= 0)
        throw std::runtime_error("inet_pton() failed for " + std::string(host));

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
        throw std::runtime_error("connect() failed to " + std::string(host)
                                 + ":" + std::to_string(port));
    return fd;
}

// ─── Create a UNIX domain socket pair (for gateway ↔ engine IPC) ────────────
[[nodiscard]] inline int create_unix_listener(const char* path, int backlog = 4) {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket(AF_UNIX) failed");

    unlink(path);  // Remove stale socket file

    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    std::strncpy(addr.sun_path, path, sizeof(addr.sun_path) - 1);

    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
        throw std::runtime_error("bind(UNIX) failed on " + std::string(path));
    if (listen(fd, backlog) < 0)
        throw std::runtime_error("listen(UNIX) failed");

    set_nonblocking(fd);

    // Provide 16MB IPC buffers for extreme micro-burst benchmarking
    int buf_size = 16 * 1024 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buf_size, sizeof(buf_size));
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buf_size, sizeof(buf_size));

    return fd;
}

[[nodiscard]] inline int connect_unix(const char* path) {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket(AF_UNIX) failed");

    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    std::strncpy(addr.sun_path, path, sizeof(addr.sun_path) - 1);

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
        throw std::runtime_error("connect(UNIX) failed to " + std::string(path));

    set_nonblocking(fd);

    // Provide 16MB IPC buffers for extreme micro-burst benchmarking
    int buf_size = 16 * 1024 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buf_size, sizeof(buf_size));
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buf_size, sizeof(buf_size));

    return fd;
}

// ─── Create a UDP multicast sender ──────────────────────────────────────────
[[nodiscard]] inline int create_multicast_sender(uint8_t ttl = 1) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) throw std::runtime_error("socket(DGRAM) failed");

    if (setsockopt(fd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl)) < 0)
        throw std::runtime_error("setsockopt IP_MULTICAST_TTL failed");

    return fd;
}

// ─── Create a UDP multicast receiver ────────────────────────────────────────
[[nodiscard]] inline int create_multicast_receiver(
        const char* group_ip, uint16_t port)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) throw std::runtime_error("socket(DGRAM) failed");

    set_reuse_addr(fd);

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port);

    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
        throw std::runtime_error("bind(multicast) failed");

    ip_mreq mreq{};
    inet_pton(AF_INET, group_ip, &mreq.imr_multiaddr);
    mreq.imr_interface.s_addr = INADDR_ANY;

    if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0)
        throw std::runtime_error("setsockopt IP_ADD_MEMBERSHIP failed");

    return fd;
}

} // namespace exchange
