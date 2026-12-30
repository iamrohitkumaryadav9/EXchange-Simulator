#pragma once
// Small socket helpers. All of them throw std::system_error on failure.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

namespace exchange::net {

class Socket {
public:
    Socket() = default;
    explicit Socket(int fd) : fd_(fd) {}
    ~Socket() { reset(); }
    Socket(Socket&& o) noexcept : fd_(std::exchange(o.fd_, -1)) {}
    Socket& operator=(Socket&& o) noexcept {
        if (this != &o) {
            reset();
            fd_ = std::exchange(o.fd_, -1);
        }
        return *this;
    }
    void reset() noexcept {
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
    }
    [[nodiscard]] int fd() const noexcept { return fd_; }

private:
    int fd_ = -1;
};

inline void check(bool ok, const char* what) {
    if (!ok) throw std::system_error(errno, std::generic_category(), what);
}

inline sockaddr_in address(const std::string& ip, uint16_t port) {
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (::inet_pton(AF_INET, ip.c_str(), &a.sin_addr) != 1)
        throw std::invalid_argument("not an IPv4 address: " + ip);
    return a;
}

inline void set_option(const Socket& s, int level, int name, int value) {
    check(::setsockopt(s.fd(), level, name, &value, sizeof value) == 0, "setsockopt");
}
inline void set_nonblocking(const Socket& s) {
    check(::fcntl(s.fd(), F_SETFL, ::fcntl(s.fd(), F_GETFL) | O_NONBLOCK) == 0, "fcntl");
}

inline Socket tcp_listen(const std::string& ip, uint16_t port) {
    Socket s(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0));
    check(s.fd() >= 0, "socket");
    set_option(s, SOL_SOCKET, SO_REUSEADDR, 1);
    const sockaddr_in a = address(ip, port);
    check(::bind(s.fd(), reinterpret_cast<const sockaddr*>(&a), sizeof a) == 0, "bind");
    check(::listen(s.fd(), 128) == 0, "listen");
    return s;
}

// Blocking connect. The socket stays blocking.
inline Socket tcp_connect(const std::string& ip, uint16_t port) {
    Socket s(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    check(s.fd() >= 0, "socket");
    const sockaddr_in a = address(ip, port);
    check(::connect(s.fd(), reinterpret_cast<const sockaddr*>(&a), sizeof a) == 0, "connect");
    set_option(s, IPPROTO_TCP, TCP_NODELAY, 1);
    return s;
}

inline Socket udp_bound(const std::string& ip, uint16_t port, bool share = false) {
    Socket s(::socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0));
    check(s.fd() >= 0, "socket");
    if (share) set_option(s, SOL_SOCKET, SO_REUSEADDR, 1);
    const sockaddr_in a = address(ip, port);
    check(::bind(s.fd(), reinterpret_cast<const sockaddr*>(&a), sizeof a) == 0, "bind");
    return s;
}

inline void multicast_from(const Socket& s, const std::string& interface_ip) {
    const in_addr i = address(interface_ip, 0).sin_addr;
    check(::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_IF, &i, sizeof i) == 0, "IP_MULTICAST_IF");
    set_option(s, IPPROTO_IP, IP_MULTICAST_TTL, 1);
}

inline Socket multicast_join(const std::string& group, uint16_t port,
                             const std::string& interface_ip) {
    Socket s = udp_bound(group, port, true);
    ip_mreq m{};
    m.imr_multiaddr = address(group, 0).sin_addr;
    m.imr_interface = address(interface_ip, 0).sin_addr;
    check(::setsockopt(s.fd(), IPPROTO_IP, IP_ADD_MEMBERSHIP, &m, sizeof m) == 0,
          "IP_ADD_MEMBERSHIP");
    const int want = 8 << 20;  // the kernel may allow less, and gaps can be repaired
    ::setsockopt(s.fd(), SOL_SOCKET, SO_RCVBUF, &want, sizeof want);
    return s;
}

}  // namespace exchange::net
