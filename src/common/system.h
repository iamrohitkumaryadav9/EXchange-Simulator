#pragma once
// Clocks, CPU helpers and command line parsing.

#include <pthread.h>
#include <sched.h>
#include <time.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>
#include <string_view>
#if defined(__x86_64__)
#include <immintrin.h>
#endif

namespace exchange {

inline uint64_t clock_ns(clockid_t id) noexcept {
    timespec ts;
    ::clock_gettime(id, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000 + static_cast<uint64_t>(ts.tv_nsec);
}
inline uint64_t mono_ns() noexcept {
    return clock_ns(CLOCK_MONOTONIC);
}
inline uint64_t wall_ns() noexcept {
    return clock_ns(CLOCK_REALTIME);
}

inline void cpu_relax() noexcept {
#if defined(__x86_64__)
    _mm_pause();
#elif defined(__aarch64__)
    __asm__ __volatile__("yield");
#endif
}

// What a polling loop does when it finds no work. With spin it never gives up
// the CPU: lowest latency, one full core per thread. Without spin it backs off
// to 50 us sleeps, which suits a laptop or CI.
class Idle {
public:
    explicit Idle(bool spin) : spin_(spin) {}
    void reset() noexcept { n_ = 0; }
    void wait() noexcept {
        if (spin_ || n_ < 1000) {
            ++n_;
            cpu_relax();
        } else if (n_ < 1100) {
            ++n_;
            ::sched_yield();
        } else {
            const timespec ts{0, 50'000};
            ::nanosleep(&ts, nullptr);
        }
    }

private:
    bool spin_;
    int n_ = 0;
};

// Pins this thread to a core. core < 0 means "do not pin".
inline void pin_thread(int core, const char* name) {
    ::pthread_setname_np(::pthread_self(), name);
    if (core < 0) return;
    cpu_set_t set;
    CPU_ZERO(&set);
    if (core < CPU_SETSIZE) CPU_SET(core, &set);
    if (core >= CPU_SETSIZE || ::pthread_setaffinity_np(::pthread_self(), sizeof set, &set) != 0) {
        std::fprintf(stderr, "cannot pin %s to core %d\n", name, core);
        std::exit(2);
    }
}

// --name value, or --name alone for a switch. Unknown names are an error, so a
// typing mistake is never ignored.
class Args {
public:
    Args(int argc, char** argv, std::string_view usage) : usage_(usage) {
        for (int i = 1; i < argc; ++i) {
            std::string a = argv[i];
            if (a.rfind("--", 0) != 0) fail("unexpected argument " + a);
            const bool has_value =
                i + 1 < argc && std::string_view(argv[i + 1]).rfind("--", 0) != 0;
            values_[a.substr(2)] = has_value ? argv[++i] : "";
        }
        if (values_.contains("help")) {
            std::printf("%s", usage_.c_str());
            std::exit(0);
        }
    }
    std::string str(const std::string& name, std::string fallback) {
        const auto it = values_.find(name);
        if (it == values_.end()) return fallback;
        std::string v = it->second;
        values_.erase(it);
        return v;
    }
    int64_t num(const std::string& name, int64_t fallback, int64_t min, int64_t max) {
        const std::string v = str(name, "\x01");
        if (v == "\x01") return fallback;
        char* end = nullptr;
        const long long n = std::strtoll(v.c_str(), &end, 10);
        if (v.empty() || *end != '\0' || n < min || n > max)
            fail("--" + name + " must be a number from " + std::to_string(min) + " to " +
                 std::to_string(max));
        return n;
    }
    bool flag(const std::string& name) { return values_.erase(name) > 0; }
    void done() {
        if (!values_.empty()) fail("unknown option --" + values_.begin()->first);
    }

private:
    [[noreturn]] void fail(const std::string& why) {
        std::fprintf(stderr, "%s\n\n%s", why.c_str(), usage_.c_str());
        std::exit(2);
    }
    std::string usage_;
    std::map<std::string, std::string> values_;
};

}  // namespace exchange
