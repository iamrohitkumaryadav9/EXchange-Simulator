#include "ipc/channel.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <new>
#include <system_error>

namespace exchange {

namespace {

// Includes the size of a channel, so two different builds never share a segment.
constexpr uint64_t kMagic = 0x4558'5349'4D00'0000ULL + sizeof(ShardChannel);

size_t segment_bytes(uint32_t shards) {
    return sizeof(ChannelHeader) + size_t{shards} * sizeof(ShardChannel);
}

struct Fd {
    int fd;
    ~Fd() {
        if (fd >= 0) ::close(fd);
    }
};

[[noreturn]] void fail(const char* what) {
    throw std::system_error(errno, std::generic_category(), what);
}

}  // namespace

ChannelMap::~ChannelMap() {
    if (base_) ::munmap(base_, bytes_);
}

ChannelMap ChannelMap::attach(const std::string& name) {
    const Fd f{::shm_open(name.c_str(), O_RDWR | O_CLOEXEC, 0600)};
    if (f.fd < 0) return {};
    struct stat st {};
    if (::fstat(f.fd, &st) != 0 || static_cast<size_t>(st.st_size) < sizeof(ChannelHeader))
        return {};
    const auto bytes = static_cast<size_t>(st.st_size);
    void* p = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, f.fd, 0);
    if (p == MAP_FAILED) return {};
    ChannelMap m(p, bytes);
    const ChannelHeader& h = m.header();
    if (h.magic.load(std::memory_order_acquire) != kMagic || h.num_shards == 0 ||
        h.num_shards > kMaxShards || segment_bytes(h.num_shards) != bytes)
        return {};
    return m;
}

ChannelMap ChannelMap::create(const std::string& name, uint64_t instance, uint32_t num_shards,
                              uint32_t max_accounts) {
    if (ChannelMap old = attach(name); old) {
        const ChannelHeader& h = old.header();
        if (h.instance == instance && h.num_shards == num_shards && h.max_accounts == max_accounts)
            return old;
    }
    ::shm_unlink(name.c_str());
    const Fd f{::shm_open(name.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600)};
    if (f.fd < 0) fail("shm_open");
    const size_t bytes = segment_bytes(num_shards);
    if (::ftruncate(f.fd, static_cast<off_t>(bytes)) != 0) fail("ftruncate");
    void* p = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, f.fd, 0);
    if (p == MAP_FAILED) fail("mmap");
    ChannelMap m(p, bytes);
    auto* h = new (p) ChannelHeader;
    h->instance = instance;
    h->num_shards = num_shards;
    h->max_accounts = max_accounts;
    for (uint32_t i = 0; i < num_shards; ++i) new (&m.shard(i)) ShardChannel;
    h->magic.store(kMagic, std::memory_order_release);
    return m;
}

}  // namespace exchange
