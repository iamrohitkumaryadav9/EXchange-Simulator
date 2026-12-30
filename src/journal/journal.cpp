#include "journal/journal.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstring>

#include "common/crc32c.h"
#include "common/system.h"

namespace exchange {

namespace {

constexpr uint64_t kMagic = 0x3230'4A4D'4953'5845ULL;  // "EXSIMJ02"
constexpr off_t kHeaderBytes = 4096;
constexpr char kZeros[sizeof(Command)] = {};
constexpr uint64_t kReserveRecords = 1 << 18;  // the file grows 16 MB at a time

struct Header {
    uint64_t magic;
    uint64_t fingerprint;
    uint64_t created_ns;
    uint32_t reserved;
    uint32_t crc;
};

off_t offset_of(uint64_t record) {
    return kHeaderBytes + static_cast<off_t>(record * sizeof(Command));
}

[[noreturn]] void fail(const std::string& what) {
    throw JournalError("journal: " + what + ": " + std::strerror(errno));
}

void write_all(int fd, const void* data, size_t n, off_t at) {
    const char* p = static_cast<const char*>(data);
    while (n > 0) {
        const ssize_t w = ::pwrite(fd, p, n, at);
        if (w < 0) {
            if (errno == EINTR) continue;
            fail("write");
        }
        p += w;
        at += w;
        n -= static_cast<size_t>(w);
    }
}

bool good(const Command& c, uint64_t seq) {
    return c.seq == seq && c.crc == crc32c(&c, offsetof(Command, crc));
}

}  // namespace

Journal::Journal(const std::string& path, uint64_t fingerprint, Durability durability)
    : durability_(durability) {
    if (durability == Durability::Off) {
        created_ns_ = wall_ns();
        return;
    }
    try {
        fd_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
        if (fd_ < 0) {
            if (errno != ENOENT) fail("open " + path);
            create(path, fingerprint);
        }
        // Two engines on one journal would destroy it.
        if (::flock(fd_, LOCK_EX | LOCK_NB) != 0) fail(path + " is in use");
        load_header(fingerprint);
        recover();
    } catch (...) {
        if (fd_ >= 0) ::close(fd_);
        throw;
    }
}

Journal::~Journal() {
    if (fd_ < 0) return;
    ::fdatasync(fd_);
    ::close(fd_);
}

// Written to a temporary name and then renamed, so a journal with a half-written
// header never exists.
void Journal::create(const std::string& path, uint64_t fingerprint) {
    const std::string tmp = path + ".new";
    fd_ = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd_ < 0) fail("create " + tmp);
    alignas(8) char page[kHeaderBytes] = {};
    Header h{kMagic, fingerprint, wall_ns(), 0, 0};
    h.crc = crc32c(&h, offsetof(Header, crc));
    std::memcpy(page, &h, sizeof h);
    write_all(fd_, page, sizeof page, 0);
    if (::fsync(fd_) != 0) fail("fsync");
    if (::rename(tmp.c_str(), path.c_str()) != 0) fail("rename");
    const size_t slash = path.rfind('/');
    const std::string dir = slash == std::string::npos ? "." : path.substr(0, slash + 1);
    const int d = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (d < 0 || ::fsync(d) != 0) fail("fsync " + dir);
    ::close(d);
}

void Journal::load_header(uint64_t fingerprint) {
    Header h{};
    if (::pread(fd_, &h, sizeof h, 0) != static_cast<ssize_t>(sizeof h) || h.magic != kMagic ||
        h.crc != crc32c(&h, offsetof(Header, crc)))
        throw JournalError("journal: bad header");
    if (h.fingerprint != fingerprint)
        throw JournalError("journal: it was written with different settings");
    created_ns_ = h.created_ns;
}

size_t Journal::read(uint64_t first, std::span<Command> out) const {
    ssize_t n;
    do n = ::pread(fd_, out.data(), out.size_bytes(), offset_of(first));
    while (n < 0 && errno == EINTR);
    if (n < 0) fail("read");
    return static_cast<size_t>(n) / sizeof(Command);
}

void Journal::recover() {
    Command buf[kMaxBatch];
    uint64_t i = 0;
    bool bad = false;
    while (!bad) {
        const size_t n = read(i, buf);
        if (n == 0) break;
        for (size_t k = 0; k < n && !bad; ++k) {
            if (good(buf[k], i + 1))
                ++i;
            else
                bad = true;
        }
    }
    records_ = i;

    // Look behind the first bad record. One batch may be incomplete. More is damage.
    for (uint64_t j = records_;;) {
        const size_t n = read(j, buf);
        if (n == 0) break;
        for (size_t k = 0; k < n; ++k, ++j) {
            const Command& c = buf[k];
            if (std::memcmp(&c, kZeros, sizeof c) == 0) continue;  // never written
            if (good(c, j + 1) && j >= records_ + kMaxBatch)
                throw JournalError("journal: record " + std::to_string(records_ + 1) +
                                   " is damaged, but later records are fine");
            ++torn_;
        }
    }

    // Remove what is left of the torn batch. Otherwise an old record could look
    // valid again once new ones are written in front of it.
    if (::ftruncate(fd_, offset_of(records_)) != 0) fail("truncate");
    if (::fsync(fd_) != 0) fail("fsync");
    reserved_ = records_;
}

// Extending the file in large steps means that most fdatasync calls do not have
// to update the file size.
void Journal::reserve(uint64_t records) {
    if (records <= reserved_) return;
    const uint64_t target = std::max(records, reserved_ + kReserveRecords);
    const int e = ::posix_fallocate(fd_, offset_of(reserved_),
                                    static_cast<off_t>((target - reserved_) * sizeof(Command)));
    if (e != 0) {
        errno = e;
        fail("allocate");
    }
    if (::fsync(fd_) != 0) fail("fsync");
    reserved_ = target;
}

void Journal::append(std::span<Command> batch) {
    if (batch.size() > kMaxBatch) throw std::invalid_argument("journal: batch is too large");
    for (size_t i = 0; i < batch.size(); ++i) {
        batch[i].seq = records_ + i + 1;
        batch[i].crc = crc32c(&batch[i], offsetof(Command, crc));
    }
    if (durability_ != Durability::Off && !batch.empty()) {
        reserve(records_ + batch.size());
        write_all(fd_, batch.data(), batch.size_bytes(), offset_of(records_));
        if (durability_ == Durability::Sync && ::fdatasync(fd_) != 0) fail("fdatasync");
    }
    records_ += batch.size();
}

}  // namespace exchange
