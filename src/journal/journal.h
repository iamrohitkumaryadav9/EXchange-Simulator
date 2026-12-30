#pragma once
// The journal: the ordered list of commands that one shard has accepted.
//
// The rule: a command is accepted when append() returns, and no report about it
// leaves the engine before that. So every order that a client was told about is
// still there after a crash.
//
// File: one 4096-byte header, then 64-byte Command records. Record i has seq i+1
// and a CRC. After a crash the last batch may be only partly on disk. open()
// keeps everything up to the first bad record and cuts off the rest. That is safe
// because nobody was told about that batch: append() had not returned.
//
// A bad record with good ones more than one batch behind it is not a torn write.
// It is damage, so open() refuses to continue instead of dropping real orders.

#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>

#include "common/types.h"

namespace exchange {

enum class Durability {
    Sync,   // fdatasync on every batch. Survives a power cut.
    Async,  // write only. Survives a process crash, but not a power cut.
    Off,    // no journal. For benchmarks.
};

struct JournalError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

class Journal {
public:
    // The most commands in one append(). Recovery depends on this limit.
    static constexpr size_t kMaxBatch = 256;

    // Opens or creates the file. `fingerprint` identifies the rules in use, and a
    // journal written under different rules is refused.
    Journal(const std::string& path, uint64_t fingerprint, Durability durability);
    ~Journal();
    Journal(const Journal&) = delete;
    Journal& operator=(const Journal&) = delete;

    // Calls fn(const Command&) for each recovered command, oldest first.
    template <typename Fn>
    void replay(Fn&& fn) const {
        Command buf[kMaxBatch];
        for (uint64_t i = 0; i < records_;) {
            const size_t n = read(i, buf);
            for (size_t k = 0; k < n && i < records_; ++k, ++i) fn(buf[k]);
        }
    }

    // Numbers, checksums, writes and (with Sync) flushes the batch. Throws
    // JournalError if the disk fails. The caller must then stop: after a failed
    // fdatasync, nobody knows what is on disk.
    void append(std::span<Command> batch);

    [[nodiscard]] uint64_t records() const noexcept { return records_; }
    // Records that open() threw away because their batch was incomplete.
    [[nodiscard]] uint64_t torn_records() const noexcept { return torn_; }
    // When the journal was created. Names the trading session.
    [[nodiscard]] uint64_t created_ns() const noexcept { return created_ns_; }

private:
    size_t read(uint64_t first, std::span<Command> out) const;
    void create(const std::string& path, uint64_t fingerprint);
    void load_header(uint64_t fingerprint);
    void recover();
    void reserve(uint64_t records);

    int fd_ = -1;
    Durability durability_;
    uint64_t records_ = 0;
    uint64_t reserved_ = 0;
    uint64_t torn_ = 0;
    uint64_t created_ns_ = 0;
};

}  // namespace exchange
