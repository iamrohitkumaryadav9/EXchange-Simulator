#pragma once
// ============================================================================
//  journal.h — Write-Ahead Journal for Deterministic Replay
// ============================================================================
//
//  Every incoming order is appended to a memory-mapped journal file before
//  entering the matching engine. This provides:
//
//    1. Crash recovery — replay journal to reconstruct order book state
//    2. Audit trail    — immutable record of all events
//    3. Deterministic replay — reproduce identical matching results
//
//  Design constraints:
//    • Fixed-size entries (128B = 2 cache lines) for O(1) append
//    • Sequential append only (no random writes)
//    • mmap()-backed for zero-syscall writes on hot path
//    • msync(MS_ASYNC) for durability without blocking
//    • Pre-allocated file in 256MB chunks to avoid fallocate() on hot path
//
//  Architecture:
//    Gateway → JournalWriter::append() → forward_to_shard() → SPSC → Shard
//
//  Replay:
//    JournalReader → ReplayEngine → SPSC queues → Shard[0..N-1]
//
// ============================================================================

#include <cstdint>
#include <cstring>
#include <string>
#include <type_traits>
#include <messages.h>
#include <shard_config.h>

// Linux mmap
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

namespace exchange {

// ============================================================================
//  Journal Constants
// ============================================================================

// File grows in 256MB chunks to avoid fallocate() during hot path
inline constexpr size_t JOURNAL_CHUNK_SIZE = 256UL * 1024 * 1024;

// Maximum entries per chunk
inline constexpr size_t JOURNAL_MAX_ENTRIES_PER_CHUNK =
    (JOURNAL_CHUNK_SIZE - 4096) / 128;  // minus header page

// Magic number for journal file identification
inline constexpr uint64_t JOURNAL_MAGIC = 0x4558'4A52'4E4C'3031ULL; // "EXJRNL01"

inline constexpr uint64_t JOURNAL_VERSION = 1;

// ============================================================================
//  JournalEntry — 128 bytes (2 cache lines), cache-aligned
// ============================================================================
//
//  Wire layout:
//  ┌──────────┬──────────────┬──────────┬──────────┬──────────┬───────────┐
//  │ seq_num  │ timestamp_ns │ msg_type │ msg_len  │ shard_id │ payload   │
//  │ 8 bytes  │ 8 bytes      │ 2 bytes  │ 2 bytes  │ 4 bytes  │ 104 bytes │
//  └──────────┴──────────────┴──────────┴──────────┴──────────┴───────────┘
//
#pragma pack(push, 1)
struct alignas(128) JournalEntry {
    uint64_t seq_num;        //  0: [8]  monotonic sequence number
    uint64_t timestamp_ns;   //  8: [8]  CLOCK_MONOTONIC nanoseconds
    uint16_t msg_type;       // 16: [2]  MsgType enum
    uint16_t msg_len;        // 18: [2]  payload length
    uint32_t shard_id;       // 20: [4]  target shard for replay routing
    uint8_t  payload[104];   // 24: [104] fits any message (max=64B ExecReport)
};
#pragma pack(pop)
static_assert(sizeof(JournalEntry) == 128, "JournalEntry must be 128 bytes");
static_assert(std::is_trivially_copyable_v<JournalEntry>);

// ============================================================================
//  JournalFileHeader — First 4096 bytes (1 page) of the journal file
// ============================================================================
//
//  Never part of the entry stream. Updated on snapshot/close.
//
struct alignas(4096) JournalFileHeader {
    uint64_t magic;            // JOURNAL_MAGIC
    uint64_t version;          // JOURNAL_VERSION
    uint64_t entry_count;      // total entries written
    uint64_t first_seq_num;    // sequence number of first entry
    uint64_t last_seq_num;     // sequence number of last entry
    uint64_t snapshot_seq_num; // last snapshot barrier seq_num
    uint64_t file_size;        // current mapped file size
    uint64_t _reserved1;
    uint8_t  _pad[4096 - 64];
};
static_assert(sizeof(JournalFileHeader) == 4096,
              "JournalFileHeader must be page-aligned");


// ============================================================================
//  JournalWriter — mmap-backed sequential append (hot path)
// ============================================================================
//
//  Usage:
//    JournalWriter journal("/var/exchange/journal.dat");
//    journal.append(MsgType::NEW_ORDER, shard_id, &order, sizeof(order));
//
class JournalWriter {
public:
    explicit JournalWriter(const std::string& path);
    ~JournalWriter();

    // Non-copyable, non-movable (owns mmap)
    JournalWriter(const JournalWriter&) = delete;
    JournalWriter& operator=(const JournalWriter&) = delete;

    // ─── Hot path: append a message to the journal ──────────────────
    //
    // Appends a fixed-size JournalEntry containing the message.
    // Cost: ~80-150ns (memcpy to mmap'd region, no syscall).
    //
    // Returns the assigned sequence number.
    //
    [[nodiscard]] uint64_t append(MsgType type, uint32_t shard_id,
                                   const void* msg, uint16_t msg_len) noexcept;

    // ─── Snapshot: record a barrier for point-in-time recovery ──────
    //
    // Writes current seq_num to header.snapshot_seq_num and calls
    // msync(MS_SYNC) on the header page only.
    //
    void snapshot() noexcept;

    // ─── Flush: async flush dirty pages to disk ─────────────────────
    //
    // Calls msync(MS_ASYNC) on the data region. Non-blocking.
    //
    void flush_async() noexcept;

    // ─── Accessors ──────────────────────────────────────────────────
    [[nodiscard]] uint64_t entry_count() const noexcept { return next_seq_; }
    [[nodiscard]] uint64_t current_seq() const noexcept { return next_seq_; }
    [[nodiscard]] const std::string& path() const noexcept { return path_; }

private:
    std::string path_;
    int         fd_        = -1;
    void*       map_base_  = nullptr;
    size_t      map_size_  = 0;
    uint64_t    next_seq_  = 0;
    size_t      write_off_ = 0;  // byte offset of next entry

    JournalFileHeader* header_ = nullptr;
    JournalEntry*      entries_ = nullptr;  // points past header

    // Grow the file and remap
    bool grow() noexcept;
};


// ============================================================================
//  JournalReader — Sequential read iterator over journal entries
// ============================================================================
//
//  Usage:
//    JournalReader reader("/var/exchange/journal.dat");
//    while (auto* entry = reader.next()) {
//        process(entry);
//    }
//
class JournalReader {
public:
    explicit JournalReader(const std::string& path);
    ~JournalReader();

    // Non-copyable
    JournalReader(const JournalReader&) = delete;
    JournalReader& operator=(const JournalReader&) = delete;

    // Read the next entry (returns nullptr at end)
    [[nodiscard]] const JournalEntry* next() noexcept;

    // Reset to beginning
    void rewind() noexcept { read_idx_ = 0; }

    // Seek to a specific sequence number
    bool seek(uint64_t seq_num) noexcept;

    // ─── Header accessors ────────────────────────────────────────────
    [[nodiscard]] uint64_t entry_count() const noexcept;
    [[nodiscard]] uint64_t snapshot_seq() const noexcept;
    [[nodiscard]] bool is_valid() const noexcept { return map_base_ != nullptr; }

private:
    std::string path_;
    int         fd_       = -1;
    void*       map_base_ = nullptr;
    size_t      map_size_ = 0;
    uint64_t    read_idx_ = 0;

    const JournalFileHeader* header_  = nullptr;
    const JournalEntry*      entries_ = nullptr;
};


// ============================================================================
//  ReplayEngine — Deterministic replay from journal to matching engine shards
// ============================================================================
//
//  Reads the journal sequentially and feeds entries into shard SPSC queues
//  in the exact same order they were originally received. This guarantees
//  identical matching results because:
//
//    1. The journal captures the gateway's total order (single-threaded)
//    2. Each shard's input is determined by shard_id in the journal entry
//    3. Each shard processes orders independently (no cross-shard data)
//
//  Usage:
//    ReplayEngine replay("/var/exchange/journal.dat", shard_ctx.shards);
//    auto stats = replay.run();
//    printf("Replayed %lu entries in %lu ns\n",
//           stats.entries_replayed, stats.duration_ns);
//

// Forward declare what we need from sharded_ipc.h
struct ShardIPCQueues;

class ReplayEngine {
public:
    ReplayEngine(const std::string& journal_path,
                 std::array<ShardIPCQueues*, NUM_SHARDS>& shards);
    ~ReplayEngine();

    // Replay all entries [start_seq, end_seq]
    uint64_t replay(uint64_t start_seq = 0,
                    uint64_t end_seq = UINT64_MAX);

    // Replay up to the last snapshot barrier
    uint64_t replay_to_snapshot();

    // Replay statistics
    struct ReplayStats {
        uint64_t entries_replayed = 0;
        uint64_t duration_ns     = 0;
        double   entries_per_sec = 0.0;
    };

    [[nodiscard]] const ReplayStats& stats() const noexcept { return stats_; }

private:
    JournalReader reader_;
    std::array<ShardIPCQueues*, NUM_SHARDS>& shards_;
    ReplayStats stats_{};

    // Feed a single journal entry into the correct shard queue
    bool feed_entry(const JournalEntry* entry) noexcept;
};

} // namespace exchange
