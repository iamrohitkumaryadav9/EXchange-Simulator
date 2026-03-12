// ============================================================================
//  journal.cpp — Write-Ahead Journal Implementation
// ============================================================================
//
//  mmap-backed sequential append journal. Key design decisions:
//
//    • File pre-allocated in 256MB chunks (avoids fallocate on hot path)
//    • Entries are memcpy'd into mmap region (no syscall, ~80-150ns)
//    • msync(MS_ASYNC) batched for background durability
//    • Header page (4KB) updated on snapshot/close only
//    • JournalReader mmap's the file read-only for replay
//
// ============================================================================

#include <journal.h>
#include <timestamp.h>
#include <sharded_ipc.h>

#include <cstdio>
#include <cstring>
#include <cerrno>

namespace exchange {

// ============================================================================
//  JournalWriter
// ============================================================================

JournalWriter::JournalWriter(const std::string& path)
    : path_(path)
{
    // Open (create if needed) the journal file
    fd_ = ::open(path_.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd_ < 0) {
        std::fprintf(stderr, "[JOURNAL] Failed to open %s: %s\n",
                     path_.c_str(), std::strerror(errno));
        return;
    }

    // Check existing file size
    struct stat st{};
    if (::fstat(fd_, &st) < 0) {
        std::fprintf(stderr, "[JOURNAL] fstat failed: %s\n", std::strerror(errno));
        ::close(fd_);
        fd_ = -1;
        return;
    }

    if (st.st_size == 0) {
        // New file: allocate first chunk
        if (!grow()) {
            ::close(fd_);
            fd_ = -1;
            return;
        }

        // Initialize header
        header_->magic            = JOURNAL_MAGIC;
        header_->version          = JOURNAL_VERSION;
        header_->entry_count      = 0;
        header_->first_seq_num    = 0;
        header_->last_seq_num     = 0;
        header_->snapshot_seq_num = 0;
        header_->file_size        = map_size_;

        next_seq_  = 0;
        write_off_ = 0;

        std::printf("[JOURNAL] Created new journal: %s (%.1f MB)\n",
                    path_.c_str(),
                    static_cast<double>(map_size_) / (1024.0 * 1024.0));
    } else {
        // Existing file: mmap it
        map_size_ = static_cast<size_t>(st.st_size);
        map_base_ = ::mmap(nullptr, map_size_, PROT_READ | PROT_WRITE,
                           MAP_SHARED, fd_, 0);

        if (map_base_ == MAP_FAILED) {
            std::fprintf(stderr, "[JOURNAL] mmap failed: %s\n",
                         std::strerror(errno));
            ::close(fd_);
            fd_ = -1;
            map_base_ = nullptr;
            return;
        }

        header_  = static_cast<JournalFileHeader*>(map_base_);
        entries_ = reinterpret_cast<JournalEntry*>(
            static_cast<uint8_t*>(map_base_) + sizeof(JournalFileHeader));

        // Validate magic
        if (header_->magic != JOURNAL_MAGIC) {
            std::fprintf(stderr, "[JOURNAL] Invalid magic in %s\n",
                         path_.c_str());
            ::munmap(map_base_, map_size_);
            ::close(fd_);
            fd_ = -1;
            map_base_ = nullptr;
            return;
        }

        // Resume from last entry
        next_seq_  = header_->entry_count;
        write_off_ = next_seq_;

        std::printf("[JOURNAL] Opened existing journal: %s (%lu entries)\n",
                    path_.c_str(),
                    static_cast<unsigned long>(next_seq_));
    }
}

JournalWriter::~JournalWriter() {
    if (map_base_ && header_) {
        // Update header with final counts
        header_->entry_count = next_seq_;
        if (next_seq_ > 0) {
            header_->last_seq_num = next_seq_ - 1;
        }

        // Sync everything to disk
        ::msync(map_base_, map_size_, MS_SYNC);
        ::munmap(map_base_, map_size_);
    }
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

uint64_t JournalWriter::append(MsgType type, uint32_t shard_id,
                                const void* msg, uint16_t msg_len) noexcept
{
    if (!map_base_) [[unlikely]] return UINT64_MAX;

    // Check if we need to grow the file
    size_t max_entries = (map_size_ - sizeof(JournalFileHeader)) / sizeof(JournalEntry);
    if (write_off_ >= max_entries) [[unlikely]] {
        if (!grow()) return UINT64_MAX;
        max_entries = (map_size_ - sizeof(JournalFileHeader)) / sizeof(JournalEntry);
    }

    // Write the entry (single memcpy into mmap region — no syscall)
    JournalEntry& entry = entries_[write_off_];
    entry.seq_num      = next_seq_;
    entry.timestamp_ns = clock_ns();
    entry.msg_type     = static_cast<uint16_t>(type);
    entry.msg_len      = msg_len;
    entry.shard_id     = shard_id;

    // Copy payload (capped at 104 bytes)
    uint16_t copy_len = (msg_len <= 104) ? msg_len : 104;
    std::memcpy(entry.payload, msg, copy_len);

    // Zero remaining payload bytes for deterministic content
    if (copy_len < 104) {
        std::memset(entry.payload + copy_len, 0, 104 - copy_len);
    }

    uint64_t seq = next_seq_;
    ++next_seq_;
    ++write_off_;

    return seq;
}

void JournalWriter::snapshot() noexcept {
    if (!header_) return;

    header_->entry_count      = next_seq_;
    header_->snapshot_seq_num = (next_seq_ > 0) ? next_seq_ - 1 : 0;
    if (next_seq_ > 0) {
        header_->last_seq_num = next_seq_ - 1;
    }

    // Sync only the header page (4KB)
    ::msync(header_, sizeof(JournalFileHeader), MS_SYNC);
}

void JournalWriter::flush_async() noexcept {
    if (!map_base_) return;
    ::msync(map_base_, map_size_, MS_ASYNC);
}

bool JournalWriter::grow() noexcept {
    size_t new_size = map_size_ + JOURNAL_CHUNK_SIZE;
    if (map_size_ == 0) {
        new_size = JOURNAL_CHUNK_SIZE;
    }

    // Extend the file
    if (::ftruncate(fd_, static_cast<off_t>(new_size)) < 0) {
        std::fprintf(stderr, "[JOURNAL] ftruncate failed: %s\n",
                     std::strerror(errno));
        return false;
    }

    // Unmap old mapping if exists
    if (map_base_) {
        ::munmap(map_base_, map_size_);
    }

    // Map the extended file
    map_base_ = ::mmap(nullptr, new_size, PROT_READ | PROT_WRITE,
                       MAP_SHARED, fd_, 0);
    if (map_base_ == MAP_FAILED) {
        std::fprintf(stderr, "[JOURNAL] mmap grow failed: %s\n",
                     std::strerror(errno));
        map_base_ = nullptr;
        return false;
    }

    map_size_ = new_size;
    header_   = static_cast<JournalFileHeader*>(map_base_);
    entries_  = reinterpret_cast<JournalEntry*>(
        static_cast<uint8_t*>(map_base_) + sizeof(JournalFileHeader));

    if (header_) {
        header_->file_size = new_size;
    }

    return true;
}


// ============================================================================
//  JournalReader
// ============================================================================

JournalReader::JournalReader(const std::string& path)
    : path_(path)
{
    fd_ = ::open(path_.c_str(), O_RDONLY);
    if (fd_ < 0) {
        std::fprintf(stderr, "[JOURNAL-READER] Failed to open %s: %s\n",
                     path_.c_str(), std::strerror(errno));
        return;
    }

    struct stat st{};
    if (::fstat(fd_, &st) < 0 || st.st_size < static_cast<off_t>(sizeof(JournalFileHeader))) {
        std::fprintf(stderr, "[JOURNAL-READER] Invalid file: %s\n", path_.c_str());
        ::close(fd_);
        fd_ = -1;
        return;
    }

    map_size_ = static_cast<size_t>(st.st_size);
    map_base_ = ::mmap(nullptr, map_size_, PROT_READ, MAP_PRIVATE, fd_, 0);

    if (map_base_ == MAP_FAILED) {
        std::fprintf(stderr, "[JOURNAL-READER] mmap failed: %s\n",
                     std::strerror(errno));
        ::close(fd_);
        fd_ = -1;
        map_base_ = nullptr;
        return;
    }

    header_ = static_cast<const JournalFileHeader*>(map_base_);
    entries_ = reinterpret_cast<const JournalEntry*>(
        static_cast<const uint8_t*>(map_base_) + sizeof(JournalFileHeader));

    if (header_->magic != JOURNAL_MAGIC) {
        std::fprintf(stderr, "[JOURNAL-READER] Invalid magic in %s\n",
                     path_.c_str());
        ::munmap(map_base_, map_size_);
        ::close(fd_);
        fd_ = -1;
        map_base_ = nullptr;
        return;
    }

    std::printf("[JOURNAL-READER] Opened %s (%lu entries)\n",
                path_.c_str(),
                static_cast<unsigned long>(header_->entry_count));
}

JournalReader::~JournalReader() {
    if (map_base_) {
        ::munmap(const_cast<void*>(map_base_), map_size_);
    }
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

const JournalEntry* JournalReader::next() noexcept {
    if (!header_ || read_idx_ >= header_->entry_count) {
        return nullptr;
    }

    const JournalEntry* entry = &entries_[read_idx_];

    // Prefetch next entry into L1
    if (read_idx_ + 1 < header_->entry_count) {
        __builtin_prefetch(&entries_[read_idx_ + 1], 0, 3);
    }

    ++read_idx_;
    return entry;
}

bool JournalReader::seek(uint64_t seq_num) noexcept {
    if (!header_) return false;

    // Entries are sequential, so seq_num == index (from first_seq_num)
    uint64_t offset = seq_num - header_->first_seq_num;
    if (offset >= header_->entry_count) return false;

    read_idx_ = offset;
    return true;
}

uint64_t JournalReader::entry_count() const noexcept {
    return header_ ? header_->entry_count : 0;
}

uint64_t JournalReader::snapshot_seq() const noexcept {
    return header_ ? header_->snapshot_seq_num : 0;
}


// ============================================================================
//  ReplayEngine
// ============================================================================

ReplayEngine::ReplayEngine(const std::string& journal_path,
                           std::array<ShardIPCQueues*, NUM_SHARDS>& shards)
    : reader_(journal_path)
    , shards_(shards)
{
}

ReplayEngine::~ReplayEngine() = default;

uint64_t ReplayEngine::replay(uint64_t start_seq, uint64_t end_seq) {
    if (!reader_.is_valid()) return 0;

    if (start_seq > 0) {
        if (!reader_.seek(start_seq)) return 0;
    } else {
        reader_.rewind();
    }

    uint64_t start_ns = clock_ns();
    uint64_t count = 0;

    while (auto* entry = reader_.next()) {
        if (entry->seq_num > end_seq) break;

        if (feed_entry(entry)) {
            ++count;
        }
    }

    uint64_t elapsed = clock_ns() - start_ns;
    stats_.entries_replayed = count;
    stats_.duration_ns     = elapsed;
    stats_.entries_per_sec = (elapsed > 0)
        ? (static_cast<double>(count) * 1e9 / static_cast<double>(elapsed))
        : 0.0;

    return count;
}

uint64_t ReplayEngine::replay_to_snapshot() {
    uint64_t snap_seq = reader_.snapshot_seq();
    if (snap_seq == 0) return 0;
    return replay(0, snap_seq);
}

bool ReplayEngine::feed_entry(const JournalEntry* entry) noexcept {
    if (!entry) return false;

    uint32_t shard_id = entry->shard_id;
    if (shard_id >= NUM_SHARDS || !shards_[shard_id]) return false;

    // Reconstruct an IPCMessage from the journal entry
    IPCMessage ipc_msg{};
    ipc_msg.msg_type   = entry->msg_type;
    ipc_msg.msg_len    = entry->msg_len;
    ipc_msg.session_id = 0;  // replay session
    ipc_msg.seq_num    = static_cast<uint32_t>(entry->seq_num);

    uint16_t copy_len = (entry->msg_len <= 104) ? entry->msg_len : 104;
    std::memcpy(ipc_msg.payload, entry->payload, copy_len);

    // Push to the shard's gw_to_shard queue
    // Busy-wait if queue is full (replay must not drop entries)
    while (!shards_[shard_id]->gw_to_shard.try_push(ipc_msg)) {
        // Spin — shard consumer will drain
#if defined(__x86_64__) || defined(_M_X64)
        __builtin_ia32_pause();
#endif
    }

    return true;
}

} // namespace exchange
