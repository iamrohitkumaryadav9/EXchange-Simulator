#pragma once
// The client side of the feed for one shard. It puts packets in order, finds
// gaps, gets the missing messages back, and keeps the books right.
//
// No sockets and no clock in here: the owner passes in packets and the time, and
// supplies two functions for asking the exchange. The tests use this to lose,
// repeat and reorder packets on purpose.

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "marketdata/book_builder.h"
#include "marketdata/feed_protocol.h"

namespace exchange {

class FeedHandler {
public:
    struct Requests {
        std::function<void(const std::string& session, uint64_t first, uint16_t count)> retransmit;
        std::function<void()> snapshot;
    };
    struct Stats {
        uint64_t applied = 0, duplicates = 0, gaps = 0, retransmits = 0, snapshots = 0;
    };

    explicit FeedHandler(Requests r) : ask_(std::move(r)) {}

    void on_packet(const uint8_t* data, size_t n, uint64_t now_ns) {
        PacketHeader h;
        if (!parse_packet(data, n, h, events_)) return;
        const std::string session(h.session, sizeof h.session);
        if (session != session_) start_session(session);

        uint64_t seq = h.sequence();
        highest_ = std::max(highest_, seq + events_.size());
        for (const MdEvent& e : events_) {
            if (seq == next_ && !broken_)
                apply(e);
            else if (seq > next_ && waiting_.size() < kMaxWaiting)
                waiting_.emplace(seq, e);
            else
                ++stats_.duplicates;
            ++seq;
        }
        drain();
        chase(now_ns);
    }

    void on_snapshot(const SnapshotHeader& h, const std::vector<MdEvent>& orders, uint64_t now_ns) {
        const std::string session(h.session, sizeof h.session);
        if (session != session_) start_session(session);
        if (h.next_sequence < next_ && !broken_) return;  // we are already past it
        books_.clear();
        broken_ = false;
        for (const MdEvent& e : orders) broken_ |= !books_.apply(e);
        next_ = h.next_sequence;
        highest_ = std::max(highest_, next_);
        attempts_ = 0;
        ++stats_.snapshots;
        waiting_.erase(waiting_.begin(), waiting_.lower_bound(next_));
        drain();
        chase(now_ns);
    }

    // Call this often: it repeats requests that got no answer.
    void on_timer(uint64_t now_ns) { chase(now_ns); }

    // True when nothing is known to be missing.
    [[nodiscard]] bool in_sync() const noexcept { return !broken_ && next_ == highest_; }
    [[nodiscard]] uint64_t next_sequence() const noexcept { return next_; }
    [[nodiscard]] const BookBuilder& books() const noexcept { return books_; }
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }

private:
    static constexpr size_t kMaxWaiting = 1 << 18;
    static constexpr uint64_t kMaxGap = 16 * kMaxRetransmit;
    static constexpr uint64_t kRetryNs = 20'000'000;
    static constexpr int kMaxAttempts = 5;

    void start_session(const std::string& s) {
        session_ = s;
        next_ = highest_ = 1;
        books_.clear();
        waiting_.clear();
        broken_ = false;
        attempts_ = 0;
        asked_for_ = 0;
    }
    void apply(const MdEvent& e) {
        if (!books_.apply(e)) {
            broken_ = true;  // only a snapshot can repair this
            return;
        }
        ++next_;
        ++stats_.applied;
        attempts_ = 0;
    }
    void drain() {
        while (!broken_ && !waiting_.empty() && waiting_.begin()->first <= next_) {
            if (waiting_.begin()->first == next_) apply(waiting_.begin()->second);
            waiting_.erase(waiting_.begin());
        }
    }
    void chase(uint64_t now_ns) {
        if (in_sync() || session_.empty()) return;
        const bool new_gap = asked_for_ != next_;
        if (!new_gap && now_ns < asked_at_ + kRetryNs) return;
        if (new_gap) ++stats_.gaps;
        asked_for_ = next_;
        asked_at_ = now_ns;
        // A client that joins late should not fetch the whole day message by message.
        if (broken_ || highest_ - next_ > kMaxGap || ++attempts_ > kMaxAttempts) {
            ask_.snapshot();
            return;
        }
        const uint64_t end = waiting_.empty() ? highest_ : waiting_.begin()->first;
        ++stats_.retransmits;
        ask_.retransmit(session_, next_,
                        static_cast<uint16_t>(std::min<uint64_t>(end - next_, kMaxRetransmit)));
    }

    Requests ask_;
    std::string session_;
    uint64_t next_ = 1;     // the next sequence number to apply
    uint64_t highest_ = 1;  // one past the newest that is known to exist
    std::map<uint64_t, MdEvent> waiting_;
    BookBuilder books_;
    bool broken_ = false;
    uint64_t asked_for_ = 0, asked_at_ = 0;
    int attempts_ = 0;
    Stats stats_;
    std::vector<MdEvent> events_;
};

}  // namespace exchange
