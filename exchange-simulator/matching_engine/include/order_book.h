#pragma once
// ============================================================================
//  order_book.h — Production-Grade Low-Latency Matching Engine Order Book
// ============================================================================
//
//  Design Principles:
//    ► ZERO heap allocations on the hot path.
//    ► mmap-backed, huge-page-aware contiguous storage (TLB-friendly).
//    ► Intrusive doubly-linked lists for O(1) queue add/remove.
//    ► Pre-allocated flat OrderPool — index == exchange_order_id.
//    ► Dense flat arrays for PriceLevels — O(1) lookup, perfect L1 locality.
//    ► Template-dispatched Side<BUY/SELL> to eliminate runtime branching.
//    ► Software prefetch in the matching inner loop.
//    ► Each Order fits exactly one 64-byte cache line.
//
//  Memory Layout:
//
//    ┌──────────────────────────────────────────────────────────────┐
//    │  AlignedArray<BookLevel> bids_    (mmap, contiguous)        │
//    │  AlignedArray<BookLevel> asks_    (mmap, contiguous)        │
//    │  AlignedArray<Order>     pool_    (mmap, contiguous)        │
//    └──────────────────────────────────────────────────────────────┘
//
//    PriceLevels[i]  →  Order ⇄ Order ⇄ Order   (intrusive DLL)
//
//  Algorithmic Complexity:
//    add_order  :  O(1) amortized  (matching sweeps O(k) levels)
//    cancel     :  O(1)
//    modify     :  O(1) if price unchanged & qty shrinks, else O(k)
//    best_bid/ask:  O(1) cached
//
// ============================================================================

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <new>        // std::bad_alloc
#include <messages.h>

// mmap / munmap
#include <sys/mman.h>
#include <numa_allocator.h>

namespace exchange {

inline constexpr size_t MAX_FILLS_PER_ORDER = 64;

inline constexpr uint32_t NULL_ORDER_IDX = std::numeric_limits<uint32_t>::max();

// ============================================================================
//  AlignedArray<T> — mmap-backed, huge-page-aware contiguous storage
// ============================================================================
//
//  Replaces std::vector for hot-path storage.
//  Benefits:
//    • No heap metadata overhead (no allocator bookkeeping in page tables).
//    • Works with MAP_HUGETLB for 2MB huge pages → fewer TLB misses.
//    • Falls back to regular mmap if huge pages are unavailable.
//    • RAII-managed with move semantics, no copies.
//
template <typename T>
class AlignedArray {
public:
    AlignedArray() = default;

    explicit AlignedArray(size_t count)
        : size_(count)
    {
        if (count == 0) return;

        size_t bytes = count * sizeof(T);

        // Round up to 2MB boundary for huge pages
        constexpr size_t HUGE_PAGE = 2UL * 1024 * 1024;
        size_t alloc_bytes = (bytes + HUGE_PAGE - 1) & ~(HUGE_PAGE - 1);
        alloc_bytes_ = alloc_bytes;

        // Try huge pages first
        void* ptr = ::mmap(nullptr, alloc_bytes,
                           PROT_READ | PROT_WRITE,
                           MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB,
                           -1, 0);

        if (ptr == MAP_FAILED) {
            // Fallback to regular mmap
            ptr = ::mmap(nullptr, alloc_bytes,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1, 0);
            if (ptr == MAP_FAILED) {
                throw std::bad_alloc();
            }
        }

        data_ = static_cast<T*>(ptr);

        // Value-initialize all elements (avoids -Wclass-memaccess for non-trivial types)
        for (size_t i = 0; i < count; ++i) {
            new (&data_[i]) T{};
        }
    }

    // ─── NUMA-aware constructor ─────────────────────────────────────
    //
    //  Allocates on the NUMA node local to cpu_core.
    //  Call during initialization only (e.g. shard constructor).
    //
    AlignedArray(size_t count, int cpu_core)
        : size_(count), numa_allocated_(true)
    {
        if (count == 0) return;

        size_t bytes = count * sizeof(T);

        // Round up to 2MB boundary for alignment parity with mmap path
        constexpr size_t HUGE_PAGE = 2UL * 1024 * 1024;
        size_t alloc_bytes = (bytes + HUGE_PAGE - 1) & ~(HUGE_PAGE - 1);
        alloc_bytes_ = alloc_bytes;

        void* ptr = numa_alloc_local(alloc_bytes, cpu_core);
        if (!ptr) {
            throw std::bad_alloc();
        }

        data_ = static_cast<T*>(ptr);

        // Value-initialize all elements
        for (size_t i = 0; i < count; ++i) {
            new (&data_[i]) T{};
        }

        // Prefault onto the local NUMA node
        numa_prefault(data_, alloc_bytes);
    }

    ~AlignedArray() {
        if (data_) {
            if (numa_allocated_) {
                numa_free_local(data_, alloc_bytes_);
            } else {
                ::munmap(data_, alloc_bytes_);
            }
        }
    }

    // Move-only
    AlignedArray(AlignedArray&& o) noexcept
        : data_(o.data_), size_(o.size_), alloc_bytes_(o.alloc_bytes_),
          numa_allocated_(o.numa_allocated_)
    {
        o.data_ = nullptr;
        o.size_ = 0;
        o.alloc_bytes_ = 0;
        o.numa_allocated_ = false;
    }

    AlignedArray& operator=(AlignedArray&& o) noexcept {
        if (this != &o) {
            if (data_) {
                if (numa_allocated_) numa_free_local(data_, alloc_bytes_);
                else                 ::munmap(data_, alloc_bytes_);
            }
            data_ = o.data_;
            size_ = o.size_;
            alloc_bytes_ = o.alloc_bytes_;
            numa_allocated_ = o.numa_allocated_;
            o.data_ = nullptr;
            o.size_ = 0;
            o.alloc_bytes_ = 0;
            o.numa_allocated_ = false;
        }
        return *this;
    }

    AlignedArray(const AlignedArray&) = delete;
    AlignedArray& operator=(const AlignedArray&) = delete;

    T& operator[](size_t i) noexcept { return data_[i]; }
    const T& operator[](size_t i) const noexcept { return data_[i]; }

    [[nodiscard]] T*       data()     noexcept { return data_; }
    [[nodiscard]] const T* data()     const noexcept { return data_; }
    [[nodiscard]] size_t   size()     const noexcept { return size_; }

    // Touch every page to avoid page faults on the hot path
    void prefault() noexcept {
        volatile char* p = reinterpret_cast<volatile char*>(data_);
        size_t total = size_ * sizeof(T);
        for (size_t off = 0; off < total; off += 4096) {
            p[off] = p[off];
        }
    }

private:
    T*     data_            = nullptr;
    size_t size_            = 0;
    size_t alloc_bytes_     = 0;
    bool   numa_allocated_  = false;
};


// ============================================================================
//  Order Struct — Exactly 64 bytes (1 cache line)
// ============================================================================
//
//  Field ordering is optimized for the matching hot path:
//    • First 32 bytes: intrusive list pointers + price + quantities
//      (all accessed during matching sweeps → single cache-line fetch)
//    • Second 32 bytes: client metadata + flags (cold during matching)
//
//  Layout (64 bytes total):
//    ┌────────────────────────────────────────────────────────────┐
//    │ prev_idx(4) next_idx(4) price(8) quantity(4) filled_qty(4)│  = 24
//    │ client_order_id(8)  side(1) type(1) tif(1) active(1)     │  = 12
//    │ _pad[28]                                                  │  = 28
//    └────────────────────────────────────────────────────────────┘
//                                                           Total = 64
//
struct alignas(64) Order {
    // ─── HOT fields (accessed every matching iteration) ─────────
    uint32_t    prev_idx;           // 4  intrusive list prev
    uint32_t    next_idx;           // 4  intrusive list next
    int64_t     price;              // 8  fixed-point price
    uint32_t    quantity;           // 4  total order quantity
    uint32_t    filled_qty;         // 4  already-filled quantity

    // ─── WARM fields (accessed on insertion / reporting) ────────
    uint64_t    client_order_id;    // 8  client-assigned ID

    // ─── COLD fields (accessed rarely) ──────────────────────────
    Side        side;               // 1
    OrderType   order_type;         // 1
    TimeInForce time_in_force;      // 1
    uint8_t     active;             // 1  1=live on book, 0=dead/free

    uint8_t     _pad[28];           // 28 → total 64 bytes
    // ─────────────────────────────────────────────────────────────

    [[nodiscard]] uint32_t leaves_qty() const noexcept {
        return quantity - filled_qty;
    }
};
static_assert(sizeof(Order) == 64, "Order must be exactly 1 cache line");
static_assert(alignof(Order) == 64, "Order must be cache-line aligned");


// ============================================================================
//  BookLevel — Head/tail of the intrusive FIFO queue at one price tick
// ============================================================================
//
//  16 bytes per level. With 20,000 price ticks, the entire bid/ask array
//  fits in ~312 KB → comfortably in L2 cache.
//
struct BookLevel {
    uint32_t head_order_idx = NULL_ORDER_IDX;
    uint32_t tail_order_idx = NULL_ORDER_IDX;
    uint32_t total_quantity = 0;
    uint32_t order_count    = 0;
};
static_assert(sizeof(BookLevel) == 16, "BookLevel must be compact");


// ============================================================================
//  OrderPool — O(1) free-list allocator over mmap-backed Order array
// ============================================================================
//
//  • Allocate: pop from free-list head → O(1), zero branches on happy path
//  • Free:     push to free-list head → O(1)
//  • Index lookup: direct array access → O(1)
//
class OrderPool {
public:
    explicit OrderPool(uint32_t capacity) : orders_(capacity) {
        free_head_ = 0;
        for (uint32_t i = 0; i < capacity - 1; ++i) {
            orders_[i].next_idx = i + 1;
        }
        orders_[capacity - 1].next_idx = NULL_ORDER_IDX;
    }

    [[nodiscard]] uint32_t allocate() noexcept {
        if (free_head_ == NULL_ORDER_IDX) [[unlikely]] return NULL_ORDER_IDX;
        uint32_t idx = free_head_;
        free_head_ = orders_[idx].next_idx;
        return idx;
    }

    void free(uint32_t idx) noexcept {
        orders_[idx].active = 0;
        orders_[idx].next_idx = free_head_;
        free_head_ = idx;
    }

    Order& operator[](uint32_t idx) noexcept { return orders_[idx]; }
    const Order& operator[](uint32_t idx) const noexcept { return orders_[idx]; }

    [[nodiscard]] bool is_valid(uint32_t idx) const noexcept {
        return idx < orders_.size();
    }

    void prefault() noexcept { orders_.prefault(); }

    [[nodiscard]] size_t capacity() const noexcept { return orders_.size(); }

private:
    AlignedArray<Order> orders_;
    uint32_t free_head_;
};


// ============================================================================
//  Fill — Single trade execution report
// ============================================================================
struct Fill {
    uint64_t trade_id;
    uint64_t buy_order_id;
    uint64_t sell_order_id;
    int64_t  price;
    uint32_t quantity;
    Side     aggressor_side;
};


// ============================================================================
//  OrderBook — Production-grade intrusive limit order book
// ============================================================================
//
//  Public API:
//    add_order()    — insert + match crossing. Returns fills + rest ID.
//    cancel_order() — O(1) unlink from intrusive queue.
//    modify_order() — fast path retains priority; slow path cancel/replace.
//
class OrderBook {
public:
    OrderBook(uint32_t symbol_id, int64_t min_price, int64_t max_price,
              int64_t tick_size, uint32_t max_orders);

    // ─── Result types ──────────────────────────────────────────────
    struct AddResult {
        uint32_t exchange_order_id;
        uint32_t num_fills = 0;
        Fill fills[MAX_FILLS_PER_ORDER];
    };

    struct ModifyResult {
        uint32_t new_exchange_order_id;
        uint32_t num_fills = 0;
        Fill fills[MAX_FILLS_PER_ORDER];
    };

    // ─── Core operations ───────────────────────────────────────────
    AddResult add_order(uint64_t client_id, int64_t price, uint32_t quantity,
                        Side side, OrderType type, TimeInForce tif);

    bool cancel_order(uint32_t exchange_order_id);

    ModifyResult modify_order(uint32_t exchange_order_id,
                              int64_t new_price, uint32_t new_quantity);

    // ─── Accessors ─────────────────────────────────────────────────
    [[nodiscard]] uint32_t symbol_id() const noexcept { return symbol_id_; }

    void prefault_pool() noexcept { pool_.prefault(); }

    [[nodiscard]] std::optional<int64_t> best_bid() const noexcept {
        if (best_bid_idx_ < num_levels_ &&
            bids_[best_bid_idx_].head_order_idx != NULL_ORDER_IDX) [[likely]] {
            return index_to_price(best_bid_idx_);
        }
        return std::nullopt;
    }

    [[nodiscard]] std::optional<int64_t> best_ask() const noexcept {
        if (best_ask_idx_ < num_levels_ &&
            asks_[best_ask_idx_].head_order_idx != NULL_ORDER_IDX) [[likely]] {
            return index_to_price(best_ask_idx_);
        }
        return std::nullopt;
    }

    OrderBookUpdate build_snapshot() const;

private:
    uint32_t  symbol_id_;
    int64_t   min_price_;
    int64_t   max_price_;
    int64_t   tick_size_;
    uint32_t  num_levels_;
    uint64_t  next_trade_id_ = 1;

    OrderPool pool_;

    // Dense mmap-backed arrays: index = (price - min_price) / tick_size
    AlignedArray<BookLevel> bids_;
    AlignedArray<BookLevel> asks_;

    // Cached best price indices for O(1) top-of-book access
    uint32_t best_bid_idx_;
    uint32_t best_ask_idx_;

    // ─── Inline price ↔ index conversion ───────────────────────────

    [[nodiscard]] inline uint32_t price_to_index(int64_t price) const noexcept {
        return static_cast<uint32_t>((price - min_price_) / tick_size_);
    }

    [[nodiscard]] inline int64_t index_to_price(uint32_t idx) const noexcept {
        return min_price_ + (static_cast<int64_t>(idx) * tick_size_);
    }

    // ─── Templated internal operations (side-dispatched) ───────────
    //
    //  Template on Side to eliminate runtime branching in the hot path.
    //  The compiler generates fully specialized, branchless code for
    //  each side at compile time.
    //

    template <Side S>
    uint32_t match_incoming(Order& incoming, Fill* fills, uint32_t max_fills);

    template <Side S>
    void insert_to_level(uint32_t order_idx, uint32_t level_idx);

    template <Side S>
    void unlink_from_level(uint32_t order_idx, uint32_t level_idx);

    template <Side S>
    void update_best_price(uint32_t inserted_level_idx);

    template <Side S>
    void recede_best_price(uint32_t removed_level_idx);

    // ─── Side-selection helpers ────────────────────────────────────

    template <Side S>
    BookLevel& get_level(uint32_t idx) noexcept {
        if constexpr (S == Side::BUY) return bids_[idx];
        else                          return asks_[idx];
    }

    template <Side S>
    const BookLevel& get_level(uint32_t idx) const noexcept {
        if constexpr (S == Side::BUY) return bids_[idx];
        else                          return asks_[idx];
    }

    template <Side S>
    uint32_t& best_idx() noexcept {
        if constexpr (S == Side::BUY) return best_bid_idx_;
        else                          return best_ask_idx_;
    }
};

} // namespace exchange
