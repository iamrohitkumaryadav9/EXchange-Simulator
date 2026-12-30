# High-Performance Limit Order Book Architecture

A high-frequency trading (HFT) limit order book must enforce **price-time priority** while minimizing latency and jitter. Every microsecond counts. The core operations are:

1. **Add Order**: O(1) if resting, O(N) if crossing multiple price levels.
2. **Cancel Order**: Must be **O(1)**.
3. **Modify Order**: Typically implemented as Cancel + Add (lose queue priority).
4. **Execution (Match)**: Must be extremely fast, generating partial or full fills.

## 1. Data Structure Analysis

To achieve this, the order book conceptually consists of three major components:
1. **Price Levels**: Tracking the bid and ask prices (e.g., $100.01, $100.02).
2. **Order Queues**: Tracking the time-priority of orders resting at a specific price level.
3. **Order Lookup**: Finding an order by its ID (for O(1) cancels).

### 1.1 Price Level Representation (Bid/Ask Tracking)

We need to quickly access the **best bid** (highest price) and **best ask** (lowest price), and iterate sequentially through levels.

| Structure | Best Access | Insertion | Deletion | Memory / Cache Profile | Verdict |
|---|---|---|---|---|---|
| **`std::map<int64_t, Level>`** | O(1)* | O(log N) | O(log N) | **Poor.** Each node is heap-allocated. Traversal causes cache misses. (*O(1) to `begin()`, but log(N) overhead to maintain). | Great for prototyping. Too slow for HFT. |
| **Flat Array (Dense Array)** | **O(1)** | **O(1)** | **O(1)** | **Excellent.** Continuous memory block indexed by `price - min_price`. Perfect cache locality. | **Best** for tight tick sizes, but wastes memory if prices are sparse. |
| **Custom B-Tree / Flat Map** | O(1) | O(N) | O(N) | Good cache locality (contiguous nodes). Insertion is slow due to `memmove`. | Good compromise for sparse price levels. |

### 1.2 Order Queue Priorities (Time Priority)

At any given price level, orders must be executed in a First-In-First-Out (FIFO) manner. We also need to remove orders arbitrarily from the middle of the queue on `Cancel`.

| Structure | Append (Add) | Remove (Cancel) | Memory / Cache Profile | Verdict |
|---|---|---|---|---|
| **`std::vector<Order*>`** | O(1) amortized | O(N) | Great cache locality, but deleting from the middle requires `memmove`. | Too slow for cancels. |
| **`std::list<Order>`** | O(1)* | O(1) | **Poor.** Heap allocates every node node. Destroys cache locality. (*O(1) pointer swap, but allocator is slow). | Too much allocation overhead. |
| **Intrusive Doubly-Linked List** | **O(1)** | **O(1)** | **Excellent.** The `next`/`prev` pointers are inside the [Order](file:///home/rohitkumaryadav/Desktop/ExchangeSimulator/exchange-simulator/matching_engine/include/order_book.h#16-32) struct itself. Zero allocations. | **Industry Standard.** Fast O(1) removal, zero dynamic allocation. |

### 1.3 Order Lookup by ID

We must resolve a `client_order_id` or `exchange_order_id` to the physical [Order](file:///home/rohitkumaryadav/Desktop/ExchangeSimulator/exchange-simulator/matching_engine/include/order_book.h#16-32) in memory to perform a cancel.

| Structure | Lookup | Memory / Cache Profile | Verdict |
|---|---|---|---|
| **`std::unordered_map`** | O(1) avg | Heap allocates chaining nodes. Hash collisions degrade performance. | Avoid if possible. |
| **Flat Array Indexing** | **O(1)** | Direct memory access (`orders[id]`). Perfect cache usage. | **Best**, but requires generating sequential, bounded exchange order IDs. |

---

## 2. Industry Standard Architecture (The "Intrusive Flat Array" Model)

The highest performance order books use three techniques together:
1. **Pre-allocated Object Pools**: Orders are never [new](file:///home/rohitkumaryadav/Desktop/ExchangeSimulator/exchange-simulator/matching_engine/src/matching_engine.cpp#28-49)ed or `delete`d. They are drawn from a contiguous array pool. The `exchange_order_id` is simply the array index.
2. **Dense Price Arrays**: If a symbol trades between $90.00 and $110.00 in penny ticks, that is only 2,000 price levels. An array of 2,000 pointers easily fits in L1/L2 cache.
3. **Intrusive Pointers**: Instead of standard pointers, orders use 32-bit indices to point to the `next` and `prev` orders in the linked list.

### 2.1 Component Interaction

```mermaid
graph TD
    classDef memory fill:#2a2a2a,stroke:#e94560,stroke-width:2px,color:#fff
    
    A["Order ID (e.g., 42)"] -->|O(1) Array Index| B
    
    subgraph "Contiguous Memory Pool (All Orders)"
        B["Order Pool[42]"]
    end
    
    subgraph "Price Level Arrays"
        C["Ask Array"]
        D["Bid Array"]
    end
    
    D -->|Index 10005 (Price 100.05)| E["Level Head"]
    E -->|next_idx=42| B
    B -->|next_idx=108| F["Order Pool[108]"]
    
    class B,F memory
```

### 2.2 Memory Layout & Cache Behavior

A modern CPU fetches memory in **64-byte cache lines**. If data is scattered across the heap (like `std::map<int64_t, std::list<Order*>>`), every pointer dereference triggers a cache miss, stalling the CPU for ~100ns (fetching from RAM).

**Optimized Layout:**
```cpp
struct alignas(64) Order {
    uint64_t client_order_id; // 8B
    int64_t  price;           // 8B
    uint32_t quantity;        // 4B
    uint32_t filled_qty;      // 4B
    uint32_t next_order_idx;  // 4B (Intrusive list pointer)
    uint32_t prev_order_idx;  // 4B (Intrusive list pointer)
    Side     side;            // 1B
    uint8_t  _pad[31];        // 31B padding to fill exact 64 bytes
};
// Total Size: Exactly 64 bytes. Exactly one cache line.
```

When iterating an intrusive list allocated from a contiguous pool, the hardware prefetcher detects the sequential memory access pattern and pre-loads the next orders into L1 cache, virtually guaranteeing **L1 cache hits (~1ns)** on the critical path.

---

## 3. C++ Skeleton Implementation (High-Performance)

Here is the skeletal architecture for a zero-allocation, intrusive limit order book.

### 3.1 Intrusive Linked List Definitions

```cpp
#include <cstdint>
#include <vector>
#include <limits>
#include <cassert>

namespace hft {

constexpr uint32_t NULL_ORDER_IDX = std::numeric_limits<uint32_t>::max();

enum class Side : uint8_t { BUY, SELL };

struct alignas(64) Order {
    uint64_t client_order_id;
    int64_t  price;
    uint32_t quantity;
    uint32_t filled_qty;
    uint32_t next_idx;      // Intrusive pointer to next order in queue
    uint32_t prev_idx;      // Intrusive pointer to prev order in queue
    Side     side;
    
    [[nodiscard]] uint32_t leaves_qty() const noexcept { 
        return quantity - filled_qty; 
    }
};

// Represents a single price level (e.g., all orders sitting at $100.00)
struct PriceLevel {
    uint32_t head_order_idx = NULL_ORDER_IDX;
    uint32_t tail_order_idx = NULL_ORDER_IDX;
    uint32_t total_quantity = 0;
};
```

### 3.2 The Pre-Allocated Order Pool

```cpp
class OrderPool {
public:
    explicit OrderPool(uint32_t capacity) : orders_(capacity) {
        // Initialize free list
        free_head_ = 0;
        for (uint32_t i = 0; i < capacity - 1; ++i) {
            orders_[i].next_idx = i + 1;
        }
        orders_[capacity - 1].next_idx = NULL_ORDER_IDX;
    }

    // Allocate an order from the pool (O(1))
    uint32_t allocate() noexcept {
        if (free_head_ == NULL_ORDER_IDX) return NULL_ORDER_IDX; // Pool full
        uint32_t idx = free_head_;
        free_head_ = orders_[idx].next_idx;
        return idx;
    }

    // Free an order back to the pool (O(1))
    void free(uint32_t idx) noexcept {
        orders_[idx].next_idx = free_head_;
        free_head_ = idx;
    }

    Order& operator[](uint32_t idx) noexcept { return orders_[idx]; }

private:
    std::vector<Order> orders_;  // Contiguous memory block
    uint32_t free_head_;
};
```

### 3.3 The Intrusive Order Book

```cpp
class FastOrderBook {
public:
    FastOrderBook(int64_t min_price, int64_t max_price, int64_t tick_size, uint32_t max_orders)
        : pool_(max_orders)
        , min_price_(min_price)
        , tick_size_(tick_size)
    {
        uint32_t num_levels = (max_price - min_price) / tick_size + 1;
        bids_.resize(num_levels);
        asks_.resize(num_levels);
        best_bid_idx_ = 0;
        best_ask_idx_ = num_levels - 1;
    }

    // 1. ADD ORDER
    void add_order(uint64_t client_id, int64_t price, uint32_t qty, Side side) {
        // Attempt to match crossing orders first
        match_incoming(price, qty, side);
        
        if (qty == 0) return; // Fully filled
        
        // Allocate and insert into resting book
        uint32_t o_idx = pool_.allocate();
        Order& o = pool_[o_idx];
        o.client_order_id = client_id;
        o.price = price;
        o.quantity = qty;
        o.side = side;
        
        insert_to_level(o_idx, price_to_index(price), side);
        update_best_prices(price_to_index(price), side);
    }

    // 2. CANCEL ORDER (O(1) execution)
    void cancel_order(uint32_t exchange_order_idx) {
        Order& o = pool_[exchange_order_idx];
        uint32_t level_idx = price_to_index(o.price);
        PriceLevel& level = (o.side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];
        
        // Remove from intrusive linked list (O(1))
        if (o.prev_idx != NULL_ORDER_IDX) pool_[o.prev_idx].next_idx = o.next_idx;
        else level.head_order_idx = o.next_idx;
        
        if (o.next_idx != NULL_ORDER_IDX) pool_[o.next_idx].prev_idx = o.prev_idx;
        else level.tail_order_idx = o.prev_idx;
        
        level.total_quantity -= o.leaves_qty();
        pool_.free(exchange_order_idx);
        
        // Re-evaluate best bid/ask if we emptied the top level
        if (level.head_order_idx == NULL_ORDER_IDX) loose_best_price(level_idx, o.side);
    }

    // 3. MODIFY ORDER
    void modify_order(uint32_t exchange_order_idx, int64_t new_price, uint32_t new_qty) {
        Order& o = pool_[exchange_order_idx];
        
        // If price is identical and quantity is reduced, we DO NOT lose queue priority
        if (o.price == new_price && new_qty < o.quantity) {
            uint32_t level_idx = price_to_index(o.price);
            PriceLevel& level = (o.side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];
            level.total_quantity -= (o.quantity - new_qty);
            o.quantity = new_qty;
            return;
        }
        
        // Otherwise, standard cancel-replace (lose priority)
        Side s = o.side;
        uint64_t cid = o.client_order_id;
        cancel_order(exchange_order_idx);
        add_order(cid, new_price, new_qty, s);
    }

private:
    OrderPool pool_;
    int64_t   min_price_;
    int64_t   tick_size_;
    
    // Flat dense arrays for O(1) price level lookup
    std::vector<PriceLevel> bids_;
    std::vector<PriceLevel> asks_;
    
    uint32_t best_bid_idx_;
    uint32_t best_ask_idx_;

    [[nodiscard]] inline uint32_t price_to_index(int64_t price) const noexcept {
        return (price - min_price_) / tick_size_;
    }

    void insert_to_level(uint32_t order_idx, uint32_t level_idx, Side side) {
        Order& o = pool_[order_idx];
        PriceLevel& level = (side == Side::BUY) ? bids_[level_idx] : asks_[level_idx];
        
        // Append to tail (First-in, First-out priority tracking)
        o.prev_idx = level.tail_order_idx;
        o.next_idx = NULL_ORDER_IDX;
        
        if (level.tail_order_idx != NULL_ORDER_IDX) {
            pool_[level.tail_order_idx].next_idx = order_idx;
        } else {
            level.head_order_idx = order_idx; // Level was empty
        }
        level.tail_order_idx = order_idx;
        level.total_quantity += o.leaves_qty();
    }
    
    void match_incoming(int64_t price, uint32_t& qty, Side side) {
        // ... Match against resting contra-side orders using head_order_idx ...
    }
};
} // namespace hft
```
