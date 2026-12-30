#pragma once
// Fixed-size array backed by mmap. It asks for 2 MB pages and falls back to
// normal ones. Construction touches every page, so there are no page faults later.

#include <sys/mman.h>

#include <cstddef>
#include <new>
#include <type_traits>
#include <utility>

namespace exchange {

template <typename T>
class HugeArray {
    static_assert(std::is_trivially_destructible_v<T>);

public:
    HugeArray() = default;

    explicit HugeArray(size_t count) : size_(count) {
        if (count == 0) return;
        constexpr size_t kHuge = size_t{2} << 20;
        bytes_ = (count * sizeof(T) + kHuge - 1) & ~(kHuge - 1);
        void* p = ::mmap(nullptr, bytes_, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB, -1, 0);
        if (p == MAP_FAILED) {
            p = ::mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (p == MAP_FAILED) throw std::bad_alloc();
            ::madvise(p, bytes_, MADV_HUGEPAGE);  // only a hint, so failure is fine
        }
        data_ = static_cast<T*>(p);
        for (size_t i = 0; i < count; ++i) new (data_ + i) T{};
    }

    ~HugeArray() {
        if (data_) ::munmap(data_, bytes_);
    }

    HugeArray(HugeArray&& o) noexcept
        : data_(std::exchange(o.data_, nullptr)),
          size_(std::exchange(o.size_, 0)),
          bytes_(std::exchange(o.bytes_, 0)) {}
    HugeArray& operator=(HugeArray&& o) noexcept {
        std::swap(data_, o.data_);
        std::swap(size_, o.size_);
        std::swap(bytes_, o.bytes_);
        return *this;
    }
    HugeArray(const HugeArray&) = delete;
    HugeArray& operator=(const HugeArray&) = delete;

    T& operator[](size_t i) noexcept { return data_[i]; }
    const T& operator[](size_t i) const noexcept { return data_[i]; }
    [[nodiscard]] size_t size() const noexcept { return size_; }

private:
    T* data_ = nullptr;
    size_t size_ = 0;
    size_t bytes_ = 0;
};

}  // namespace exchange
