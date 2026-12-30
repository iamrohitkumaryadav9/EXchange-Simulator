#pragma once
// Order-sensitive 64-bit digest, used to compare two copies of a book.
// It finds accidental differences. It is not a cryptographic hash.

#include <cstdint>

namespace exchange {

class Digest {
public:
    void add(uint64_t v) noexcept {
        h_ ^= v + 0x9E3779B97F4A7C15ULL + (h_ << 6) + (h_ >> 2);
        h_ *= 0xFF51AFD7ED558CCDULL;
        h_ ^= h_ >> 32;
    }
    [[nodiscard]] uint64_t value() const noexcept { return h_; }

private:
    uint64_t h_ = 0xCBF29CE484222325ULL;
};

}  // namespace exchange
