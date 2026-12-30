#pragma once
// CRC-32C. Uses the CPU instruction when the build allows it. Both versions give
// the same value, so a journal can move between machines.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#ifdef __SSE4_2__
#include <nmmintrin.h>
#endif

namespace exchange {

namespace detail {
constexpr std::array<uint32_t, 256> make_crc_table() {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = c & 1 ? 0x82F63B78u ^ (c >> 1) : c >> 1;
        t[i] = c;
    }
    return t;
}
inline constexpr auto kCrcTable = make_crc_table();
}  // namespace detail

inline uint32_t crc32c_portable(const void* data, size_t n) noexcept {
    const auto* p = static_cast<const unsigned char*>(data);
    uint32_t c = ~0u;
    while (n--) c = detail::kCrcTable[(c ^ *p++) & 0xFF] ^ (c >> 8);
    return ~c;
}

inline uint32_t crc32c(const void* data, size_t n) noexcept {
#ifdef __SSE4_2__
    const auto* p = static_cast<const unsigned char*>(data);
    uint64_t c = ~0u;
    for (; n >= 8; n -= 8, p += 8) {
        uint64_t v;
        std::memcpy(&v, p, 8);
        c = _mm_crc32_u64(c, v);
    }
    auto c32 = static_cast<uint32_t>(c);
    while (n--) c32 = _mm_crc32_u8(c32, *p++);
    return ~c32;
#else
    return crc32c_portable(data, n);
#endif
}

}  // namespace exchange
