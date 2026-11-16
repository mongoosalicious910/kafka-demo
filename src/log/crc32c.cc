#include "log/crc32c.h"

#include <array>
#include <cstring>

#if defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#elif defined(__SSE4_2__)
#include <nmmintrin.h>
#endif

namespace ob {

static const std::array<uint32_t, 256> kTable = [] {
  std::array<uint32_t, 256> t{};
  for (uint32_t i = 0; i < 256; ++i) {
    uint32_t c = i;
    for (int k = 0; k < 8; ++k) c = (c >> 1) ^ (c & 1 ? 0x82F63B78u : 0);
    t[i] = c;
  }
  return t;
}();

uint32_t crc32cSoftware(const uint8_t* p, size_t n) {
  uint32_t c = ~0u;
  while (n--) c = kTable[(c ^ *p++) & 0xFF] ^ (c >> 8);
  return ~c;
}

uint32_t crc32c(const uint8_t* p, size_t n) {
#if defined(__ARM_FEATURE_CRC32) || defined(__SSE4_2__)
  uint32_t c = ~0u;
  for (; n >= 8; p += 8, n -= 8) {
    uint64_t v;
    std::memcpy(&v, p, 8);
#if defined(__ARM_FEATURE_CRC32)
    c = __crc32cd(c, v);
#else
    c = static_cast<uint32_t>(_mm_crc32_u64(c, v));
#endif
  }
  while (n--) {
#if defined(__ARM_FEATURE_CRC32)
    c = __crc32cb(c, *p++);
#else
    c = _mm_crc32_u8(c, *p++);
#endif
  }
  return ~c;
#else
  return crc32cSoftware(p, n);
#endif
}

}  // namespace ob
