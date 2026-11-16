#pragma once
#include <cstddef>
#include <cstdint>

namespace ob {

// CRC-32C (Castagnoli). Uses the hardware instruction when compiled for it.
uint32_t crc32c(const uint8_t* p, size_t n);
uint32_t crc32cSoftware(const uint8_t* p, size_t n);

}  // namespace ob
