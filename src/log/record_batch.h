#pragma once
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace ob {

// Byte offsets of the fixed batch header fields (see CLAUDE.md).
namespace hdr {
constexpr size_t kBaseOffset = 0;
constexpr size_t kBatchLength = 8;
constexpr size_t kLeaderEpoch = 12;
constexpr size_t kMagic = 16;
constexpr size_t kCrc = 17;
constexpr size_t kAttributes = 21;  // crc covers [kAttributes, end)
constexpr size_t kLastOffsetDelta = 23;
constexpr size_t kBaseTimestamp = 27;
constexpr size_t kProducerId = 35;
constexpr size_t kProducerEpoch = 43;
constexpr size_t kBaseSequence = 45;
constexpr size_t kRecordCount = 49;
constexpr size_t kSize = 53;
constexpr size_t kLogOverhead = 12;  // baseOffset + batchLength
}  // namespace hdr

constexpr size_t kMaxBatchSize = 256 * 1024;

struct Record {
  std::optional<std::string> key;  // nullopt encodes as keyLen = -1
  std::string value;
  bool operator==(const Record&) const = default;
};

struct RecordBatch {
  int64_t baseOffset = 0;
  int32_t leaderEpoch = 0;
  int16_t attributes = 0;
  int64_t baseTimestamp = 0;
  int64_t producerId = -1;
  int16_t producerEpoch = -1;
  int32_t baseSequence = -1;
  std::vector<Record> records;
};

std::vector<uint8_t> encode(const RecordBatch& b);
// Checks framing, magic, record count and CRC.
bool validate(std::span<const uint8_t> b);
std::optional<RecordBatch> decode(std::span<const uint8_t> b);

}  // namespace ob
