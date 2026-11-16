#include "log/record_batch.h"

#include "log/common.h"
#include "log/crc32c.h"

namespace ob {
using namespace hdr;

std::vector<uint8_t> encode(const RecordBatch& b) {
  std::vector<uint8_t> out(kSize);
  auto put32 = [&](int32_t v) {
    out.resize(out.size() + 4);
    store(out.data() + out.size() - 4, v);
  };
  auto putBytes = [&](const std::string& s) { out.insert(out.end(), s.begin(), s.end()); };

  for (size_t i = 0; i < b.records.size(); ++i) {
    const Record& r = b.records[i];
    int32_t keyLen = r.key ? int32_t(r.key->size()) : -1;
    put32(int32_t(12 + (r.key ? r.key->size() : 0) + r.value.size()));
    put32(int32_t(i));
    put32(keyLen);
    if (r.key) putBytes(*r.key);
    put32(int32_t(r.value.size()));
    putBytes(r.value);
  }

  uint8_t* h = out.data();
  store<int64_t>(h + kBaseOffset, b.baseOffset);
  store<int32_t>(h + kBatchLength, int32_t(out.size() - kLogOverhead));
  store<int32_t>(h + kLeaderEpoch, b.leaderEpoch);
  h[kMagic] = 1;
  store<int16_t>(h + kAttributes, b.attributes);
  store<int32_t>(h + kLastOffsetDelta, int32_t(b.records.size()) - 1);
  store<int64_t>(h + kBaseTimestamp, b.baseTimestamp);
  store<int64_t>(h + kProducerId, b.producerId);
  store<int16_t>(h + kProducerEpoch, b.producerEpoch);
  store<int32_t>(h + kBaseSequence, b.baseSequence);
  store<int32_t>(h + kRecordCount, int32_t(b.records.size()));
  store<uint32_t>(h + kCrc, crc32c(h + kAttributes, out.size() - kAttributes));
  return out;
}

bool validate(std::span<const uint8_t> b) {
  if (b.size() < kSize) return false;
  const uint8_t* h = b.data();
  int32_t count = load<int32_t>(h + kRecordCount);
  return size_t(load<int32_t>(h + kBatchLength)) == b.size() - kLogOverhead &&
         h[kMagic] == 1 && count >= 1 && load<int32_t>(h + kLastOffsetDelta) == count - 1 &&
         load<uint32_t>(h + kCrc) == crc32c(h + kAttributes, b.size() - kAttributes);
}

std::optional<RecordBatch> decode(std::span<const uint8_t> b) {
  if (!validate(b)) return std::nullopt;
  const uint8_t* h = b.data();
  RecordBatch out;
  out.baseOffset = load<int64_t>(h + kBaseOffset);
  out.leaderEpoch = load<int32_t>(h + kLeaderEpoch);
  out.attributes = load<int16_t>(h + kAttributes);
  out.baseTimestamp = load<int64_t>(h + kBaseTimestamp);
  out.producerId = load<int64_t>(h + kProducerId);
  out.producerEpoch = load<int16_t>(h + kProducerEpoch);
  out.baseSequence = load<int32_t>(h + kBaseSequence);

  size_t pos = kSize;
  auto get32 = [&](int32_t& v) {
    if (pos + 4 > b.size()) return false;
    v = load<int32_t>(h + pos);
    pos += 4;
    return true;
  };
  auto getBytes = [&](int32_t n, std::string& s) {
    if (n < 0 || pos + n > b.size()) return false;
    s.assign(reinterpret_cast<const char*>(h + pos), n);
    pos += n;
    return true;
  };

  int32_t count = load<int32_t>(h + kRecordCount);
  for (int32_t i = 0; i < count; ++i) {
    int32_t len, delta, keyLen, valueLen;
    Record r;
    if (!get32(len) || !get32(delta) || delta != i || !get32(keyLen)) return std::nullopt;
    size_t start = pos - 8;
    if (keyLen >= 0 && !getBytes(keyLen, r.key.emplace())) return std::nullopt;
    if (keyLen < -1) return std::nullopt;
    if (!get32(valueLen) || !getBytes(valueLen, r.value)) return std::nullopt;
    if (pos - start != size_t(len)) return std::nullopt;
    out.records.push_back(std::move(r));
  }
  if (pos != b.size()) return std::nullopt;
  return out;
}

}  // namespace ob
