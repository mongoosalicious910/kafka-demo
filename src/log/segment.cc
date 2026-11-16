#include "log/segment.h"

#include <fcntl.h>
#include <sys/stat.h>

#include <chrono>
#include <utility>
#include <vector>

#include "log/record_batch.h"

namespace ob {
using namespace hdr;

static int64_t nowMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

Segment::Segment(int64_t b, std::string logPath, std::string idxPath, const LogConfig& cfg)
    : base(b), createdMs(nowMs()), logPath_(std::move(logPath)), idxPath_(std::move(idxPath)), cfg_(cfg) {}

Segment::~Segment() {
  if (fd_ >= 0) ::close(fd_);
}

Res<std::shared_ptr<Segment>> Segment::open(const std::string& dir, int64_t base, const LogConfig& cfg) {
  char name[32];
  std::snprintf(name, sizeof name, "%020lld", static_cast<long long>(base));
  std::string stem = dir + "/" + name;
  std::shared_ptr<Segment> s(new Segment(base, stem + ".log", stem + ".index", cfg));

  s->fd_ = eintr([&] { return ::open(s->logPath_.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644); });
  struct stat st;
  if (s->fd_ < 0 || ::fstat(s->fd_, &st) != 0) return {Err::IO};
  if (Err e = s->index_.open(s->idxPath_, cfg.indexMaxBytes); e != Err::OK) return {e};
  s->size_.store(st.st_size, std::memory_order_release);
  size_t n = s->index_.entries();
  s->lastIndexedPos_ = n ? s->index_.at(n - 1).pos : 0;
  return {Err::OK, s};
}

int64_t Segment::mtimeSec() const {
  struct stat st;
  return ::fstat(fd_, &st) == 0 ? int64_t(st.st_mtime) : 0;
}

void Segment::maybeIndex(int64_t offset, int64_t pos) {
  if (pos - lastIndexedPos_ >= cfg_.indexIntervalBytes && !index_.full()) {
    index_.append(int32_t(offset - base), int32_t(pos));
    lastIndexedPos_ = pos;
  }
}

Err Segment::append(const uint8_t* p, size_t n, int64_t offset) {
  int64_t pos = size_.load(std::memory_order_relaxed);
  if (!pwriteAll(fd_, p, n, pos)) return Err::IO;
  if (cfg_.fsyncOnAppend && eintr([&] { return ::fsync(fd_); }) != 0) return Err::IO;
  maybeIndex(offset, pos);
  size_.store(pos + int64_t(n), std::memory_order_release);
  return Err::OK;
}

Res<int64_t> Segment::recover() {
  int64_t fileSize = size(), pos = 0, next = base;
  std::vector<std::pair<int64_t, int64_t>> batches;  // (offset, pos)
  std::vector<uint8_t> buf;
  while (pos + int64_t(kLogOverhead) <= fileSize) {
    uint8_t h[kLogOverhead];
    if (read(pos, h, sizeof h) != sizeof h) break;
    int64_t total = int64_t(kLogOverhead) + load<int32_t>(h + kBatchLength);
    if (total < int64_t(kSize) || total > int64_t(kMaxBatchSize) || pos + total > fileSize) break;
    buf.resize(total);
    if (read(pos, buf.data(), total) != total || !validate(buf) ||
        load<int64_t>(buf.data() + kBaseOffset) != next)
      break;
    batches.emplace_back(next, pos);
    next += load<int32_t>(buf.data() + kLastOffsetDelta) + 1;
    pos += total;
  }
  if (Err e = truncateAt(pos); e != Err::OK) return {e};
  for (auto [off, p] : batches)
    if (p > lastIndexedPos_) maybeIndex(off, p);
  return {Err::OK, next};
}

Err Segment::truncateAt(int64_t pos) {
  if (eintr([&] { return ::ftruncate(fd_, pos); }) != 0) return Err::IO;
  index_.truncateAtPos(pos);
  size_t n = index_.entries();
  lastIndexedPos_ = n ? index_.at(n - 1).pos : 0;
  size_.store(pos, std::memory_order_release);
  return Err::OK;
}

Err Segment::remove() {
  return ::unlink(logPath_.c_str()) == 0 && ::unlink(idxPath_.c_str()) == 0 ? Err::OK : Err::IO;
}

Err Segment::find(int64_t offset, int64_t& pos, int64_t& batchBase) const {
  int64_t end = size();
  pos = index_.lookup(int32_t(offset - base));
  while (pos + int64_t(kLastOffsetDelta + 4) <= end) {
    uint8_t h[kLastOffsetDelta + 4];
    if (read(pos, h, sizeof h) != sizeof h) return Err::IO;
    batchBase = load<int64_t>(h + kBaseOffset);
    if (offset <= batchBase + load<int32_t>(h + kLastOffsetDelta)) return Err::OK;
    pos += int64_t(kLogOverhead) + load<int32_t>(h + kBatchLength);
  }
  return Err::OFFSET_OUT_OF_RANGE;
}

}  // namespace ob
