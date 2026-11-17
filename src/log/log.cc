#include "log/log.h"

#include <sys/stat.h>

#include <algorithm>
#include <chrono>
#include <filesystem>

#include "log/record_batch.h"

namespace ob {
using namespace hdr;

static int64_t nowMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

// atomic_load/store on shared_ptr are deprecated in C++20 in favour of
// std::atomic<std::shared_ptr>, which libc++ does not ship yet.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
std::shared_ptr<const Log::Segments> Log::segments() const { return std::atomic_load(&segs_); }
void Log::publish(Segments s) {
  std::atomic_store(&segs_, std::shared_ptr<const Segments>(std::make_shared<Segments>(std::move(s))));
}
#pragma clang diagnostic pop

Res<std::unique_ptr<Log>> Log::open(const std::string& dir, const LogConfig& cfg) {
  if (cfg.segmentBytes > INT32_MAX) return {Err::INVALID_CONFIG};  // index positions are int32
  std::error_code ec;
  std::filesystem::create_directories(dir, ec);
  if (ec) return {Err::IO};

  std::vector<int64_t> bases;
  for (const auto& e : std::filesystem::directory_iterator(dir, ec))
    if (e.path().extension() == ".log") bases.push_back(std::strtoll(e.path().stem().c_str(), nullptr, 10));
  if (ec) return {Err::IO};
  std::sort(bases.begin(), bases.end());
  if (bases.empty()) bases.push_back(0);

  std::unique_ptr<Log> log(new Log(dir, cfg));
  Segments segs;
  for (int64_t b : bases) {
    auto [e, s] = Segment::open(dir, b, cfg);
    if (e != Err::OK) return {e};
    segs.push_back(std::move(s));
  }
  auto [e, next] = segs.back()->recover();
  if (e != Err::OK) return {e};
  log->leo_.store(next, std::memory_order_release);
  log->start_.store(segs.front()->base, std::memory_order_release);
  log->publish(std::move(segs));
  if (Err e2 = log->buildEpochMap(); e2 != Err::OK) return {e2};
  return {Err::OK, std::move(log)};
}

Res<int64_t> Log::append(std::span<uint8_t> batch, int32_t leaderEpoch) {
  if (batch.size() > kMaxBatchSize) return {Err::BATCH_TOO_LARGE};
  if (!validate(batch)) return {Err::INVALID_BATCH};

  int64_t base = leo_.load(std::memory_order_relaxed);
  store<int64_t>(batch.data() + kBaseOffset, base);
  store<int32_t>(batch.data() + kLeaderEpoch, leaderEpoch);

  if (Err e = writeAt(batch.data(), batch.size(), base); e != Err::OK) return {e};
  noteEpoch(leaderEpoch, base);
  return {Err::OK, base};
}

Err Log::writeAt(const uint8_t* data, size_t n, int64_t base) {
  auto segs = segments();
  Segment* active = segs->back().get();
  if (active->size() > 0 && (active->size() + int64_t(n) > cfg_.segmentBytes ||
                             nowMs() - active->createdMs >= cfg_.segmentMs || active->indexFull())) {
    auto [e, s] = Segment::open(dir_, base, cfg_);
    if (e != Err::OK) return e;
    Segments next = *segs;
    next.push_back(s);
    publish(std::move(next));
    active = s.get();
  }
  if (Err e = active->append(data, n, base); e != Err::OK) return e;
  leo_.store(base + load<int32_t>(data + kLastOffsetDelta) + 1, std::memory_order_release);
  return Err::OK;
}

Err Log::appendReplicated(std::span<const uint8_t> batch) {
  if (batch.size() > kMaxBatchSize) return Err::BATCH_TOO_LARGE;
  if (!validate(batch)) return Err::INVALID_BATCH;
  int64_t base = load<int64_t>(batch.data() + kBaseOffset);
  // A gap or an overlap means the follower is not where it thought it was.
  if (base != leo_.load(std::memory_order_relaxed)) return Err::OFFSET_OUT_OF_RANGE;
  int32_t epoch = load<int32_t>(batch.data() + kLeaderEpoch);
  if (Err e = writeAt(batch.data(), batch.size(), base); e != Err::OK) return e;
  noteEpoch(epoch, base);
  return Err::OK;
}

void Log::noteEpoch(int32_t epoch, int64_t base) {
  if (!epochs_.empty() && epochs_.back().first == epoch) return;
  // An epoch may only ever start later than the one before it.
  while (!epochs_.empty() && epochs_.back().first >= epoch) epochs_.pop_back();
  epochs_.push_back({epoch, base});
}

int32_t Log::lastEpoch() const {
  return epochs_.empty() ? -1 : epochs_.back().first;
}

int64_t Log::endOffsetForEpoch(int32_t epoch) const {
  for (auto& [e, start] : epochs_)
    if (e > epoch) return start;  // the first epoch after it begins here
  return logEndOffset();          // the queried epoch is still the current one
}

// Walks the log once at open, recording where each epoch begins.
Err Log::buildEpochMap() {
  epochs_.clear();
  int64_t off = logStartOffset(), leo = logEndOffset();
  while (off < leo) {
    auto res = read(off, 1 << 20);
    if (res.err != Err::OK) return res.err;
    if (res.value.empty()) break;
    const auto& data = res.value;
    size_t pos = 0;
    while (pos + kSize <= data.size()) {
      int32_t len = load<int32_t>(data.data() + pos + kBatchLength);
      size_t total = kLogOverhead + size_t(len);
      if (pos + total > data.size()) break;
      int64_t base = load<int64_t>(data.data() + pos + kBaseOffset);
      noteEpoch(load<int32_t>(data.data() + pos + kLeaderEpoch), base);
      int64_t next = base + load<int32_t>(data.data() + pos + kLastOffsetDelta) + 1;
      off = next;
      pos += total;
    }
    if (pos == 0) break;  // no progress; stop rather than spin
  }
  return Err::OK;
}

Res<std::vector<uint8_t>> Log::read(int64_t offset, int32_t maxBytes) const {
  int64_t leo = logEndOffset();
  auto segs = segments();
  if (offset < logStartOffset() || offset > leo) return {Err::OFFSET_OUT_OF_RANGE};
  if (offset == leo) return {};

  auto it = std::upper_bound(segs->begin(), segs->end(), offset,
                             [](int64_t o, const auto& s) { return o < s->base; });
  if (it == segs->begin()) return {Err::OFFSET_OUT_OF_RANGE};
  const Segment& seg = **std::prev(it);

  int64_t pos, batchBase;
  if (Err e = seg.find(offset, pos, batchBase); e != Err::OK) return {e};

  // Read up to maxBytes, then keep only whole batches below the LEO we loaded.
  std::vector<uint8_t> buf(std::max<int64_t>(0, std::min<int64_t>(maxBytes, seg.size() - pos)));
  ssize_t n = seg.read(pos, buf.data(), buf.size());
  if (n < 0) return {Err::IO};
  size_t cut = 0;
  while (cut + kLogOverhead <= size_t(n)) {
    size_t total = kLogOverhead + load<int32_t>(buf.data() + cut + kBatchLength);
    if (cut + total > size_t(n) || load<int64_t>(buf.data() + cut + kBaseOffset) >= leo) break;
    cut += total;
  }
  if (cut == 0) {  // first batch is larger than maxBytes: return it whole anyway
    uint8_t h[kLogOverhead];
    if (seg.read(pos, h, sizeof h) != sizeof h) return {Err::IO};
    buf.resize(kLogOverhead + load<int32_t>(h + kBatchLength));
    if (seg.read(pos, buf.data(), buf.size()) != ssize_t(buf.size())) return {Err::IO};
    cut = buf.size();
  }
  buf.resize(cut);
  return {Err::OK, std::move(buf)};
}

Err Log::truncateTo(int64_t offset) {
  offset = std::max(offset, logStartOffset());
  int64_t leo = logEndOffset();
  if (offset >= leo) return Err::OK;

  Segments segs = *segments();
  size_t keep = segs.size();
  while (keep > 1 && segs[keep - 1]->base >= offset) --keep;
  int64_t segEnd = keep < segs.size() ? segs[keep]->base : leo;

  // Lower LEO first so readers stop before any bytes go away.
  int64_t newLeo = offset, pos = -1;
  if (offset < segEnd)
    if (Err e = segs[keep - 1]->find(offset, pos, newLeo); e != Err::OK) return e;
  leo_.store(newLeo, std::memory_order_release);

  for (size_t i = keep; i < segs.size(); ++i)
    if (Err e = segs[i]->remove(); e != Err::OK) return e;
  segs.resize(keep);
  if (pos >= 0)
    if (Err e = segs.back()->truncateAt(pos); e != Err::OK) return e;
  publish(std::move(segs));
  // Drop epochs that began at or after the truncation point.
  while (!epochs_.empty() && epochs_.back().second >= newLeo) epochs_.pop_back();
  return Err::OK;
}

Err Log::deleteFront(size_t count) {
  if (count == 0) return Err::OK;
  Segments segs = *segments();
  Segments doomed(segs.begin(), segs.begin() + count);
  segs.erase(segs.begin(), segs.begin() + count);
  start_.store(segs.front()->base, std::memory_order_release);
  publish(std::move(segs));
  for (auto& s : doomed)  // readers holding the old list keep their open fds
    if (Err e = s->remove(); e != Err::OK) return e;
  return Err::OK;
}

Err Log::deleteSegmentsOlderThan(int64_t ms) {
  auto segs = segments();
  int64_t cutoffSec = (nowMs() - ms) / 1000;
  size_t n = 0;
  while (n + 1 < segs->size() && (*segs)[n]->mtimeSec() < cutoffSec) ++n;
  return deleteFront(n);
}

Err Log::deleteSegmentsBeyond(int64_t bytes) {
  auto segs = segments();
  int64_t total = 0;
  for (auto& s : *segs) total += s->size();
  size_t n = 0;
  while (n + 1 < segs->size() && total > bytes) total -= (*segs)[n++]->size();
  return deleteFront(n);
}

}  // namespace ob
