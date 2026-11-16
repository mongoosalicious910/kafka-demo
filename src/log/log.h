#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "log/common.h"
#include "log/segment.h"

namespace ob {

// The append-only log for one partition: an ordered list of segments.
//
// Threading: append / truncateTo / delete* must be called from a single writer
// thread. read / logStartOffset / logEndOffset are safe from any thread and take
// no lock: the writer publishes LEO with a release store and readers acquire it.
class Log {
 public:
  static Res<std::unique_ptr<Log>> open(const std::string& dir, const LogConfig& cfg = {});

  // Assigns offsets by patching baseOffset and leaderEpoch in place.
  Res<int64_t> append(std::span<uint8_t> batch, int32_t leaderEpoch = 0);
  // Follower path: writes the batch exactly as the leader produced it,
  // preserving baseOffset and leaderEpoch. Rejects anything that does not
  // start precisely at the current LEO, so replicas cannot silently diverge.
  Err appendReplicated(std::span<const uint8_t> batch);
  // Whole batches starting at the one containing offset, up to maxBytes
  // (always at least one batch). Empty if offset == LEO.
  Res<std::vector<uint8_t>> read(int64_t offset, int32_t maxBytes) const;

  int64_t logStartOffset() const { return start_.load(std::memory_order_acquire); }
  int64_t logEndOffset() const { return leo_.load(std::memory_order_acquire); }
  size_t segmentCount() const { return segments()->size(); }

  // Remove all records at offsets >= offset (rounded down to a batch boundary).
  Err truncateTo(int64_t offset);
  // Retention: delete whole non-active segments, oldest first.
  Err deleteSegmentsOlderThan(int64_t ms);
  Err deleteSegmentsBeyond(int64_t bytes);

 private:
  using Segments = std::vector<std::shared_ptr<Segment>>;
  Log(std::string dir, const LogConfig& cfg) : dir_(std::move(dir)), cfg_(cfg) {}
  std::shared_ptr<const Segments> segments() const;
  // Shared tail of both append paths: rolls the active segment if needed and
  // writes `batch` at `base`.
  Err writeAt(const uint8_t* data, size_t n, int64_t base);
  void publish(Segments s);
  Err deleteFront(size_t count);

  const std::string dir_;
  const LogConfig cfg_;
  std::shared_ptr<const Segments> segs_;  // replaced wholesale; accessed via atomic_load/store
  std::atomic<int64_t> leo_{0}, start_{0};
};

}  // namespace ob
