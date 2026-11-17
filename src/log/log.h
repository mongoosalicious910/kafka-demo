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
  // The leader-epoch map is truncated with it, so the two can never disagree.
  Err truncateTo(int64_t offset);

  // --- leader epoch map ---
  // Derived from the log itself rather than a side file, so it is consistent
  // with the data by construction. Built once on open, maintained on append.
  //
  // Epoch of the newest batch, or -1 for an empty log.
  int32_t lastEpoch() const;
  // The offset at which `epoch` ended: the start of the first epoch greater
  // than it, or the log end offset if none exists. This is the question a
  // rejoining follower asks its new leader.
  int64_t endOffsetForEpoch(int32_t epoch) const;
  std::vector<std::pair<int32_t, int64_t>> epochMap() const { return epochs_; }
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

  void noteEpoch(int32_t epoch, int64_t base);
  Err buildEpochMap();

  const std::string dir_;
  const LogConfig cfg_;
  // (epoch, first offset carrying it), ascending. Written only by the single
  // writer thread, alongside leo_.
  std::vector<std::pair<int32_t, int64_t>> epochs_;
  std::shared_ptr<const Segments> segs_;  // replaced wholesale; accessed via atomic_load/store
  std::atomic<int64_t> leo_{0}, start_{0};
};

}  // namespace ob
