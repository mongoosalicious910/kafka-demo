#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include "log/common.h"
#include "log/index.h"

namespace ob {

struct LogConfig {
  int64_t segmentBytes = 64 << 20;
  int64_t segmentMs = 7LL * 24 * 3600 * 1000;
  int64_t indexIntervalBytes = 4096;
  size_t indexMaxBytes = 10 << 20;
  bool fsyncOnAppend = false;  // default: leave flushing to the OS
};

// One .log file plus one .index file, named by the zero-padded base offset.
class Segment {
 public:
  static Res<std::shared_ptr<Segment>> open(const std::string& dir, int64_t base, const LogConfig& cfg);
  ~Segment();

  const int64_t base;
  const int64_t createdMs;

  int64_t size() const { return size_.load(std::memory_order_acquire); }
  bool indexFull() const { return index_.full(); }
  int64_t mtimeSec() const;

  // Writer only. offset is the batch's base offset.
  Err append(const uint8_t* p, size_t n, int64_t offset);
  // Validate every batch, cut any bad tail, rebuild the index tail. Returns next offset.
  Res<int64_t> recover();
  Err truncateAt(int64_t pos);
  Err remove();

  // Position and base offset of the batch containing offset. Lock-free.
  Err find(int64_t offset, int64_t& pos, int64_t& batchBase) const;
  ssize_t read(int64_t pos, uint8_t* p, size_t n) const { return preadAll(fd_, p, n, pos); }

 private:
  Segment(int64_t base, std::string logPath, std::string idxPath, const LogConfig& cfg);
  void maybeIndex(int64_t offset, int64_t pos);

  const std::string logPath_, idxPath_;
  const LogConfig cfg_;
  int fd_ = -1;
  Index index_;
  int64_t lastIndexedPos_ = 0;
  std::atomic<int64_t> size_{0};
};

}  // namespace ob
