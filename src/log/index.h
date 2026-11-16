#pragma once
#include <atomic>
#include <cstdint>
#include <string>

#include "log/common.h"

namespace ob {

// Sparse offset index: mmap'd array of (relativeOffset int32, filePosition int32).
// The file is preallocated to maxBytes while open and trimmed on close.
// Entries are strictly increasing in both fields; a zero entry marks the end.
class Index {
 public:
  struct Entry {
    int32_t rel, pos;
  };

  Index() = default;
  Index(const Index&) = delete;
  ~Index();

  Err open(const std::string& path, size_t maxBytes);
  size_t entries() const { return n_.load(std::memory_order_acquire); }
  bool full() const { return entries() == cap_; }
  Entry at(size_t i) const { return {load<int32_t>(map_ + 8 * i), load<int32_t>(map_ + 8 * i + 4)}; }
  void append(int32_t rel, int32_t pos);
  // File position of the last entry with rel <= target, or 0.
  int32_t lookup(int32_t rel) const;
  // Drop entries whose position is >= pos.
  void truncateAtPos(int64_t pos);

 private:
  int fd_ = -1;
  uint8_t* map_ = nullptr;
  size_t cap_ = 0;
  std::atomic<size_t> n_{0};
};

}  // namespace ob
