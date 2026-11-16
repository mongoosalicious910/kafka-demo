#include "log/index.h"

#include <fcntl.h>
#include <sys/mman.h>

namespace ob {

Index::~Index() {
  if (map_) ::munmap(map_, cap_ * 8);
  if (fd_ >= 0) {
    eintr([&] { return ::ftruncate(fd_, off_t(entries() * 8)); });
    ::close(fd_);
  }
}

Err Index::open(const std::string& path, size_t maxBytes) {
  cap_ = maxBytes / 8;
  fd_ = eintr([&] { return ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644); });
  if (fd_ < 0 || cap_ == 0) return Err::IO;
  if (eintr([&] { return ::ftruncate(fd_, off_t(cap_ * 8)); }) != 0) return Err::IO;
  void* m = ::mmap(nullptr, cap_ * 8, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
  if (m == MAP_FAILED) return Err::IO;
  map_ = static_cast<uint8_t*>(m);

  size_t n = 0;
  Entry prev{0, 0};
  while (n < cap_) {
    Entry e = at(n);
    if (e.rel <= prev.rel || e.pos <= prev.pos) break;
    prev = e, ++n;
  }
  n_.store(n, std::memory_order_release);
  return Err::OK;
}

void Index::append(int32_t rel, int32_t pos) {
  size_t n = entries();
  store(map_ + 8 * n, rel);
  store(map_ + 8 * n + 4, pos);
  n_.store(n + 1, std::memory_order_release);
}

int32_t Index::lookup(int32_t rel) const {
  size_t lo = 0, hi = entries();
  while (lo < hi) {
    size_t mid = (lo + hi) / 2;
    if (at(mid).rel <= rel) lo = mid + 1;
    else hi = mid;
  }
  return lo ? at(lo - 1).pos : 0;
}

void Index::truncateAtPos(int64_t pos) {
  size_t old = entries(), n = old;
  while (n > 0 && at(n - 1).pos >= pos) --n;
  n_.store(n, std::memory_order_release);
  std::memset(map_ + 8 * n, 0, 8 * (old - n));
}

}  // namespace ob
