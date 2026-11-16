#pragma once
#include <bit>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <unistd.h>

namespace ob {

static_assert(std::endian::native == std::endian::little, "on-disk format is little-endian");

enum class Err { OK = 0, OFFSET_OUT_OF_RANGE, INVALID_BATCH, BATCH_TOO_LARGE, INVALID_CONFIG, IO };

template <class T>
struct Res {
  Err err = Err::OK;
  T value{};
};

template <class T>
T load(const uint8_t* p) {
  T v;
  std::memcpy(&v, p, sizeof v);
  return v;
}

template <class T>
void store(uint8_t* p, T v) {
  std::memcpy(p, &v, sizeof v);
}

// Retry a syscall that returns -1 on EINTR.
template <class F>
auto eintr(F f) {
  decltype(f()) r;
  do r = f();
  while (r == -1 && errno == EINTR);
  return r;
}

inline bool pwriteAll(int fd, const uint8_t* p, size_t n, off_t off) {
  while (n > 0) {
    ssize_t w = eintr([&] { return ::pwrite(fd, p, n, off); });
    if (w < 0) return false;
    p += w, n -= w, off += w;
  }
  return true;
}

// Returns bytes read (short only at EOF), or -1 on error.
inline ssize_t preadAll(int fd, uint8_t* p, size_t n, off_t off) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = eintr([&] { return ::pread(fd, p + got, n - got, off + got); });
    if (r < 0) return -1;
    if (r == 0) break;
    got += r;
  }
  return got;
}

}  // namespace ob
