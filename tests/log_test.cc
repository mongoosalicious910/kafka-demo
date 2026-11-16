#include "log/log.h"

#include <gtest/gtest.h>
#include <signal.h>
#include <sys/time.h>
#include <sys/wait.h>

#include <filesystem>
#include <random>

#include "log/common.h"
#include "log/crc32c.h"
#include "log/record_batch.h"

namespace fs = std::filesystem;
using namespace ob;

namespace {

std::vector<uint8_t> makeBatch(int i, int nrec) {
  RecordBatch b;
  b.baseTimestamp = 1000 + i;
  for (int r = 0; r < nrec; ++r)
    b.records.push_back({r % 3 ? std::optional<std::string>("key" + std::to_string(i)) : std::nullopt,
                         std::string(10 + (i * 7 + r) % 50, char('a' + i % 26))});
  return encode(b);
}

std::unique_ptr<Log> openLog(const std::string& dir, const LogConfig& cfg) {
  auto [e, log] = Log::open(dir, cfg);
  EXPECT_EQ(e, Err::OK);
  return std::move(log);
}

// Every batch from logStartOffset to LEO, split apart.
std::vector<std::vector<uint8_t>> readAll(const Log& log) {
  std::vector<std::vector<uint8_t>> out;
  int64_t off = log.logStartOffset();
  while (off < log.logEndOffset()) {
    auto [e, buf] = log.read(off, 1 << 20);
    EXPECT_EQ(e, Err::OK);
    if (e != Err::OK || buf.empty()) break;
    for (size_t p = 0; p < buf.size();) {
      size_t total = hdr::kLogOverhead + load<int32_t>(buf.data() + p + hdr::kBatchLength);
      out.emplace_back(buf.begin() + p, buf.begin() + p + total);
      off = load<int64_t>(buf.data() + p) + load<int32_t>(buf.data() + p + hdr::kLastOffsetDelta) + 1;
      p += total;
    }
  }
  return out;
}

size_t countFiles(const std::string& dir, const std::string& ext) {
  size_t n = 0;
  for (auto& e : fs::directory_iterator(dir)) n += e.path().extension() == ext;
  return n;
}

class LogTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string tmpl = (fs::temp_directory_path() / "orderbus-XXXXXX").string();
    ASSERT_NE(::mkdtemp(tmpl.data()), nullptr);
    dir = tmpl;
  }
  void TearDown() override { fs::remove_all(dir); }
  std::string dir;
};

}  // namespace

TEST(Crc32c, KnownVectorAndHardwareMatchesSoftware) {
  const char* s = "123456789";
  EXPECT_EQ(crc32c(reinterpret_cast<const uint8_t*>(s), 9), 0xE3069283u);
  std::vector<uint8_t> data(10007);
  std::mt19937 rng(1);
  for (auto& b : data) b = uint8_t(rng());
  for (size_t n : {0, 1, 7, 8, 9, 100, 10007})
    EXPECT_EQ(crc32c(data.data(), n), crc32cSoftware(data.data(), n));
}

TEST(RecordBatch, RoundTrip) {
  auto bytes = makeBatch(5, 4);
  auto b = decode(bytes);
  ASSERT_TRUE(b);
  EXPECT_EQ(b->records.size(), 4u);
  EXPECT_FALSE(b->records[0].key);
  EXPECT_EQ(*b->records[1].key, "key5");
  EXPECT_EQ(encode(*b), bytes);
  bytes.back() ^= 1;
  EXPECT_FALSE(validate(bytes));
}

// 1. Append 10k batches, read them all back, bytes and offsets identical.
TEST_F(LogTest, AppendAndReadBack) {
  LogConfig cfg;
  cfg.segmentBytes = 256 << 10;
  auto log = openLog(dir, cfg);
  std::vector<std::vector<uint8_t>> written;
  int64_t expect = 0;
  for (int i = 0; i < 10000; ++i) {
    auto b = makeBatch(i, 1 + i % 5);
    auto [e, base] = log->append(b);
    ASSERT_EQ(e, Err::OK);
    ASSERT_EQ(base, expect);
    expect += 1 + i % 5;
    written.push_back(b);
  }
  EXPECT_EQ(log->logEndOffset(), expect);
  EXPECT_GT(log->segmentCount(), 1u);
  EXPECT_EQ(readAll(*log), written);

  log.reset();  // reopen: same bytes
  log = openLog(dir, cfg);
  EXPECT_EQ(log->logEndOffset(), expect);
  EXPECT_EQ(readAll(*log), written);
}

// 2. Reading an arbitrary mid-log offset returns the batch containing it.
TEST_F(LogTest, ReadMidLogOffset) {
  LogConfig cfg;
  cfg.segmentBytes = 256 << 10;
  auto log = openLog(dir, cfg);
  std::vector<int64_t> bases;
  std::vector<std::vector<uint8_t>> written;
  for (int i = 0; i < 10000; ++i) {
    auto b = makeBatch(i, 1 + i % 5);
    bases.push_back(log->append(b).value);
    written.push_back(b);
  }
  for (int64_t off = 0; off < log->logEndOffset(); off += 37) {
    auto [e, buf] = log->read(off, 1);  // maxBytes smaller than a batch: still one whole batch
    ASSERT_EQ(e, Err::OK);
    size_t i = std::upper_bound(bases.begin(), bases.end(), off) - bases.begin() - 1;
    ASSERT_EQ(buf, written[i]) << "offset " << off;
  }
  EXPECT_TRUE(log->read(log->logEndOffset(), 1 << 20).value.empty());
  EXPECT_EQ(log->read(log->logEndOffset() + 1, 1 << 20).err, Err::OFFSET_OUT_OF_RANGE);
}

// 3. Reading below logStartOffset returns OFFSET_OUT_OF_RANGE.
TEST_F(LogTest, ReadBelowLogStart) {
  LogConfig cfg;
  cfg.segmentBytes = 16 << 10;
  auto log = openLog(dir, cfg);
  for (int i = 0; i < 2000; ++i) {
    auto b = makeBatch(i, 1);
    ASSERT_EQ(log->append(b).err, Err::OK);
  }
  ASSERT_EQ(log->deleteSegmentsBeyond(32 << 10), Err::OK);
  int64_t start = log->logStartOffset();
  ASSERT_GT(start, 0);
  EXPECT_EQ(log->read(start - 1, 1 << 20).err, Err::OFFSET_OUT_OF_RANGE);
  EXPECT_EQ(log->read(0, 1 << 20).err, Err::OFFSET_OUT_OF_RANGE);
  auto [e, buf] = log->read(start, 1 << 20);
  EXPECT_EQ(e, Err::OK);
  EXPECT_EQ(load<int64_t>(buf.data()), start);
}

// 4. Segments roll at the configured size.
TEST_F(LogTest, SegmentsRollAtSize) {
  const int64_t S = makeBatch(0, 3).size();  // every batch below has this size
  LogConfig cfg;
  cfg.segmentBytes = 10 * S + S / 2;  // exactly 10 batches fit
  auto log = openLog(dir, cfg);
  for (int i = 0; i < 95; ++i) {
    auto b = makeBatch(0, 3);
    ASSERT_EQ(log->append(b).err, Err::OK);
  }
  EXPECT_EQ(countFiles(dir, ".log"), 10u);
  EXPECT_EQ(countFiles(dir, ".index"), 10u);
  EXPECT_TRUE(fs::exists(fs::path(dir) / "00000000000000000030.log"));
  EXPECT_EQ(fs::file_size(fs::path(dir) / "00000000000000000000.log"), uint64_t(10 * S));
}

// 5. kill -9 mid-append; the log reopens cleanly with no partial tail.
TEST_F(LogTest, CrashRecovery) {
  LogConfig cfg;
  cfg.segmentBytes = 256 << 10;
  cfg.indexIntervalBytes = 512;
  int ready[2];
  ASSERT_EQ(::pipe(ready), 0);
  pid_t pid = ::fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    auto [e, log] = Log::open(dir, cfg);
    if (e != Err::OK) ::_exit(1);
    for (int i = 0; i < 50'000'000; ++i) {
      auto b = makeBatch(i, 1 + i % 5);
      if (log->append(b).err != Err::OK) ::_exit(2);
      if (i == 5000) (void)!::write(ready[1], "x", 1);
    }
    ::_exit(3);
  }
  ::close(ready[1]);
  char c;
  ASSERT_EQ(::read(ready[0], &c, 1), 1) << "child died before signalling";
  ::kill(pid, SIGKILL);
  int status;
  ASSERT_EQ(::waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFSIGNALED(status));

  // Make sure a torn write exists regardless of where the kill landed.
  fs::path last;
  for (auto& e : fs::directory_iterator(dir))
    if (e.path().extension() == ".log" && e.path() > last) last = e.path();
  auto partial = makeBatch(1, 5);
  {
    FILE* f = std::fopen(last.c_str(), "ab");
    ASSERT_TRUE(f);
    std::fwrite(partial.data(), 1, partial.size() / 2, f);
    std::fclose(f);
  }

  auto log = openLog(dir, cfg);
  ASSERT_GT(log->logEndOffset(), 5000);
  auto batches = readAll(*log);
  int64_t expect = 0;
  uint64_t bytes = 0;
  for (auto& b : batches) {
    ASSERT_TRUE(validate(b));
    ASSERT_EQ(load<int64_t>(b.data()), expect);
    expect += load<int32_t>(b.data() + hdr::kLastOffsetDelta) + 1;
    bytes += b.size();
  }
  EXPECT_EQ(expect, log->logEndOffset());
  uint64_t onDisk = 0;
  for (auto& e : fs::directory_iterator(dir))
    if (e.path().extension() == ".log") onDisk += e.file_size();
  EXPECT_EQ(bytes, onDisk) << "trailing partial batch not removed";

  auto b = makeBatch(0, 1);
  EXPECT_EQ(log->append(b).value, expect);
}

// 6. truncateTo(n) leaves exactly n records; the next append gets offset n.
TEST_F(LogTest, TruncateTo) {
  LogConfig cfg;
  cfg.segmentBytes = 1024;
  auto log = openLog(dir, cfg);
  for (int i = 0; i < 100; ++i) {
    auto b = makeBatch(i, 1);
    ASSERT_EQ(log->append(b).err, Err::OK);
  }
  size_t segsBefore = countFiles(dir, ".log");
  ASSERT_EQ(log->truncateTo(37), Err::OK);
  EXPECT_EQ(log->logEndOffset(), 37);
  EXPECT_LT(countFiles(dir, ".log"), segsBefore);
  EXPECT_EQ(readAll(*log).size(), 37u);

  auto b = makeBatch(0, 1);
  EXPECT_EQ(log->append(b).value, 37);

  log.reset();
  log = openLog(dir, cfg);
  EXPECT_EQ(log->logEndOffset(), 38);
  EXPECT_EQ(readAll(*log).size(), 38u);
}

// 7. Retention deletes whole segments and advances logStartOffset.
TEST_F(LogTest, Retention) {
  const int64_t S = makeBatch(0, 3).size();
  LogConfig cfg;
  cfg.segmentBytes = 10 * S;
  auto log = openLog(dir, cfg);
  for (int i = 0; i < 100; ++i) {  // 10 full segments of 30 records each
    auto b = makeBatch(0, 3);
    ASSERT_EQ(log->append(b).err, Err::OK);
  }
  ASSERT_EQ(countFiles(dir, ".log"), 10u);

  // Size: keep at most 4 segments' worth.
  ASSERT_EQ(log->deleteSegmentsBeyond(4 * 10 * S), Err::OK);
  EXPECT_EQ(countFiles(dir, ".log"), 4u);
  EXPECT_EQ(log->logStartOffset(), 6 * 30);
  EXPECT_TRUE(fs::exists(fs::path(dir) / "00000000000000000180.log"));

  // Time: age the two oldest remaining segments by an hour.
  struct timeval old[2] = {{::time(nullptr) - 3600, 0}, {::time(nullptr) - 3600, 0}};
  ASSERT_EQ(::utimes((fs::path(dir) / "00000000000000000180.log").c_str(), old), 0);
  ASSERT_EQ(::utimes((fs::path(dir) / "00000000000000000210.log").c_str(), old), 0);
  ASSERT_EQ(log->deleteSegmentsOlderThan(60'000), Err::OK);
  EXPECT_EQ(countFiles(dir, ".log"), 2u);
  EXPECT_EQ(log->logStartOffset(), 8 * 30);

  // The active segment is never deleted, and the start survives a reopen.
  ASSERT_EQ(log->deleteSegmentsBeyond(0), Err::OK);
  EXPECT_EQ(countFiles(dir, ".log"), 1u);
  EXPECT_EQ(log->logStartOffset(), 9 * 30);
  log.reset();
  log = openLog(dir, cfg);
  EXPECT_EQ(log->logStartOffset(), 9 * 30);
  EXPECT_EQ(log->logEndOffset(), 300);
}
