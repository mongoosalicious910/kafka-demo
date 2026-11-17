#include "tests/cluster_fixture.h"

#include <fstream>

using namespace ob;
using namespace obtest;

namespace {

// Hash a partition directory's .log files, to compare replicas byte for byte.
std::string logDigest(const fs::path& partDir) {
  std::vector<fs::path> files;
  for (auto& e : fs::directory_iterator(partDir))
    if (e.path().extension() == ".log") files.push_back(e.path());
  std::sort(files.begin(), files.end());
  uint64_t h = 1469598103934665603ull;
  size_t total = 0;
  for (auto& f : files) {
    std::ifstream in(f, std::ios::binary);
    char buf[64 * 1024];
    while (in.read(buf, sizeof buf) || in.gcount()) {
      for (std::streamsize i = 0; i < in.gcount(); ++i)
        h = (h ^ uint8_t(buf[i])) * 1099511628211ull;
      total += size_t(in.gcount());
      if (!in) break;
    }
  }
  return std::to_string(total) + ":" + std::to_string(h);
}

// 1. acks=all does not return until every in-sync replica holds the record.
TEST_F(Cluster, AcksAllWaitsForEveryReplica) {
  launch(3, "orders", 1, /*minIsr=*/3);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  Producer prod("127.0.0.1", leaderPort());
  ASSERT_EQ(prod.connect(), Err::OK);

  std::vector<RecordMeta> acked;
  ASSERT_EQ(prod.send("orders", std::nullopt, "o1", &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);
  ASSERT_EQ(acked.size(), 1u);

  // The ack has returned, so by definition all three must already have it.
  for (int32_t id = 1; id <= 3; ++id) {
    auto d = describe(id);
    ASSERT_EQ(d.err, Err::OK) << "broker " << id;
    EXPECT_GE(d.value.logEndOffset, 1) << "broker " << id << " acked without the record";
  }
  auto lead = describe(1);
  ASSERT_EQ(lead.err, Err::OK);
  EXPECT_TRUE(lead.value.isLeader);
  EXPECT_EQ(lead.value.isr.size(), 3u);
  EXPECT_GE(lead.value.highWatermark, 1);
}

// 2. A stalled follower leaves the ISR; writes continue. It rejoins on resume.
TEST_F(Cluster, StalledFollowerLeavesIsrThenRejoins) {
  launch(3, "orders", 1, /*minIsr=*/2, /*lagMs=*/700);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  Producer prod("127.0.0.1", leaderPort());
  ASSERT_EQ(prod.connect(), Err::OK);
  ASSERT_EQ(prod.send("orders", std::nullopt, "warm"), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] { return describe(1).value.isr.size() == 3; }));

  pause(3);
  // Keep writing so broker 3 visibly falls behind.
  ASSERT_EQ(prod.send("orders", std::nullopt, "a"), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);

  ASSERT_TRUE(waitFor([&] {
    auto d = describe(1);
    return d.err == Err::OK && d.value.isr.size() == 2;
  })) << "ISR never shrank around the stalled follower";
  auto shrunk = describe(1);
  EXPECT_EQ(shrunk.value.isr, (std::vector<int32_t>{1, 2}));

  // Two in-sync replicas still meets min.insync.replicas, so produce works.
  std::vector<RecordMeta> acked;
  ASSERT_EQ(prod.send("orders", std::nullopt, "during-stall", &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);
  EXPECT_FALSE(acked.empty());

  resume(3);
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(1);
    return d.err == Err::OK && d.value.isr.size() == 3;
  })) << "ISR never expanded after the follower recovered";
}

// 3. Below min.insync.replicas, the leader refuses writes but still serves reads.
TEST_F(Cluster, BelowMinIsrRefusesWritesButStillServesReads) {
  launch(3, "orders", 1, /*minIsr=*/2, /*lagMs=*/700);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  ProducerConfig pc;
  pc.deliveryTimeoutMs = 2000;  // asserting a failure; fail fast
  Producer prod("127.0.0.1", leaderPort(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 5; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "r" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] { return describe(1).value.highWatermark >= 5; }));
  int64_t committed = describe(1).value.highWatermark;

  pause(2);
  pause(3);
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(1);
    return d.err == Err::OK && d.value.isr.size() == 1;
  }, 8000)) << "ISR never shrank to the leader alone";

  // Kafka stops accepting rather than acknowledge a record on one disk.
  Err e = prod.send("orders", std::nullopt, "unsafe");
  if (e == Err::OK) e = prod.flush();
  EXPECT_NE(e, Err::OK) << "leader acknowledged a write with only one copy";

  // Reads up to the high-water mark keep working.
  Consumer cons("127.0.0.1", leaderPort());
  cons.assign("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  int64_t seen = 0;
  for (;;) {
    auto res = cons.poll(300);
    ASSERT_EQ(res.err, Err::OK);
    if (res.value.empty()) break;
    seen += int64_t(res.value.size());
  }
  EXPECT_EQ(seen, committed);
  resume(2);
  resume(3);
}

// 4. A consumer never observes an offset above the reported high-water mark.
TEST_F(Cluster, ConsumerNeverReadsAboveHighWaterMark) {
  launch(3, "orders", 1, /*minIsr=*/2, /*lagMs=*/5000);
  Producer prod("127.0.0.1", leaderPort());
  ASSERT_EQ(prod.connect(), Err::OK);
  Consumer cons("127.0.0.1", leaderPort());
  cons.assign("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);

  pause(3);  // one replica lagging, so hw trails LEO
  for (int round = 0; round < 25; ++round) {
    for (int i = 0; i < 20; ++i)
      ASSERT_EQ(prod.send("orders", std::nullopt, "v" + std::to_string(i)), Err::OK);
    (void)prod.flush();
    auto res = cons.poll(50);
    ASSERT_NE(res.err, Err::INVALID_BATCH);
    if (res.err != Err::OK) continue;
    auto d = describe(1);
    ASSERT_EQ(d.err, Err::OK);
    for (auto& rec : res.value)
      ASSERT_LT(rec.offset, d.value.highWatermark)
          << "served offset " << rec.offset << " at or above hw " << d.value.highWatermark;
    ASSERT_LE(d.value.highWatermark, d.value.logEndOffset);
  }
  resume(3);
}

// 5. All replicas agree byte for byte below the high-water mark (I4).
TEST_F(Cluster, ReplicasAreByteIdentical) {
  launch(3, "orders", 1, /*minIsr=*/2, /*lagMs=*/5000);
  Producer prod("127.0.0.1", leaderPort());
  ASSERT_EQ(prod.connect(), Err::OK);
  constexpr int kRecords = 10000;
  for (int i = 0; i < kRecords; ++i)
    ASSERT_EQ(prod.send("orders", "k" + std::to_string(i % 50),
                        "order-payload-" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);

  ASSERT_TRUE(waitFor([&] {
    for (int32_t id = 1; id <= 3; ++id) {
      auto d = describe(id);
      if (d.err != Err::OK || d.value.logEndOffset < kRecords) return false;
    }
    return true;
  }, 30000)) << "replicas never caught up to " << kRecords;

  auto d1 = describe(1);
  ASSERT_EQ(d1.err, Err::OK);
  EXPECT_EQ(d1.value.logEndOffset, kRecords);
  EXPECT_EQ(d1.value.highWatermark, kRecords);

  std::string a = logDigest(node(1).dir / "orders-0");
  std::string b = logDigest(node(2).dir / "orders-0");
  std::string c = logDigest(node(3).dir / "orders-0");
  EXPECT_EQ(a, b) << "broker 1 and 2 logs differ";
  EXPECT_EQ(a, c) << "broker 1 and 3 logs differ";
}

// Leadership is spread, and a produce to a follower is refused rather than
// silently accepted.
TEST_F(Cluster, ProduceToFollowerIsRejected) {
  launch(3, "orders", 3, /*minIsr=*/2);
  // Leadership is granted by the controller, not assumed at startup.
  ASSERT_TRUE(waitFor([&] { return currentLeader(0) == 1; }, 10000));
  auto onB1 = describe(1, 0);
  ASSERT_EQ(onB1.err, Err::OK);
  EXPECT_TRUE(onB1.value.isLeader);
  auto onB2 = describe(2, 0);
  ASSERT_EQ(onB2.err, Err::OK);
  EXPECT_FALSE(onB2.value.isLeader) << "two brokers both think they lead orders-0";

  // Talk to broker 2 about partition 0, which broker 1 leads.
  Conn raw;
  ASSERT_EQ(raw.connect("127.0.0.1", portOf(2)), Err::OK);
  RecordBatch rb;
  rb.records.push_back(Record{std::nullopt, "misrouted"});
  auto bytes = encode(rb);
  Writer w;
  w.put<int16_t>(-1);
  w.put<int32_t>(5000);
  w.putStr("orders");
  w.put<int32_t>(0);
  w.putBytes(bytes.data(), bytes.size());
  auto res = raw.call(Api::Produce, w.buf, 5000);
  ASSERT_EQ(res.err, Err::OK);
  Reader r(res.value.data(), res.value.size());
  EXPECT_EQ(Code(r.get<int16_t>()), Code::NotLeaderOrFollower);
}

}  // namespace
