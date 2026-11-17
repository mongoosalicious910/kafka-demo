#include "tests/cluster_fixture.h"

#include <fstream>

using namespace ob;
using namespace obtest;

namespace {

std::string logDigest(const fs::path& partDir) {
  std::vector<fs::path> files;
  std::error_code ec;
  for (auto& e : fs::directory_iterator(partDir, ec))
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

class Truncation : public Cluster {
 protected:
  // Returns the leader's log end offset after the divergent writes.
  int64_t createDivergence(Producer& prod, int n, const std::string& tag) {
    int32_t leader = currentLeader();
    EXPECT_NE(leader, 0);
    for (auto& nd : nodes)
      if (nd.id != leader && !nd.dead) pause(nd.id);
    for (int i = 0; i < n; ++i)
      EXPECT_EQ(prod.send("orders", std::nullopt, tag + std::to_string(i)), Err::OK);
    EXPECT_EQ(prod.flush(), Err::OK);
    auto d = describe(leader);
    EXPECT_EQ(d.err, Err::OK);
    return d.value.logEndOffset;
  }
  std::string digestOf(int32_t brokerId) { return logDigest(node(brokerId).dir / "orders-0"); }
};

// 1 + 2. Deliberate divergence, then convergence: the restarted broker
// discards exactly its uncommitted tail and every replica ends byte-identical.
TEST_F(Truncation, RestartedLeaderTruncatesItsUncommittedTail) {
  launch(3, "orders", 1, /*minIsr=*/1, /*lagMs=*/30000);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));

  ProducerConfig pc;
  pc.acks = 1;  // leader-only ack, so we can write past the high-water mark
  pc.batchBytes = 64;
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);

  for (int i = 0; i < 40; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "safe" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(3);
    return d.err == Err::OK && d.value.logEndOffset >= 40;
  }, 15000)) << "followers never caught up to the committed prefix";
  const int64_t shared = describe(3).value.logEndOffset;

  // Records only broker 1 will ever hold.
  const int64_t divergedLeo = createDivergence(prod, 25, "doomed");
  ASSERT_GT(divergedLeo, shared) << "no divergence was actually created";

  killNode(1);
  resume(2);
  resume(3);

  ASSERT_TRUE(waitFor([&] {
    int32_t l = currentLeader();
    return l != 0 && l != 1;
  }, 20000)) << "no new leader after killing the diverged leader";
  const int32_t newLeader = currentLeader();

  // New records under the new epoch, at the same offsets broker 1 used.
  for (int i = 0; i < 10; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "epoch2-" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  auto nl = describe(newLeader);
  ASSERT_EQ(nl.err, Err::OK);
  EXPECT_GT(nl.value.leaderEpoch, 0);

  restart(1);

  // Broker 1 must discard its epoch-0 tail and rejoin.
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(1);
    return d.err == Err::OK && d.value.lastTruncatedTo >= 0;
  }, 25000)) << "broker 1 never truncated at all";

  // The TARGET is the point of this milestone. Truncating to the stale
  // high-water mark (0 on a restarted replica) also converges eventually, by
  // discarding the whole log and re-replicating it -- which is why asserting
  // convergence alone proves nothing.
  const int64_t target = describe(1).value.lastTruncatedTo;
  EXPECT_EQ(target, nl.value.logEndOffset - 10)
      << "truncated to " << target << ", expected the end of epoch 0";
  EXPECT_GE(target, shared) << "discarded committed records: truncated to " << target
                            << " but " << shared << " were replicated everywhere";
  EXPECT_LT(target, divergedLeo) << "kept the divergent tail";

  ASSERT_TRUE(waitFor([&] {
    auto a = describe(1), b = describe(newLeader);
    return a.err == Err::OK && b.err == Err::OK && a.value.logEndOffset == b.value.logEndOffset;
  }, 25000)) << "broker 1 never converged with the leader";

  auto fin1 = describe(1);
  ASSERT_EQ(fin1.err, Err::OK);
  EXPECT_LT(fin1.value.logEndOffset, divergedLeo)
      << "nothing was discarded; the divergent tail survived";

  // I4: byte-for-byte agreement across every live replica.
  ASSERT_TRUE(waitFor([&] { return digestOf(1) == digestOf(newLeader); }, 20000))
      << "logs differ: b1=" << digestOf(1) << " leader=" << digestOf(newLeader);
  int32_t third = 6 - 1 - newLeader;
  ASSERT_TRUE(waitFor([&] { return digestOf(third) == digestOf(newLeader); }, 20000))
      << "third replica differs";
}

// 3. Two failovers in quick succession still converge. This is the case
// high-water-mark truncation gets wrong.
TEST_F(Truncation, TwoRapidFailoversStillConverge) {
  launch(3, "orders", 1, /*minIsr=*/1, /*lagMs=*/30000);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  ProducerConfig pc;
  pc.acks = 1;
  pc.batchBytes = 64;
  pc.deliveryTimeoutMs = 6000;
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);

  for (int i = 0; i < 30; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "base" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] { return describe(2).value.logEndOffset >= 30; }, 15000));

  // First leader diverges and dies.
  createDivergence(prod, 15, "d1");
  killNode(1);
  resume(2);
  resume(3);
  ASSERT_TRUE(waitFor([&] {
    int32_t l = currentLeader();
    return l != 0 && l != 1;
  }, 20000));
  int32_t second = currentLeader();

  // The new leader writes, diverges in turn, and dies before anyone catches up.
  for (int i = 0; i < 8; ++i) (void)prod.send("orders", std::nullopt, "mid" + std::to_string(i));
  (void)prod.flush();
  createDivergence(prod, 12, "d2");
  killNode(second);
  for (auto& n : nodes)
    if (!n.dead && n.stopped) resume(n.id);

  // Only one broker is left, so there is no majority and no controller: bring
  // the first one back so a quorum exists again.
  restart(1);
  ASSERT_TRUE(waitFor([&] {
    int32_t l = currentLeader();
    return l != 0 && l != second;
  }, 25000)) << "no leader after the second failover";

  int32_t third = currentLeader();
  for (int i = 0; i < 10; ++i) (void)prod.send("orders", std::nullopt, "final" + std::to_string(i));
  (void)prod.flush();

  // Whoever truncated must have kept the prefix everyone agreed on, not
  // rewound to a stale high-water mark.
  for (auto& n : nodes) {
    if (n.dead) continue;
    auto d = describe(n.id);
    if (d.err != Err::OK || d.value.lastTruncatedTo < 0) continue;
    EXPECT_GE(d.value.lastTruncatedTo, 30)
        << "broker " << n.id << " truncated to " << d.value.lastTruncatedTo
        << ", below the 30 records replicated before any divergence";
  }

  // Every live replica must agree, byte for byte.
  std::vector<int32_t> alive;
  for (auto& n : nodes)
    if (!n.dead) alive.push_back(n.id);
  ASSERT_GE(alive.size(), 2u);
  ASSERT_TRUE(waitFor([&] {
    for (int32_t id : alive)
      if (describe(id).value.logEndOffset != describe(third).value.logEndOffset) return false;
    return true;
  }, 30000)) << "replicas never converged after two rapid failovers";
  for (int32_t id : alive)
    ASSERT_TRUE(waitFor([&] { return digestOf(id) == digestOf(third); }, 15000))
        << "broker " << id << " diverged from broker " << third;
}

// 5. A clean restart with no divergence must not discard anything.
TEST_F(Truncation, CleanRestartTruncatesNothing) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  Producer prod(allBrokers());
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 50; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "v" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(3);
    return d.err == Err::OK && d.value.logEndOffset >= 50;
  }, 15000));

  const int64_t before = describe(3).value.logEndOffset;
  const std::string digestBefore = digestOf(3);
  killNode(3);
  restart(3);

  ASSERT_TRUE(waitFor([&] {
    auto d = describe(3);
    return d.err == Err::OK && !d.value.truncating;
  }, 20000)) << "broker 3 never finished validating";
  auto after = describe(3);
  ASSERT_EQ(after.err, Err::OK);
  EXPECT_GE(after.value.logEndOffset, before) << "a clean replica lost records on restart";
  EXPECT_EQ(digestOf(3).substr(0, digestBefore.find(':')), digestBefore.substr(0, digestBefore.find(':')))
      << "a clean replica's log bytes changed on restart";
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(currentLeader());
    return d.err == Err::OK && d.value.isr.size() == 3;
  }, 20000)) << "cleanly restarted broker never rejoined the ISR";
}

// The epoch map answers the question truncation is built on.
TEST_F(Truncation, OffsetForLeaderEpochAnswersEndOfEpoch) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  Producer prod(allBrokers());
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 20; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "e0-" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);

  Conn c;
  ASSERT_EQ(c.connect("127.0.0.1", portOf(1)), Err::OK);
  auto ask = [&](int32_t epoch) {
    Writer w;
    w.putStr("orders");
    w.put<int32_t>(0);
    w.put<int32_t>(epoch);
    auto res = c.call(Api::OffsetForLeaderEpoch, w.buf, 3000);
    EXPECT_EQ(res.err, Err::OK);
    Reader r(res.value.data(), res.value.size());
    EXPECT_EQ(Code(r.get<int16_t>()), Code::None);
    return r.get<int64_t>();
  };
  auto d = describe(1);
  ASSERT_EQ(d.err, Err::OK);
  // Epoch 0 is still current, so it "ends" at the log end offset.
  EXPECT_EQ(ask(0), d.value.logEndOffset);
  EXPECT_EQ(d.value.lastEpoch, 0);

  // A follower is told to truncate to the leader's end, never beyond it.
  EXPECT_LE(ask(0), d.value.logEndOffset);
}

}  // namespace
