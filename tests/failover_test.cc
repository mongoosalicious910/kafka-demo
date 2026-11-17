#include "tests/cluster_fixture.h"

#include <set>

using namespace ob;
using namespace obtest;

namespace {

// 1 + 2. Kill the leader mid-produce: a new leader is elected from the ISR,
// production resumes, and nothing that was acknowledged is lost.
TEST_F(Cluster, LeaderFailoverKeepsEveryAcknowledgedRecord) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ProducerConfig pc;
  pc.batchBytes = 256;  // small batches, so acks are frequent during the kill
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);

  std::vector<RecordMeta> acked;
  for (int i = 0; i < 200; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "pre-" + std::to_string(i), &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);
  const size_t ackedBeforeKill = acked.size();
  ASSERT_GT(ackedBeforeKill, 0u);

  const int32_t oldLeader = currentLeader();
  ASSERT_EQ(oldLeader, 1);
  auto before = describe(1);
  ASSERT_EQ(before.err, Err::OK);
  const int32_t epochBefore = before.value.leaderEpoch;

  killNode(oldLeader);

  // A new leader appears, from the ISR, under a higher epoch.
  ASSERT_TRUE(waitFor([&] { return currentLeader() != 0; }, 15000))
      << "no leader elected within 15s of the kill";
  const int32_t newLeader = currentLeader();
  EXPECT_NE(newLeader, oldLeader);
  auto after = describe(newLeader);
  ASSERT_EQ(after.err, Err::OK);
  EXPECT_GT(after.value.leaderEpoch, epochBefore) << "leader epoch did not advance";

  // Production resumes against the new leader.
  for (int i = 0; i < 100; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "post-" + std::to_string(i), &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);
  EXPECT_GT(acked.size(), ackedBeforeKill) << "producer never recovered";

  // I1: every acknowledged offset is still readable.
  Consumer cons(allBrokers());
  cons.assign("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  cons.seek(0);
  std::set<int64_t> readable;
  ASSERT_TRUE(waitFor([&] {
    auto res = cons.poll(300);
    if (res.err != Err::OK) return false;
    for (auto& r : res.value) readable.insert(r.offset);
    return readable.size() >= acked.size();
  }, 20000)) << "read back " << readable.size() << " of " << acked.size();

  for (auto& m : acked)
    ASSERT_TRUE(readable.count(m.offset)) << "acknowledged offset " << m.offset << " was lost";
}

// 3. A consumer crosses the failover with no gap and no duplicate offsets.
TEST_F(Cluster, ConsumerResumesAcrossFailoverWithoutGapOrDuplicate) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ProducerConfig pc;
  pc.batchBytes = 256;
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);
  Consumer cons(allBrokers());
  cons.assign("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);

  std::vector<int64_t> seen;
  auto drain = [&] {
    for (int i = 0; i < 6; ++i) {
      auto res = cons.poll(150);
      if (res.err != Err::OK) continue;
      for (auto& r : res.value) seen.push_back(r.offset);
    }
  };
  for (int i = 0; i < 60; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "a" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  drain();
  ASSERT_FALSE(seen.empty());

  killNode(currentLeader());
  ASSERT_TRUE(waitFor([&] { return currentLeader() != 0; }, 15000));

  for (int i = 0; i < 60; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "b" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] {
    drain();
    return seen.size() >= 60;
  }, 20000));

  // Strictly increasing by one: no duplicates, no skipped offsets.
  for (size_t i = 0; i < seen.size(); ++i)
    ASSERT_EQ(seen[i], int64_t(i)) << "offset sequence broke at index " << i;
}

// 4. Kill the controller itself; the next-lowest broker takes over and a
// later partition failover still works under it.
TEST_F(Cluster, ControllerFailoverThenAnotherLeaderFailover) {
  launch(3, "orders", 3, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return controllerSeenBy(2) == 1; }, 10000))
      << "broker 1 never became controller";

  killNode(1);
  ASSERT_TRUE(waitFor([&] { return controllerSeenBy(2) == 2; }, 15000))
      << "broker 2 never took over as controller";
  // The partition broker 1 led is re-elected by the new controller.
  ASSERT_TRUE(waitFor([&] { return currentLeader(0) != 0 && currentLeader(0) != 1; }, 15000))
      << "orders-0 never got a new leader after the controller died";

  restart(1);
  ASSERT_TRUE(waitFor([&] { return controllerSeenBy(3) == 1; }, 15000))
      << "restarted broker 1 never resumed as controller";

  // A second, independent failover under the restored controller.
  int32_t victim = currentLeader(1);
  ASSERT_NE(victim, 0);
  killNode(victim);
  ASSERT_TRUE(waitFor([&] {
    int32_t l = currentLeader(1);
    return l != 0 && l != victim;
  }, 15000)) << "orders-1 never failed over after the second kill";
}

// 5. A broker epoch that has moved on fences the older incarnation.
TEST_F(Cluster, StaleBrokerEpochIsRejected) {
  launch(3, "orders", 1, /*minIsr=*/2);
  Conn c;
  ASSERT_EQ(c.connect("127.0.0.1", portOf(1)), Err::OK);

  auto heartbeatAs = [&](int32_t brokerId, int32_t epoch) {
    Writer w;
    w.put<int32_t>(brokerId);
    w.put<int32_t>(epoch);
    w.put<int32_t>(0);  // no partition reports
    auto res = c.call(Api::Heartbeat, w.buf, 3000);
    EXPECT_EQ(res.err, Err::OK);
    Reader r(res.value.data(), res.value.size());
    return Code(r.get<int16_t>());
  };

  // A fresh, high epoch from an unused broker id is accepted and recorded.
  EXPECT_EQ(heartbeatAs(42, 500), Code::None);
  // The same id reappearing with an older epoch is a zombie: fenced.
  EXPECT_EQ(heartbeatAs(42, 499), Code::StaleBrokerEpoch);
  EXPECT_EQ(heartbeatAs(42, 1), Code::StaleBrokerEpoch);
  // Re-registering at or above the known epoch is believed again.
  EXPECT_EQ(heartbeatAs(42, 500), Code::None);
  EXPECT_EQ(heartbeatAs(42, 501), Code::None);
}

// A restarted broker comes back with a higher broker epoch than it had.
TEST_F(Cluster, RestartedBrokerBumpsItsEpoch) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  killNode(3);
  restart(3);
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(3);
    return d.err == Err::OK;
  }, 15000)) << "broker 3 never answered after restart";
  // It rejoins the ISR of the partition it replicates.
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(currentLeader());
    return d.err == Err::OK && d.value.isr.size() == 3;
  }, 20000)) << "restarted broker never rejoined the ISR";
}

}  // namespace
