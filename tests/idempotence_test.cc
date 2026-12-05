#include "tests/cluster_fixture.h"

using namespace ob;
using namespace obtest;

namespace {

// Tell a broker to swallow its next N produce responses. The write still
// happens; only the reply is lost, which is exactly what the producer cannot
// distinguish from a failed write.
void dropNextProduceResponses(int32_t port, int32_t n) {
  Conn c;
  ASSERT_EQ(c.connect("127.0.0.1", port), Err::OK);
  Writer w;
  w.put<int32_t>(int32_t(Fault::DropProduceResponse));
  w.put<int32_t>(n);
  auto res = c.call(Api::FaultInject, w.buf, 3000);
  ASSERT_EQ(res.err, Err::OK);
  Reader r(res.value.data(), res.value.size());
  ASSERT_EQ(Code(r.get<int16_t>()), Code::None);
}

// 1. A lost acknowledgement produces a retry, and the retry appends nothing.
TEST_F(Cluster, LostAckRetryIsDeduplicated) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  ProducerConfig pc;
  pc.batchBytes = 1;        // one record per batch, so the drop hits a whole batch
  pc.timeoutMs = 1200;      // notice the lost response quickly
  pc.deliveryTimeoutMs = 15000;
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);
  ASSERT_GE(prod.producerId(), 0) << "producer never obtained an id";

  std::vector<RecordMeta> acked;
  for (int i = 0; i < 5; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "before" + std::to_string(i), &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);
  const int64_t leoBefore = describe(1).value.logEndOffset;
  ASSERT_EQ(leoBefore, 5);

  dropNextProduceResponses(portOf(1), 1);
  std::vector<RecordMeta> one;
  ASSERT_EQ(prod.send("orders", std::nullopt, "lost-ack", &one), Err::OK);
  ASSERT_EQ(prod.flush(&one), Err::OK) << "producer never recovered from the lost ack";
  ASSERT_EQ(one.size(), 1u);

  // Exactly ONE new record, despite the producer having sent it twice.
  auto d = describe(1);
  ASSERT_EQ(d.err, Err::OK);
  EXPECT_EQ(d.value.logEndOffset, leoBefore + 1)
      << "the retry was appended again; log grew by "
      << (d.value.logEndOffset - leoBefore);
  EXPECT_EQ(one[0].offset, leoBefore) << "retry reported a different offset than the original";

  // And the payload appears exactly once on the wire.
  Consumer cons(allBrokers());
  cons.assign("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  cons.seek(0);
  int seen = 0, total = 0;
  ASSERT_TRUE(waitFor([&] {
    auto res = cons.poll(300);
    if (res.err != Err::OK) return false;
    for (auto& rec : res.value) {
      ++total;
      if (rec.value == "lost-ack") ++seen;
    }
    return total >= 6;
  }, 15000));
  EXPECT_EQ(seen, 1) << "the record appears " << seen << " times";
}

// 2. The retry lands on a NEW leader after a failover and is still recognised,
// because dedupe state is rebuilt from the replicated log.
TEST_F(Cluster, DedupeSurvivesFailover) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  ProducerConfig pc;
  pc.batchBytes = 1;
  pc.timeoutMs = 1200;
  pc.deliveryTimeoutMs = 20000;
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 4; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "seed" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);

  // Write a batch whose response is swallowed, then wait for it to replicate.
  dropNextProduceResponses(portOf(1), 1);
  (void)prod.send("orders", std::nullopt, "orphan");
  (void)prod.flush();
  ASSERT_TRUE(waitFor([&] {
    auto d = describe(2);
    return d.err == Err::OK && d.value.logEndOffset >= 5;
  }, 15000)) << "the orphaned write never replicated";
  const int64_t leoBefore = describe(2).value.logEndOffset;

  killNode(1);
  ASSERT_TRUE(waitFor([&] {
    int32_t l = currentLeader();
    return l != 0 && l != 1;
  }, 20000));
  const int32_t newLeader = currentLeader();

  // The producer retries the identical batch against the new leader.
  std::vector<RecordMeta> acked;
  ASSERT_EQ(prod.send("orders", std::nullopt, "after-failover", &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);

  auto d = describe(newLeader);
  ASSERT_EQ(d.err, Err::OK);
  Consumer cons(allBrokers());
  cons.assign("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  cons.seek(0);
  int orphans = 0, total = 0;
  ASSERT_TRUE(waitFor([&] {
    auto res = cons.poll(300);
    if (res.err != Err::OK) return false;
    for (auto& rec : res.value) {
      ++total;
      if (rec.value == "orphan") ++orphans;
    }
    return total >= int(leoBefore);
  }, 20000));
  EXPECT_EQ(orphans, 1) << "the orphaned record appears " << orphans
                        << " times after the failover";
}

// 2b. An acks=all batch that timed out is still uncommitted. Its retry is a
// duplicate, but must NOT be confirmed until the ISR has it (I1): otherwise
// killing the leader loses a record the producer was told was safe.
TEST_F(Cluster, RetryOfUncommittedBatchIsNotConfirmedEarly) {
  launch(3, "orders", 1, /*minIsr=*/2, /*lagMs=*/30000);  // followers stay in the ISR
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  ProducerConfig pc;
  pc.timeoutMs = 400;
  pc.deliveryTimeoutMs = 3000;  // several retries, all while the followers are frozen
  Producer prod(allBrokers(), pc);
  ASSERT_EQ(prod.connect(), Err::OK);

  pause(2);
  pause(3);
  std::vector<RecordMeta> acked;
  ASSERT_EQ(prod.send("orders", std::nullopt, "only-on-leader", &acked), Err::OK);
  EXPECT_NE(prod.flush(&acked), Err::OK) << "confirmed a record only the leader holds";
  EXPECT_TRUE(acked.empty());
  auto d = describe(1);
  ASSERT_EQ(d.err, Err::OK);
  EXPECT_EQ(d.value.highWatermark, 0);
  resume(2);
  resume(3);
}

// 3. Two producers interleaving on one partition keep independent sequences.
TEST_F(Cluster, ConcurrentProducersHaveIndependentSequences) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  ProducerConfig pc;
  pc.batchBytes = 1;
  Producer a(allBrokers(), pc), b(allBrokers(), pc);
  ASSERT_EQ(a.connect(), Err::OK);
  ASSERT_EQ(b.connect(), Err::OK);
  EXPECT_NE(a.producerId(), b.producerId()) << "two producers got the same id";

  for (int i = 0; i < 10; ++i) {
    ASSERT_EQ(a.send("orders", std::nullopt, "a" + std::to_string(i)), Err::OK);
    ASSERT_EQ(a.flush(), Err::OK);
    ASSERT_EQ(b.send("orders", std::nullopt, "b" + std::to_string(i)), Err::OK);
    ASSERT_EQ(b.flush(), Err::OK);
  }
  auto d = describe(1);
  ASSERT_EQ(d.err, Err::OK);
  EXPECT_EQ(d.value.logEndOffset, 20) << "interleaved producers lost or duplicated records";
}

// 4. A gap in the sequence is rejected and nothing is written.
TEST_F(Cluster, SequenceGapIsRejected) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  Conn c;
  ASSERT_EQ(c.connect("127.0.0.1", portOf(1)), Err::OK);

  Writer init;
  auto ir = c.call(Api::InitProducerId, init.buf, 3000);
  ASSERT_EQ(ir.err, Err::OK);
  Reader irr(ir.value.data(), ir.value.size());
  ASSERT_EQ(Code(irr.get<int16_t>()), Code::None);
  const int64_t pid = irr.get<int64_t>();
  const int16_t pepoch = irr.get<int16_t>();

  auto sendSeq = [&](int32_t seq, const std::string& val) {
    RecordBatch rb;
    rb.producerId = pid;
    rb.producerEpoch = pepoch;
    rb.baseSequence = seq;
    rb.records.push_back(Record{std::nullopt, val});
    auto bytes = encode(rb);
    Writer w;
    w.put<int16_t>(-1);
    w.put<int32_t>(5000);
    w.putStr("orders");
    w.put<int32_t>(0);
    w.putBytes(bytes.data(), bytes.size());
    auto res = c.call(Api::Produce, w.buf, 5000);
    EXPECT_EQ(res.err, Err::OK);
    Reader r(res.value.data(), res.value.size());
    return Code(r.get<int16_t>());
  };

  EXPECT_EQ(sendSeq(0, "s0"), Code::None);
  EXPECT_EQ(sendSeq(1, "s1"), Code::None);
  ASSERT_TRUE(waitFor([&] { return describe(1).value.logEndOffset == 2; }, 5000));

  // Skip sequence 2.
  EXPECT_EQ(sendSeq(5, "gap"), Code::OutOfOrderSequence);
  EXPECT_EQ(describe(1).value.logEndOffset, 2) << "an out-of-order batch was appended";

  // Resending sequence 1 is recognised as the duplicate it is.
  EXPECT_EQ(sendSeq(1, "s1"), Code::None);
  EXPECT_EQ(describe(1).value.logEndOffset, 2) << "a duplicate was appended";

  // And the sequence continues normally afterwards.
  EXPECT_EQ(sendSeq(2, "s2"), Code::None);
  ASSERT_TRUE(waitFor([&] { return describe(1).value.logEndOffset == 3; }, 5000));
}

// 5. A restarted producer gets a new id and starts over at sequence 0.
TEST_F(Cluster, RestartedProducerGetsFreshIdentity) {
  launch(3, "orders", 1, /*minIsr=*/2);
  ASSERT_TRUE(waitFor([&] { return currentLeader() == 1; }, 10000));
  int64_t firstPid = -1;
  {
    Producer p(allBrokers());
    ASSERT_EQ(p.connect(), Err::OK);
    firstPid = p.producerId();
    for (int i = 0; i < 3; ++i)
      ASSERT_EQ(p.send("orders", std::nullopt, "old" + std::to_string(i)), Err::OK);
    ASSERT_EQ(p.flush(), Err::OK);
  }
  Producer p2(allBrokers());
  ASSERT_EQ(p2.connect(), Err::OK);
  EXPECT_NE(p2.producerId(), firstPid) << "a restarted producer reused its old id";
  for (int i = 0; i < 3; ++i)
    ASSERT_EQ(p2.send("orders", std::nullopt, "new" + std::to_string(i)), Err::OK);
  ASSERT_EQ(p2.flush(), Err::OK);
  ASSERT_TRUE(waitFor([&] { return describe(1).value.logEndOffset == 6; }, 10000))
      << "records from the new incarnation were rejected";
}

}  // namespace
