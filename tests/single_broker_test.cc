#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <thread>

#include "broker/cluster.h"
#include "broker/server.h"
#include "client/client.h"

namespace fs = std::filesystem;
using namespace ob;
using namespace std::chrono;

namespace {

// Wait for a condition instead of sleeping. Returns false on timeout.
template <class F>
bool waitFor(F pred, int timeoutMs = 5000) {
  auto deadline = steady_clock::now() + milliseconds(timeoutMs);
  while (steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(microseconds(200));
  }
  return pred();
}

class BrokerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir = fs::temp_directory_path() /
          ("ob-m2-" + std::to_string(::getpid()) + "-" + std::to_string(++seq));
    fs::create_directories(dir);
  }
  // A one-broker cluster: it leads every partition and is its own ISR, so
  // records commit on append and milestone 2 behaviour is unchanged.
  void start(const std::string& topic, int32_t parts) {
    std::string text = "broker 1 127.0.0.1 0\ntopic " + topic + " " + std::to_string(parts) + "\n";
    for (int32_t i = 0; i < parts; ++i)
      text += "partition " + topic + " " + std::to_string(i) + " leader 1 replicas 1\n";
    auto cc = ClusterConfig::parse(text);
    ASSERT_EQ(cc.err, Err::OK);
    BrokerConfig bc;
    bc.minInsyncReplicas = 1;
    broker = std::make_unique<Broker>(1, dir.string(), std::move(cc.value), bc);
    ASSERT_EQ(broker->openPartitions(), Err::OK);
    server = std::make_unique<Server>(*broker);
    ASSERT_EQ(server->listenOn(0), Err::OK);
    ASSERT_EQ(server->start(), Err::OK);
    port = server->port();
    // Leadership is granted by the controller, not assumed at construction.
    for (int i = 0; i < 2000 && !broker->partition(topic, 0)->isLeader(); ++i)
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    ASSERT_TRUE(broker->partition(topic, 0)->isLeader()) << "never took leadership";
  }
  void TearDown() override {
    server.reset();
    broker.reset();
    std::error_code ec;
    fs::remove_all(dir, ec);
  }
  Producer makeProducer(ProducerConfig cfg = {}) { return Producer("127.0.0.1", port, cfg); }
  Consumer makeConsumer(const std::string& t, int32_t p) {
    Consumer c("127.0.0.1", port);
    c.assign(t, p);
    return c;
  }
  fs::path dir;
  std::unique_ptr<Broker> broker;
  std::unique_ptr<Server> server;
  int32_t port = 0;
  static int seq;
};
int BrokerTest::seq = 0;

// 1. Produce across 3 partitions, read every record back in per-partition order.
TEST_F(BrokerTest, ProduceAndConsumeAcrossPartitions) {
  start("orders", 3);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);

  std::vector<RecordMeta> acked;
  for (int i = 0; i < 1000; ++i)
    ASSERT_EQ(prod.send("orders", "cust-" + std::to_string(i % 37),
                        "order-" + std::to_string(i), &acked), Err::OK);
  ASSERT_EQ(prod.flush(&acked), Err::OK);
  EXPECT_EQ(acked.size(), 1000u);

  int total = 0;
  for (int32_t p = 0; p < 3; ++p) {
    auto cons = makeConsumer("orders", p);
    ASSERT_EQ(cons.connect(), Err::OK);
    int64_t expect = 0;
    for (;;) {
      auto res = cons.poll(200);
      ASSERT_EQ(res.err, Err::OK);
      if (res.value.empty()) break;
      for (auto& rec : res.value) {
        EXPECT_EQ(rec.offset, expect++) << "partition " << p << " out of order";
        ++total;
      }
    }
  }
  EXPECT_EQ(total, 1000);
}

// Same key always lands on the same partition, and never via std::hash.
TEST_F(BrokerTest, KeyRoutingIsStable) {
  start("orders", 3);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 200; ++i) {
    std::string k = "cust-" + std::to_string(i);
    EXPECT_EQ(prod.partitionFor("orders", k), prod.partitionFor("orders", k));
    EXPECT_EQ(prod.partitionFor("orders", k), partitionForKey(k, 3));
  }
  // murmur2 vectors, cross-checked against an independent implementation of
  // Kafka's algorithm. These pin the wire-visible key -> partition mapping.
  EXPECT_EQ(murmur2(""), 275646681);
  EXPECT_EQ(murmur2("a"), -1563381124);
  EXPECT_EQ(murmur2("cust-42"), 1534714832);
  EXPECT_EQ(murmur2("hello"), 2132663229);
  EXPECT_EQ(murmur2("orders-key-1234"), -296727742);
}

// 2. Two consumers on one partition, different offsets, neither disturbs the other.
TEST_F(BrokerTest, ConsumersDoNotAffectEachOther) {
  start("orders", 1);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 50; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "v" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);

  auto a = makeConsumer("orders", 0);
  auto b = makeConsumer("orders", 0);
  ASSERT_EQ(a.connect(), Err::OK);
  ASSERT_EQ(b.connect(), Err::OK);

  auto r1 = a.poll(200);
  ASSERT_EQ(r1.err, Err::OK);
  ASSERT_FALSE(r1.value.empty());
  EXPECT_GT(a.position(), 0);
  EXPECT_EQ(b.position(), 0) << "one consumer moved another's position";

  b.seek(25);
  auto r2 = b.poll(200);
  ASSERT_EQ(r2.err, Err::OK);
  ASSERT_FALSE(r2.value.empty());
  EXPECT_EQ(r2.value.front().offset, 25);

  // A reads the whole stream regardless of what B did.
  a.seek(0);
  int64_t n = 0;
  for (;;) {
    auto res = a.poll(200);
    ASSERT_EQ(res.err, Err::OK);
    if (res.value.empty()) break;
    n += int64_t(res.value.size());
  }
  EXPECT_EQ(n, 50);
}

// 3. Replay re-reads everything and does not change the log.
TEST_F(BrokerTest, ReplayLeavesLogUnchanged) {
  start("orders", 1);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);
  for (int i = 0; i < 40; ++i)
    ASSERT_EQ(prod.send("orders", std::nullopt, "v" + std::to_string(i)), Err::OK);
  ASSERT_EQ(prod.flush(), Err::OK);

  auto cons = makeConsumer("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  std::vector<std::string> first;
  for (;;) {
    auto res = cons.poll(200);
    ASSERT_EQ(res.err, Err::OK);
    if (res.value.empty()) break;
    for (auto& r : res.value) first.push_back(r.value);
  }
  ASSERT_EQ(first.size(), 40u);
  int64_t leoAfterFirst = broker->partition("orders", 0)->log().logEndOffset();

  cons.seek(0);
  std::vector<std::string> second;
  for (;;) {
    auto res = cons.poll(200);
    ASSERT_EQ(res.err, Err::OK);
    if (res.value.empty()) break;
    for (auto& r : res.value) second.push_back(r.value);
  }
  EXPECT_EQ(first, second);
  EXPECT_EQ(broker->partition("orders", 0)->log().logEndOffset(), leoAfterFirst)
      << "reading changed the log";

  auto earliest = cons.listOffset(kEarliest);
  ASSERT_EQ(earliest.err, Err::OK);
  EXPECT_EQ(earliest.value, 0);
}

// 4. A parked fetch wakes promptly on produce, and does not spin.
TEST_F(BrokerTest, LongPollWakesOnProduceWithoutSpinning) {
  start("orders", 1);
  auto setup = makeProducer();
  ASSERT_EQ(setup.connect(), Err::OK);

  std::atomic<int64_t> wokeAtUs{0};
  std::atomic<bool> gotRecord{false};
  int64_t fetchesWhileWaiting = 0;
  auto cons = std::make_unique<Consumer>("127.0.0.1", port);
  cons->assign("orders", 0);
  ASSERT_EQ(cons->connect(), Err::OK);

  std::thread reader([&] {
    auto res = cons->poll(5000);
    wokeAtUs = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
    if (res.err == Err::OK && res.value.size() == 1 && res.value[0].value == "late")
      gotRecord = true;
  });

  // Wait until the broker has actually parked it, rather than sleeping.
  ASSERT_TRUE(waitFor([&] { return broker->parkedCount() == 1; }))
      << "fetch never parked; long poll is not wired into the fetch path";
  fetchesWhileWaiting = cons->fetchCount();

  ASSERT_EQ(setup.send("orders", std::nullopt, "late"), Err::OK);
  auto producedAtUs =
      duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
  ASSERT_EQ(setup.flush(), Err::OK);
  reader.join();

  EXPECT_TRUE(gotRecord);
  EXPECT_LT(fetchesWhileWaiting, 3) << "consumer is polling in a loop, not long polling";
  int64_t latencyMs = (wokeAtUs.load() - producedAtUs) / 1000;
  EXPECT_LT(latencyMs, 200) << "woke " << latencyMs << "ms after the produce";
}

// A parked fetch with no data returns empty at its deadline rather than hanging.
TEST_F(BrokerTest, LongPollTimesOutEmpty) {
  start("orders", 1);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);
  auto cons = makeConsumer("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  auto t0 = steady_clock::now();
  auto res = cons.poll(300);
  auto ms = duration_cast<milliseconds>(steady_clock::now() - t0).count();
  EXPECT_EQ(res.err, Err::OK);
  EXPECT_TRUE(res.value.empty());
  EXPECT_GE(ms, 250);
  EXPECT_LT(ms, 2000);
  EXPECT_EQ(broker->parkedCount(), 0);
}

// 5. An oversized batch is rejected, and the log is untouched.
TEST_F(BrokerTest, OversizedBatchRejected) {
  start("orders", 1);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);

  Conn raw;
  ASSERT_EQ(raw.connect("127.0.0.1", port), Err::OK);
  RecordBatch rb;
  rb.records.push_back(Record{std::nullopt, std::string(kMaxBatchSize + 1024, 'x')});
  auto bytes = encode(rb);
  ASSERT_GT(bytes.size(), kMaxBatchSize);

  Writer w;
  w.put<int16_t>(-1);
  w.put<int32_t>(5000);
  w.putStr("orders");
  w.put<int32_t>(0);
  w.putBytes(bytes.data(), bytes.size());
  auto res = raw.call(Api::Produce, w.buf, 5000);
  ASSERT_EQ(res.err, Err::OK);
  Reader r(res.value.data(), res.value.size());
  EXPECT_EQ(Code(r.get<int16_t>()), Code::BatchTooLarge);
  EXPECT_EQ(r.get<int64_t>(), -1);
  EXPECT_EQ(broker->partition("orders", 0)->log().logEndOffset(), 0);
}

// Fetching below the log start is a clean error, not a crash.
TEST_F(BrokerTest, FetchOutOfRange) {
  start("orders", 1);
  auto prod = makeProducer();
  ASSERT_EQ(prod.connect(), Err::OK);
  auto cons = makeConsumer("orders", 0);
  ASSERT_EQ(cons.connect(), Err::OK);
  cons.seek(9999);
  EXPECT_EQ(cons.poll(100).err, Err::OFFSET_OUT_OF_RANGE);
}

// 6. Startup refuses a config where a legal batch could never be replicated.
TEST_F(BrokerTest, StartupRejectsReplicaFetchSmallerThanMaxBatch) {
  auto cc = ClusterConfig::parse(
      "broker 1 127.0.0.1 0\ntopic orders 1\npartition orders 0 leader 1 replicas 1\n");
  ASSERT_EQ(cc.err, Err::OK);
  auto d = dir / "bad";
  fs::create_directories(d);

  BrokerConfig bad;
  bad.replicaFetchMaxBytes = int32_t(kMaxBatchSize) - 1;
  bad.minInsyncReplicas = 1;
  Broker b(1, d.string(), cc.value, bad);
  EXPECT_EQ(b.validateConfig(), Err::INVALID_CONFIG);
  EXPECT_EQ(b.openPartitions(), Err::INVALID_CONFIG);

  BrokerConfig good;
  good.replicaFetchMaxBytes = int32_t(kMaxBatchSize);
  good.minInsyncReplicas = 1;
  Broker b2(1, d.string(), cc.value, good);
  EXPECT_EQ(b2.validateConfig(), Err::OK);

  // A broker that is not in the cluster config must refuse to start.
  Broker b3(99, d.string(), cc.value, good);
  EXPECT_EQ(b3.validateConfig(), Err::INVALID_CONFIG);
}

// Many producers on one topic at once.
TEST_F(BrokerTest, ConcurrentProducers) {
  start("orders", 3);
  auto setup = makeProducer();
  ASSERT_EQ(setup.connect(), Err::OK);

  constexpr int kProducers = 4, kEach = 150;
  std::vector<std::thread> ts;
  std::atomic<int> failures{0};
  for (int t = 0; t < kProducers; ++t) {
    ts.emplace_back([&, t] {
      Producer p("127.0.0.1", port);
      if (p.connect() != Err::OK) return void(++failures);
      for (int i = 0; i < kEach; ++i)
        if (p.send("orders", "p" + std::to_string(t) + "-" + std::to_string(i),
                   "v", nullptr) != Err::OK)
          ++failures;
      if (p.flush() != Err::OK) ++failures;
    });
  }
  for (auto& th : ts) th.join();
  EXPECT_EQ(failures.load(), 0);

  int64_t total = 0;
  for (int32_t p = 0; p < 3; ++p) total += broker->partition("orders", p)->log().logEndOffset();
  EXPECT_EQ(total, kProducers * kEach);
}

}  // namespace
