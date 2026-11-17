#pragma once
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "log/record_batch.h"
#include "proto/protocol.h"

namespace ob {

// Kafka's murmur2. Deliberately NOT std::hash: the key -> partition mapping
// must be identical in every producer process, forever.
int32_t murmur2(const std::string& key);
int32_t partitionForKey(const std::string& key, int32_t numPartitions);

// Blocking request/response over one socket. The producer keeps at most one
// request in flight per partition and the consumer is a simple loop, so
// correlation never needs more than matching the next frame.
class Conn {
 public:
  ~Conn() { close(); }
  Err connect(const std::string& host, int32_t port);
  void close();
  bool ok() const { return fd_ >= 0; }
  // Sends body under api and returns the response body (error code first).
  Res<std::vector<uint8_t>> call(Api api, const std::vector<uint8_t>& body, int32_t timeoutMs);

 private:
  int fd_ = -1;
  int32_t nextCorr_ = 1;
};

// Queries one broker about one partition replica. Read-only.
Res<PartitionDesc> describePartition(Conn& c, const std::string& topic, int32_t partition,
                                     int32_t timeoutMs = 5000);
Res<PartitionDesc> describePartition(const std::string& host, int32_t port,
                                     const std::string& topic, int32_t partition,
                                     int32_t timeoutMs = 5000);

struct RecordMeta {
  std::string topic;
  int32_t partition = 0;
  int64_t offset = 0;
};

struct ProducerConfig {
  int16_t acks = -1;
  int32_t lingerMs = 5;
  int32_t batchBytes = 16 * 1024;
  int32_t timeoutMs = 30000;
  // Total time to keep retrying a batch across metadata refreshes and leader
  // changes before giving up.
  int32_t deliveryTimeoutMs = 20000;
  int32_t retryBackoffMs = 50;
  // On by default, as in Kafka since 3.0. Requires at most one request in
  // flight per partition, which this producer already enforces.
  bool enableIdempotence = true;
};

using Bootstrap = std::vector<std::pair<std::string, int32_t>>;

class Producer {
 public:
  Producer(std::string host, int32_t port, ProducerConfig cfg = {})
      : boot_{{std::move(host), port}}, cfg_(cfg) {}
  Producer(Bootstrap boot, ProducerConfig cfg = {}) : boot_(std::move(boot)), cfg_(cfg) {}
  Err connect();
  Err refreshMetadata();
  int32_t leaderOf(const std::string& topic, int32_t partition);
  int64_t producerId() const { return pid_; }
  // Asks the cluster for a producer id. Called automatically by connect().
  Err initProducerId();
  int32_t partitionCount(const std::string& topic);

  // Buffers the record. Flushes automatically once the batch is full.
  Err send(const std::string& topic, std::optional<std::string> key, std::string value,
           std::vector<RecordMeta>* out = nullptr);
  // Sends everything buffered and waits for acknowledgement.
  Err flush(std::vector<RecordMeta>* out = nullptr);
  int32_t partitionFor(const std::string& topic, const std::optional<std::string>& key);

 private:
  struct Batch {
    std::vector<Record> records;
    size_t bytes = 0;
    int64_t firstMs = 0;
  };
  Err sendBatch(const std::string& topic, int32_t partition, Batch& b,
                std::vector<RecordMeta>* out);
  // Connection to a specific broker, dialled on demand.
  Conn* connFor(int32_t brokerId);
  // Any reachable broker, for metadata.
  Conn* anyConn();

  Bootstrap boot_;
  ProducerConfig cfg_;
  std::map<int32_t, std::unique_ptr<Conn>> conns_;
  std::map<std::string, int32_t> partitions_;              // topic -> count
  std::map<int32_t, std::pair<std::string, int32_t>> brokers_;        // id -> host:port
  std::map<std::pair<std::string, int32_t>, int32_t> leaders_;        // partition -> broker id
  std::map<std::pair<std::string, int32_t>, Batch> accum_;
  std::map<std::string, int32_t> sticky_;                  // topic -> current partition
  int64_t pid_ = -1;
  int16_t pepoch_ = -1;
  // Next sequence number per partition. A RETRY reuses the sequence it was
  // already given; only a successful batch advances this.
  std::map<std::pair<std::string, int32_t>, int32_t> nextSeq_;
};

struct ConsumerRecord {
  int64_t offset = 0;
  std::optional<std::string> key;
  std::string value;
};

class Consumer {
 public:
  Consumer(std::string host, int32_t port) : boot_{{std::move(host), port}} {}
  Consumer(Bootstrap boot) : boot_(std::move(boot)) {}
  Err connect();
  void assign(std::string topic, int32_t partition) {
    topic_ = std::move(topic);
    partition_ = partition;
  }
  void seek(int64_t offset) { position_ = offset; }
  int64_t position() const { return position_; }
  int64_t highWatermark() const { return hw_; }
  // Requests issued so far. The long-poll test asserts this stays tiny while
  // the consumer is waiting.
  int64_t fetchCount() const { return fetches_; }

  // One fetch, parked broker-side for up to maxWaitMs. Advances position.
  Res<std::vector<ConsumerRecord>> poll(int32_t maxWaitMs, int32_t minBytes = 1);
  Res<int64_t> listOffset(int64_t timestamp);

 private:
  Err refreshMetadata();
  Conn* leaderConn();

  Bootstrap boot_;
  std::map<int32_t, std::unique_ptr<Conn>> conns_;
  std::map<int32_t, std::pair<std::string, int32_t>> brokers_;
  int32_t leaderId_ = 0;
  std::string topic_;
  int32_t partition_ = 0;
  int64_t position_ = 0, hw_ = 0, fetches_ = 0;
};

}  // namespace ob
