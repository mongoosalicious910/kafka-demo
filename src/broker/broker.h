#pragma once
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "log/log.h"
#include "proto/protocol.h"

namespace ob {

int64_t nowMs();

struct BrokerConfig {
  // A batch larger than the replica fetch size can never be replicated, which
  // wedges the partition permanently. Validated at startup rather than
  // discovered in production.
  int32_t replicaFetchMaxBytes = 1 << 20;
};

// One partition replica. Milestone 2 is a single broker, so it is the whole
// ISR and the high-water mark follows LEO immediately. Milestone 3 takes over
// advancing hw_ from follower fetch positions; nothing else here changes.
class Partition {
 public:
  Partition(std::unique_ptr<Log> log) : log_(std::move(log)) { hw_ = log_->logEndOffset(); }
  Log& log() { return *log_; }
  int64_t highWatermark() const { return hw_; }
  void setHighWatermark(int64_t v) { hw_ = v; }
  int32_t leaderEpoch() const { return leaderEpoch_; }

 private:
  std::unique_ptr<Log> log_;
  int64_t hw_ = 0;
  int32_t leaderEpoch_ = 0;
};

// A response that could not be produced immediately (a parked fetch, or a
// produce awaiting acks). Keyed back to the connection that asked.
struct Deferred {
  int connId = 0;
  int32_t corrId = 0;
  std::vector<uint8_t> body;
};

class Broker {
 public:
  Broker(int32_t id, std::string host, int32_t port, std::string dataDir, BrokerConfig cfg = {})
      : id_(id), host_(std::move(host)), port_(port), dir_(std::move(dataDir)), cfg_(cfg) {}

  // INVALID_CONFIG if replicaFetchMaxBytes < kMaxBatchSize.
  Err validateConfig() const;
  Err openExistingTopics();
  Code createTopic(const std::string& name, int32_t partitions);
  Partition* partition(const std::string& topic, int32_t p);

  // Returns a response body, or nullopt if the request parked. A parked
  // request is later returned by collectReady().
  std::optional<std::vector<uint8_t>> onRequest(int connId, Api api, int32_t corrId, Reader& r);
  // Fetches whose data arrived or whose deadline passed.
  void collectReady(std::vector<Deferred>& out);
  void dropConnection(int connId);

  int32_t id() const { return id_; }
  void setPort(int32_t p) { port_ = p; }
  // Fetches currently parked for long poll. Atomic so tests can observe it.
  int parkedCount() const { return parked_n_.load(std::memory_order_acquire); }

 private:
  struct ParkedFetch {
    int connId;
    int32_t corrId;
    FetchReq req;
    int64_t deadlineMs;
  };

  std::vector<uint8_t> doProduce(Reader& r);
  std::optional<std::vector<uint8_t>> doFetch(int connId, int32_t corrId, Reader& r);
  std::vector<uint8_t> doMetadata(Reader& r);
  std::vector<uint8_t> doCreateTopic(Reader& r);
  std::vector<uint8_t> doListOffsets(Reader& r);
  // Serves from the log up to the high-water mark. Returns nullopt when the
  // available bytes are below minBytes and the caller should park.
  std::optional<std::vector<uint8_t>> tryFetch(const FetchReq& req, bool force);

  int32_t id_;
  std::string host_;
  int32_t port_;
  std::string dir_;
  BrokerConfig cfg_;
  std::atomic<int> parked_n_{0};
  std::map<std::string, std::vector<std::unique_ptr<Partition>>> topics_;
  std::vector<ParkedFetch> parked_;
};

}  // namespace ob
