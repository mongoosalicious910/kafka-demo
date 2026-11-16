#pragma once
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "broker/cluster.h"
#include "log/log.h"
#include "proto/protocol.h"

namespace ob {

int64_t nowMs();

struct BrokerConfig {
  // A batch larger than the replica fetch size can never be replicated, which
  // wedges the partition permanently. Validated at startup.
  int32_t replicaFetchMaxBytes = 1 << 20;
  // Time-based lag, never message-count: any burst larger than a count
  // threshold would eject every healthy follower at once.
  int64_t replicaLagTimeMaxMs = 10000;
  int32_t minInsyncReplicas = 2;
  int32_t replicaFetchWaitMs = 250;
};

// One partition replica on this broker.
//
// Leader: tracks each follower's LEO and when it was last fully caught up,
// derives the ISR from that, and sets hw = min(LEO) across the ISR.
// Follower: stores the high-water mark the leader reports (needed for
// truncation in milestone 5) and serves nothing to consumers.
class Partition {
 public:
  Partition(std::unique_ptr<Log> log, const PartitionAssignment& a, int32_t selfId);

  Log& log() { return *log_; }
  const std::string& topic() const { return topic_; }
  int32_t index() const { return index_; }
  int64_t highWatermark() const { return hw_; }
  int32_t leaderEpoch() const { return leaderEpoch_; }
  int32_t leaderId() const { return leaderId_; }
  bool isLeader() const { return leaderId_ == selfId_; }
  const std::vector<int32_t>& replicas() const { return replicas_; }

  // --- leader side ---
  // A follower asking for `fetchOffset` has everything below it.
  void onFollowerFetch(int32_t replicaId, int64_t fetchOffset, int64_t now);
  // Drops followers that have not caught up within lagMaxMs, then recomputes
  // the high-water mark. Returns true if the ISR changed.
  bool maintainIsr(int64_t now, int64_t lagMaxMs);
  void recomputeHighWatermark();
  std::vector<int32_t> isr() const;
  int32_t isrSize() const;

  // --- follower side ---
  void setHighWatermarkFromLeader(int64_t hw);

 private:
  struct Follower {
    int64_t leo = 0;
    int64_t lastCaughtUpMs = 0;
    bool inSync = true;  // Kafka starts every replica in the ISR
  };
  std::unique_ptr<Log> log_;
  std::string topic_;
  int32_t index_ = 0, selfId_ = 0, leaderId_ = 0, leaderEpoch_ = 0;
  std::vector<int32_t> replicas_;
  std::map<int32_t, Follower> followers_;  // leader side only
  int64_t hw_ = 0;
};

struct Deferred {
  int connId = 0;
  int32_t corrId = 0;
  std::vector<uint8_t> body;
};

class Broker {
 public:
  Broker(int32_t id, std::string dataDir, ClusterConfig cluster, BrokerConfig cfg = {});

  Err validateConfig() const;
  Err openPartitions();  // creates/opens every partition this broker replicates
  Partition* partition(const std::string& topic, int32_t p);
  std::vector<Partition*> allPartitions();

  std::optional<std::vector<uint8_t>> onRequest(int connId, Api api, int32_t corrId, Reader& r);
  // ISR maintenance plus any parked produce/fetch whose condition now holds.
  void tick(std::vector<Deferred>& out);
  void dropConnection(int connId);

  int32_t id() const { return id_; }
  const ClusterConfig& cluster() const { return cluster_; }
  const BrokerConfig& config() const { return cfg_; }
  int parkedCount() const { return parkedN_.load(std::memory_order_acquire); }

 private:
  struct ParkedFetch {
    int connId;
    int32_t corrId;
    FetchReq req;
    int64_t deadlineMs;
  };
  struct ParkedProduce {
    int connId;
    int32_t corrId;
    std::string topic;
    int32_t partition;
    int64_t lastOffset;  // commits once hw > lastOffset
    int64_t deadlineMs;
  };

  std::optional<std::vector<uint8_t>> doProduce(int connId, int32_t corrId, Reader& r);
  std::optional<std::vector<uint8_t>> doFetch(int connId, int32_t corrId, Reader& r);
  std::vector<uint8_t> doMetadata(Reader& r);
  std::vector<uint8_t> doListOffsets(Reader& r);
  std::vector<uint8_t> doDescribe(Reader& r);
  std::optional<std::vector<uint8_t>> tryFetch(const FetchReq& req, bool force);
  static std::vector<uint8_t> produceResp(Code c, int64_t baseOffset);

  int32_t id_;
  std::string dir_;
  ClusterConfig cluster_;
  BrokerConfig cfg_;
  std::atomic<int> parkedN_{0};
  std::map<std::string, std::map<int32_t, std::unique_ptr<Partition>>> topics_;
  std::vector<ParkedFetch> parkedFetch_;
  std::vector<ParkedProduce> parkedProduce_;
};

}  // namespace ob
