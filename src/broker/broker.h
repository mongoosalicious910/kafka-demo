#pragma once
#include <atomic>
#include <cstdint>
#include <deque>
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
  int64_t heartbeatIntervalMs = 300;
  // A broker unheard from for this long is fenced and loses its leadership.
  int64_t brokerSessionTimeoutMs = 2000;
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
  // Leadership must be CONFIRMED by the controller. A restarting broker that
  // resumed its persisted leadership on its own would briefly be a second
  // leader alongside whoever replaced it.
  bool isLeader() const { return leaderId_ == selfId_ && confirmed_; }
  bool confirmed() const { return confirmed_; }
  const std::vector<int32_t>& replicas() const { return replicas_; }

  // --- leadership transitions (driven by the controller) ---
  // Returns true if the role actually changed, so the caller can re-point the
  // replica fetcher.
  bool becomeLeader(int32_t epoch, const std::vector<int32_t>& isr);
  bool becomeFollower(int32_t leaderId, int32_t epoch);

  // --- leader side ---
  // A follower asking for `fetchOffset` has everything below it.
  void onFollowerFetch(int32_t replicaId, int64_t fetchOffset, int64_t now);
  // Drops followers that have not caught up within lagMaxMs, then recomputes
  // the high-water mark. Returns true if the ISR changed.
  bool maintainIsr(int64_t now, int64_t lagMaxMs);
  void recomputeHighWatermark();
  std::vector<int32_t> isr() const;
  int32_t isrSize() const;

  // --- idempotent producers (leader side) ---
  // Result of checking a batch against this producer's recent history.
  struct DedupeResult {
    Code code = Code::None;
    bool duplicate = false;
    int64_t cachedBaseOffset = -1;
  };
  DedupeResult checkProducer(int64_t pid, int16_t epoch, int32_t baseSeq, int32_t count,
                             uint32_t crc) const;
  void recordProduce(int64_t pid, int16_t epoch, int32_t baseSeq, int32_t count, uint32_t crc,
                     int64_t baseOffset);
  // Rebuilds dedupe state by reading producer ids and sequence numbers back
  // out of the log's batch headers. This is what makes idempotence survive a
  // failover: the state lives in the replicated data, not beside it.
  void rebuildProducerState();
  size_t trackedProducers() const { return producers_.size(); }
  // How many retried batches this replica recognised and refused to append.
  int64_t duplicatesBlocked() const { return dupBlocked_; }
  void noteDuplicateBlocked() { ++dupBlocked_; }

  // --- follower side ---
  void setHighWatermarkFromLeader(int64_t hw);
  // A follower must establish where its history diverged from the leader
  // before it may append anything.
  bool needsTruncation() const { return needsTruncation_; }
  // Where this replica last truncated to, or -1 if it never has. Exposed so a
  // test can assert the TARGET, not merely that the logs eventually converge:
  // truncating to the wrong place still converges, it just silently discards
  // or keeps the wrong records.
  int64_t lastTruncatedTo() const { return lastTruncatedTo_; }
  void noteTruncation(int64_t offset) { lastTruncatedTo_ = offset; }
  void requireTruncation() { needsTruncation_ = true; }
  void clearTruncation() { needsTruncation_ = false; }

 private:
  struct Follower {
    int64_t leo = 0;
    int64_t lastCaughtUpMs = 0;
    bool inSync = true;  // Kafka starts every replica in the ISR
  };
  struct ProducerState {
    int16_t epoch = -1;
    int32_t lastSeq = -1;
    struct Entry {
      int32_t baseSeq, lastSeq;
      uint32_t crc;  // two different batches can claim the same range
      int64_t baseOffset;
    };
    std::deque<Entry> recent;  // bounded; see kRecentBatches
  };
  static constexpr size_t kRecentBatches = 5;
  std::unique_ptr<Log> log_;
  std::string topic_;
  int32_t index_ = 0, selfId_ = 0, leaderId_ = 0, leaderEpoch_ = 0;
  std::vector<int32_t> replicas_;
  std::map<int32_t, Follower> followers_;  // leader side only
  int64_t hw_ = 0;
  bool needsTruncation_ = false;
  bool confirmed_ = false;
  int64_t lastTruncatedTo_ = -1;
  std::map<int64_t, ProducerState> producers_;
  int64_t dupBlocked_ = 0;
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
  // The port actually bound, which differs from the config when it asked for
  // an ephemeral one. Metadata must advertise this, not the config value, or
  // clients cannot dial the leader they were just told about.
  void setBoundPort(int32_t p) { boundPort_ = p; }

  // --- membership / controller ---
  int32_t brokerEpoch() const { return brokerEpoch_; }
  int32_t controllerEpoch() const { return controllerEpoch_; }
  // Lowest live broker id. No consensus protocol: see CLAUDE.md.
  int32_t controllerId() const;
  bool isController() const { return controllerId() == id_; }
  std::vector<int32_t> liveBrokers() const;

  // Everything this broker knows about its own replicas, for an outgoing
  // heartbeat.
  std::vector<PartitionReport> selfReport();
  // A peer answered our heartbeat, so it is alive.
  void notePeerAlive(int32_t brokerId, int64_t now);
  // Every heartbeat response carries the responder's controller epoch, even
  // from a non-controller. Adopting the highest seen stops a broker that has
  // just restarted from issuing commands under a stale epoch.
  void observeControllerEpoch(int32_t e) { controllerEpoch_ = std::max(controllerEpoch_, e); }
  // Leadership decided by a controller. Ignored if its epoch is stale.
  bool applyLeadership(const std::vector<LeaderAndIsr>& v, int32_t ctrlEpoch);
  const std::map<std::pair<std::string, int32_t>, LeaderAndIsr>& leadership() const {
    return leadership_;
  }
  // Runs election if this broker is the controller. Called from tick().
  void maybeRunController(int64_t now);
  // True once since the last call if any local role changed; the replica
  // fetcher must then re-point at the new leaders.
  bool takeLeadershipDirty();

 private:
  struct PeerState {
    int64_t lastSeenMs = 0;
    int32_t brokerEpoch = 0;
    std::map<std::pair<std::string, int32_t>, PartitionReport> reports;
  };
  std::vector<uint8_t> doHeartbeat(Reader& r);
  void seedLeadershipFromConfig();
  Err loadPersisted();
  void persist();
  void applyOneLocally(const LeaderAndIsr& l);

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
    int64_t baseOffset;  // what the response must carry
    int64_t lastOffset;  // commits once hw > lastOffset
    int64_t deadlineMs;
  };

  std::optional<std::vector<uint8_t>> doProduce(int connId, int32_t corrId, Reader& r);
  std::optional<std::vector<uint8_t>> doFetch(int connId, int32_t corrId, Reader& r);
  std::vector<uint8_t> doMetadata(Reader& r);
  std::vector<uint8_t> doListOffsets(Reader& r);
  std::vector<uint8_t> doDescribe(Reader& r);
  std::vector<uint8_t> doOffsetForLeaderEpoch(Reader& r);
  std::vector<uint8_t> doInitProducerId(Reader& r);
  std::vector<uint8_t> doFaultInject(Reader& r);
  int64_t allocateProducerId();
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

  int32_t boundPort_ = 0;
  int32_t brokerEpoch_ = 1;
  int32_t controllerEpoch_ = 0;
  bool wasController_ = false;
  bool leadershipDirty_ = false;
  int64_t startedMs_ = 0;
  std::map<int32_t, PeerState> peers_;
  std::map<std::pair<std::string, int32_t>, LeaderAndIsr> leadership_;
  int64_t nextProducerSeq_ = 0;
  int32_t dropProduceResponses_ = 0;
};

}  // namespace ob
