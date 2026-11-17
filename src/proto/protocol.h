#pragma once
#include <cstdint>
#include <string>
#include <vector>

#include "log/common.h"

namespace ob {

// Wire format. Every frame is: int32 frameLen, then the payload below.
//   request  payload: int16 apiKey, int16 apiVersion, int32 correlationId, body
//   response payload: int32 correlationId, int16 errorCode, body
// All integers little-endian, matching the on-disk record format.

enum class Api : int16_t {
  Produce = 0, Fetch = 1, Metadata = 2, CreateTopic = 3, ListOffsets = 4,
  // Read-only replica introspection. Tests assert on it, and the demo console
  // renders from it; nothing in the data path depends on it.
  DescribePartition = 5,
  // Membership and metadata in one RPC. Every broker heartbeats to every
  // other; whichever responder claims to be controller returns the current
  // leadership map in its response, so there is no separate push path.
  Heartbeat = 6,
  // A rejoining follower asks the leader where its last epoch ended. This is
  // the ONLY correct basis for truncation; see CLAUDE.md.
  OffsetForLeaderEpoch = 7,
  // A producer asks for the identity it stamps into every batch header.
  InitProducerId = 8,
  // Test-only: make the broker drop produce responses, so a client sees a
  // lost ack without the record actually failing.
  FaultInject = 9,
};

enum class Fault : int32_t { DropProduceResponse = 0 };

// Wire error codes. Err (log layer) maps into this space; values are stable.
enum class Code : int16_t {
  None = 0,
  Unknown = 1,
  OffsetOutOfRange = 2,
  InvalidBatch = 3,
  BatchTooLarge = 4,
  UnknownTopicOrPartition = 5,
  TopicAlreadyExists = 6,
  IoError = 7,
  InvalidRequest = 8,
  NotEnoughReplicas = 9,
  NotLeaderOrFollower = 10,
  StaleBrokerEpoch = 11,
  NotController = 12,
  OutOfOrderSequence = 13,
  InvalidProducerEpoch = 14,
  UnknownProducerId = 15,
  // The records may well have been written; the caller simply does not know.
  // It must retry the IDENTICAL batch rather than move on, or it will reuse
  // the sequence number for different records.
  RequestTimedOut = 16,
};
Code codeOf(Err e);
const char* codeName(Code c);

constexpr int32_t kMaxFrame = 8 << 20;
constexpr int64_t kEarliest = -2, kLatest = -1;
constexpr int32_t kConsumerReplicaId = -1;

// ---- buffer helpers -------------------------------------------------------

struct Writer {
  std::vector<uint8_t> buf;
  template <class T>
  void put(T v) {
    size_t n = buf.size();
    buf.resize(n + sizeof(T));
    store<T>(buf.data() + n, v);
  }
  void putStr(const std::string& s) {
    put<int32_t>(static_cast<int32_t>(s.size()));
    buf.insert(buf.end(), s.begin(), s.end());
  }
  void putBytes(const uint8_t* p, size_t n) {
    put<int32_t>(static_cast<int32_t>(n));
    buf.insert(buf.end(), p, p + n);
  }
};

struct Reader {
  const uint8_t* p = nullptr;
  const uint8_t* end = nullptr;
  bool bad = false;

  Reader(const uint8_t* b, size_t n) : p(b), end(b + n) {}
  template <class T>
  T get() {
    if (p + sizeof(T) > end) return bad = true, T{};
    T v = load<T>(p);
    p += sizeof(T);
    return v;
  }
  std::string getStr() {
    int32_t n = get<int32_t>();
    if (bad || n < 0 || p + n > end) return bad = true, std::string{};
    std::string s(reinterpret_cast<const char*>(p), n);
    p += n;
    return s;
  }
  // Borrows from the underlying buffer; valid while the frame is alive.
  std::pair<const uint8_t*, int32_t> getBytes() {
    int32_t n = get<int32_t>();
    if (bad || n < 0 || p + n > end) return bad = true, std::pair{nullptr, 0};
    auto r = std::pair{p, n};
    p += n;
    return r;
  }
};

// ---- requests / responses -------------------------------------------------
// One topic-partition per request. Multi-partition batching is a throughput
// optimisation the brief does not ask for.

struct ProduceReq {
  int16_t acks = -1;  // 0 none, 1 leader, -1 all
  int32_t timeoutMs = 30000;
  std::string topic;
  int32_t partition = 0;
  const uint8_t* batch = nullptr;
  int32_t batchLen = 0;
};
struct ProduceResp {
  Code code = Code::None;
  int64_t baseOffset = -1;
};

struct FetchReq {
  int32_t replicaId = kConsumerReplicaId;  // >= 0 means a follower
  int32_t maxWaitMs = 500;
  int32_t minBytes = 1;
  std::string topic;
  int32_t partition = 0;
  int64_t fetchOffset = 0;
  int32_t maxBytes = 1 << 20;
};
struct FetchResp {
  Code code = Code::None;
  int64_t highWatermark = 0;
  int64_t logStartOffset = 0;
  std::vector<uint8_t> records;
};

struct PartitionMeta {
  int32_t partition = 0, leaderId = 0, leaderEpoch = 0;
};
struct TopicMeta {
  std::string name;
  std::vector<PartitionMeta> partitions;
};
struct MetadataResp {
  Code code = Code::None;
  int32_t brokerId = 0;
  std::string host;
  int32_t port = 0;
  std::vector<TopicMeta> topics;
};

struct CreateTopicReq {
  std::string name;
  int32_t partitions = 1;
  int16_t replicationFactor = 1;
};
struct ListOffsetsReq {
  std::string topic;
  int32_t partition = 0;
  int64_t timestamp = kLatest;
};
struct ListOffsetsResp {
  Code code = Code::None;
  int64_t offset = 0;
};

// What a broker reports about one partition replica in its heartbeat.
struct PartitionReport {
  std::string topic;
  int32_t index = 0;
  bool isLeader = false;
  int32_t leaderId = 0;      // who this replica believes leads
  int32_t leaderEpoch = 0;
  int64_t logEndOffset = 0;
  int32_t lastEpoch = -1;    // epoch of the newest batch actually on disk
  std::vector<int32_t> isr;  // meaningful only when isLeader
};

// What the controller decides for one partition.
struct LeaderAndIsr {
  std::string topic;
  int32_t index = 0;
  int32_t leaderId = 0;
  int32_t leaderEpoch = 0;
  std::vector<int32_t> isr;
};

struct PartitionDesc {
  int32_t brokerId = 0, leaderId = 0, leaderEpoch = 0;
  bool isLeader = false;
  int64_t logStartOffset = 0, logEndOffset = 0, highWatermark = 0;
  std::vector<int32_t> isr;
  bool truncating = false;      // follower has not yet validated against the leader
  int32_t lastEpoch = -1;       // epoch of the newest batch in this replica's log
  int64_t lastTruncatedTo = -1; // offset this replica last truncated to, -1 if never
  int64_t duplicatesBlocked = 0;// retried batches recognised and not appended
  // (epoch, first offset carrying it). Lets a viewer colour any offset by the
  // leadership that wrote it, which is what makes divergence visible.
  std::vector<std::pair<int32_t, int64_t>> epochs;
  // Epoch in effect at `offset`, or -1 if this replica has no such record.
  int32_t epochAt(int64_t offset) const {
    int32_t e = -1;
    for (auto& [ep, start] : epochs)
      if (offset >= start) e = ep;
    return offset < logEndOffset ? e : -1;
  }
};

}  // namespace ob
