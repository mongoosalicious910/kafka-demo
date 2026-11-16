#include "broker/broker.h"

#include <time.h>

#include <algorithm>
#include <filesystem>

#include "log/record_batch.h"

namespace fs = std::filesystem;

namespace ob {

int64_t nowMs() {
  timespec ts{};
  ::clock_gettime(CLOCK_MONOTONIC, &ts);
  return int64_t(ts.tv_sec) * 1000 + ts.tv_nsec / 1'000'000;
}

// ---- Partition ------------------------------------------------------------

Partition::Partition(std::unique_ptr<Log> log, const PartitionAssignment& a, int32_t selfId)
    : log_(std::move(log)),
      topic_(a.topic),
      index_(a.index),
      selfId_(selfId),
      leaderId_(a.leaderId),
      replicas_(a.replicas) {
  int64_t now = nowMs();
  for (int32_t r : replicas_)
    if (r != selfId_) followers_[r] = Follower{0, now, true};
  // A leader with followers starts at hw 0 and climbs as they confirm. A
  // single-replica partition commits on append.
  recomputeHighWatermark();
}

void Partition::onFollowerFetch(int32_t replicaId, int64_t fetchOffset, int64_t now) {
  auto it = followers_.find(replicaId);
  if (it == followers_.end()) return;
  it->second.leo = std::max(it->second.leo, fetchOffset);
  // Caught up means it has asked for everything we hold. Recorded as a
  // timestamp so a burst does not eject healthy replicas.
  if (it->second.leo >= log_->logEndOffset()) {
    it->second.lastCaughtUpMs = now;
    it->second.inSync = true;
  }
  recomputeHighWatermark();
}

bool Partition::maintainIsr(int64_t now, int64_t lagMaxMs) {
  if (!isLeader()) return false;
  bool changed = false;
  for (auto& [id, f] : followers_) {
    // lastCaughtUpMs is advanced ONLY by a real fetch (see onFollowerFetch).
    // Refreshing it here from the stored offset would keep a replica that has
    // stopped fetching altogether in the ISR forever, as long as nobody is
    // writing -- it would still look "caught up" to the leader's LEO.
    if (f.inSync && now - f.lastCaughtUpMs > lagMaxMs) {
      f.inSync = false;
      changed = true;
    }
  }
  recomputeHighWatermark();
  return changed;
}

void Partition::recomputeHighWatermark() {
  if (!isLeader()) return;
  int64_t hw = log_->logEndOffset();
  for (auto& [id, f] : followers_)
    if (f.inSync) hw = std::min(hw, f.leo);
  // I2/I4: the high-water mark only ever moves forward.
  if (hw > hw_) hw_ = hw;
}

std::vector<int32_t> Partition::isr() const {
  std::vector<int32_t> out;
  if (isLeader()) {
    out.push_back(selfId_);
    for (auto& [id, f] : followers_)
      if (f.inSync) out.push_back(id);
    std::sort(out.begin(), out.end());
  }
  return out;
}

int32_t Partition::isrSize() const { return int32_t(isr().size()); }

void Partition::setHighWatermarkFromLeader(int64_t hw) {
  hw_ = std::min(std::max(hw_, hw), log_->logEndOffset());
}

// ---- Broker ---------------------------------------------------------------

Broker::Broker(int32_t id, std::string dataDir, ClusterConfig cluster, BrokerConfig cfg)
    : id_(id), dir_(std::move(dataDir)), cluster_(std::move(cluster)), cfg_(cfg) {}

Err Broker::validateConfig() const {
  if (cfg_.replicaFetchMaxBytes < int32_t(kMaxBatchSize)) return Err::INVALID_CONFIG;
  if (cfg_.minInsyncReplicas < 1) return Err::INVALID_CONFIG;
  if (!cluster_.broker(id_)) return Err::INVALID_CONFIG;
  return Err::OK;
}

Err Broker::openPartitions() {
  if (Err e = validateConfig(); e != Err::OK) return e;
  std::error_code ec;
  fs::create_directories(dir_, ec);
  for (const PartitionAssignment* a : cluster_.assignmentsFor(id_)) {
    std::string d = dir_ + "/" + a->topic + "-" + std::to_string(a->index);
    fs::create_directories(d, ec);
    auto [err, log] = Log::open(d);
    if (err != Err::OK) return err;
    topics_[a->topic][a->index] = std::make_unique<Partition>(std::move(log), *a, id_);
  }
  return Err::OK;
}

Partition* Broker::partition(const std::string& topic, int32_t p) {
  auto t = topics_.find(topic);
  if (t == topics_.end()) return nullptr;
  auto it = t->second.find(p);
  return it == t->second.end() ? nullptr : it->second.get();
}

std::vector<Partition*> Broker::allPartitions() {
  std::vector<Partition*> out;
  for (auto& [t, m] : topics_)
    for (auto& [i, p] : m) out.push_back(p.get());
  return out;
}

std::optional<std::vector<uint8_t>> Broker::onRequest(int connId, Api api, int32_t corrId,
                                                      Reader& r) {
  switch (api) {
    case Api::Produce: return doProduce(connId, corrId, r);
    case Api::Fetch: return doFetch(connId, corrId, r);
    case Api::Metadata: return doMetadata(r);
    case Api::ListOffsets: return doListOffsets(r);
    case Api::DescribePartition: return doDescribe(r);
    case Api::CreateTopic: {
      // Topics come from the static cluster config in milestone 3.
      Writer w;
      w.put<int16_t>(int16_t(Code::None));
      return w.buf;
    }
  }
  Writer w;
  w.put<int16_t>(int16_t(Code::InvalidRequest));
  return w.buf;
}

std::vector<uint8_t> Broker::produceResp(Code c, int64_t baseOffset) {
  Writer w;
  w.put<int16_t>(int16_t(c));
  w.put<int64_t>(baseOffset);
  return w.buf;
}

std::optional<std::vector<uint8_t>> Broker::doProduce(int connId, int32_t corrId, Reader& r) {
  int16_t acks = r.get<int16_t>();
  int32_t timeoutMs = r.get<int32_t>();
  std::string topic = r.getStr();
  int32_t idx = r.get<int32_t>();
  auto [p, n] = r.getBytes();
  if (r.bad) return produceResp(Code::InvalidRequest, -1);

  Partition* part = partition(topic, idx);
  if (!part) return produceResp(Code::UnknownTopicOrPartition, -1);
  if (!part->isLeader()) return produceResp(Code::NotLeaderOrFollower, -1);
  if (size_t(n) > kMaxBatchSize) return produceResp(Code::BatchTooLarge, -1);
  // Refuse rather than acknowledge a record that too few replicas hold.
  if (acks == -1 && part->isrSize() < cfg_.minInsyncReplicas)
    return produceResp(Code::NotEnoughReplicas, -1);

  std::vector<uint8_t> batch(p, p + n);
  auto res = part->log().append(batch, part->leaderEpoch());
  if (res.err != Err::OK) return produceResp(codeOf(res.err), -1);
  int64_t base = res.value;
  int64_t last = part->log().logEndOffset() - 1;
  part->recomputeHighWatermark();

  if (acks == 0) return std::nullopt;                      // no response at all
  if (acks != -1) return produceResp(Code::None, base);    // leader append is enough
  if (part->highWatermark() > last) return produceResp(Code::None, base);
  // acks=all: one response, sent once the ISR has it.
  parkedProduce_.push_back({connId, corrId, topic, idx, last, nowMs() + timeoutMs});
  parkedN_.store(int(parkedFetch_.size() + parkedProduce_.size()), std::memory_order_release);
  return std::nullopt;
}

std::optional<std::vector<uint8_t>> Broker::tryFetch(const FetchReq& q, bool force) {
  Writer w;
  auto fail = [&](Code c, int64_t hw, int64_t start) {
    Writer e;
    e.put<int16_t>(int16_t(c));
    e.put<int64_t>(hw);
    e.put<int64_t>(start);
    e.put<int32_t>(0);
    return e.buf;
  };
  Partition* part = partition(q.topic, q.partition);
  if (!part) return fail(Code::UnknownTopicOrPartition, 0, 0);
  Log& log = part->log();
  const bool follower = q.replicaId >= 0;
  if (!follower && !part->isLeader()) return fail(Code::NotLeaderOrFollower, 0, 0);
  if (follower && !part->isLeader()) return fail(Code::NotLeaderOrFollower, 0, 0);

  if (follower) part->onFollowerFetch(q.replicaId, q.fetchOffset, nowMs());

  int64_t hw = part->highWatermark();
  if (q.fetchOffset < log.logStartOffset() || q.fetchOffset > log.logEndOffset())
    return fail(Code::OffsetOutOfRange, hw, log.logStartOffset());

  // A follower replicates everything the leader has; a consumer is capped at
  // the high-water mark (I2).
  int64_t limit = follower ? log.logEndOffset() : hw;
  std::vector<uint8_t> data;
  if (q.fetchOffset < limit) {
    auto res = log.read(q.fetchOffset, q.maxBytes);
    if (res.err != Err::OK) return fail(codeOf(res.err), hw, log.logStartOffset());
    data = std::move(res.value);
    size_t keep = 0;
    while (keep + hdr::kSize <= data.size()) {
      int64_t base = load<int64_t>(data.data() + keep);
      int32_t len = load<int32_t>(data.data() + keep + hdr::kBatchLength);
      size_t total = hdr::kLogOverhead + size_t(len);
      if (base >= limit || keep + total > data.size()) break;
      keep += total;
    }
    data.resize(keep);
  }
  if (!force && int32_t(data.size()) < q.minBytes) return std::nullopt;
  w.put<int16_t>(int16_t(Code::None));
  w.put<int64_t>(hw);
  w.put<int64_t>(log.logStartOffset());
  w.putBytes(data.data(), data.size());
  return w.buf;
}

std::optional<std::vector<uint8_t>> Broker::doFetch(int connId, int32_t corrId, Reader& r) {
  FetchReq q;
  q.replicaId = r.get<int32_t>();
  q.maxWaitMs = r.get<int32_t>();
  q.minBytes = r.get<int32_t>();
  q.topic = r.getStr();
  q.partition = r.get<int32_t>();
  q.fetchOffset = r.get<int64_t>();
  q.maxBytes = r.get<int32_t>();
  if (r.bad) {
    Writer w;
    w.put<int16_t>(int16_t(Code::InvalidRequest));
    w.put<int64_t>(0);
    w.put<int64_t>(0);
    w.put<int32_t>(0);
    return w.buf;
  }
  if (auto resp = tryFetch(q, false)) return resp;
  if (q.maxWaitMs <= 0) return tryFetch(q, true);
  parkedFetch_.push_back({connId, corrId, std::move(q), nowMs() + q.maxWaitMs});
  parkedN_.store(int(parkedFetch_.size() + parkedProduce_.size()), std::memory_order_release);
  return std::nullopt;
}

void Broker::tick(std::vector<Deferred>& out) {
  int64_t t = nowMs();
  for (Partition* p : allPartitions()) p->maintainIsr(t, cfg_.replicaLagTimeMaxMs);

  for (size_t i = 0; i < parkedProduce_.size();) {
    auto& pp = parkedProduce_[i];
    Partition* part = partition(pp.topic, pp.partition);
    bool committed = part && part->highWatermark() > pp.lastOffset;
    bool lost = part && part->isrSize() < cfg_.minInsyncReplicas;
    bool expired = t >= pp.deadlineMs;
    if (committed || lost || expired || !part) {
      Code c = committed ? Code::None
               : lost    ? Code::NotEnoughReplicas
                         : Code::IoError;  // timed out before commit
      out.push_back({pp.connId, pp.corrId,
                     produceResp(c, committed ? pp.lastOffset : -1)});
      parkedProduce_[i] = std::move(parkedProduce_.back());
      parkedProduce_.pop_back();
    } else {
      ++i;
    }
  }
  for (size_t i = 0; i < parkedFetch_.size();) {
    auto& pf = parkedFetch_[i];
    bool expired = t >= pf.deadlineMs;
    if (auto resp = tryFetch(pf.req, expired)) {
      out.push_back({pf.connId, pf.corrId, std::move(*resp)});
      parkedFetch_[i] = std::move(parkedFetch_.back());
      parkedFetch_.pop_back();
    } else {
      ++i;
    }
  }
  parkedN_.store(int(parkedFetch_.size() + parkedProduce_.size()), std::memory_order_release);
}

void Broker::dropConnection(int connId) {
  std::erase_if(parkedFetch_, [&](const ParkedFetch& p) { return p.connId == connId; });
  std::erase_if(parkedProduce_, [&](const ParkedProduce& p) { return p.connId == connId; });
  parkedN_.store(int(parkedFetch_.size() + parkedProduce_.size()), std::memory_order_release);
}

std::vector<uint8_t> Broker::doMetadata(Reader& r) {
  int32_t n = r.get<int32_t>();
  for (int32_t i = 0; i < n && !r.bad; ++i) (void)r.getStr();
  Writer w;
  w.put<int16_t>(int16_t(Code::None));
  w.put<int32_t>(int32_t(cluster_.brokers.size()));
  for (auto& b : cluster_.brokers) {
    w.put<int32_t>(b.id);
    w.putStr(b.host);
    w.put<int32_t>(b.port);
  }
  std::map<std::string, std::vector<const PartitionAssignment*>> byTopic;
  for (auto& p : cluster_.partitions) byTopic[p.topic].push_back(&p);
  w.put<int32_t>(int32_t(byTopic.size()));
  for (auto& [name, parts] : byTopic) {
    w.putStr(name);
    w.put<int32_t>(int32_t(parts.size()));
    for (auto* a : parts) {
      w.put<int32_t>(a->index);
      w.put<int32_t>(a->leaderId);
      Partition* local = partition(a->topic, a->index);
      w.put<int32_t>(local ? local->leaderEpoch() : 0);
    }
  }
  return w.buf;
}

std::vector<uint8_t> Broker::doDescribe(Reader& r) {
  std::string topic = r.getStr();
  int32_t idx = r.get<int32_t>();
  Writer w;
  Partition* part = partition(topic, idx);
  if (r.bad || !part) {
    w.put<int16_t>(int16_t(r.bad ? Code::InvalidRequest : Code::UnknownTopicOrPartition));
    return w.buf;
  }
  auto isr = part->isr();
  w.put<int16_t>(int16_t(Code::None));
  w.put<int32_t>(id_);
  w.put<int32_t>(part->leaderId());
  w.put<int32_t>(part->leaderEpoch());
  w.put<int8_t>(part->isLeader() ? 1 : 0);
  w.put<int64_t>(part->log().logStartOffset());
  w.put<int64_t>(part->log().logEndOffset());
  w.put<int64_t>(part->highWatermark());
  w.put<int32_t>(int32_t(isr.size()));
  for (int32_t i : isr) w.put<int32_t>(i);
  return w.buf;
}

std::vector<uint8_t> Broker::doListOffsets(Reader& r) {
  std::string topic = r.getStr();
  int32_t idx = r.get<int32_t>();
  int64_t ts = r.get<int64_t>();
  Writer w;
  Partition* part = partition(topic, idx);
  if (r.bad || !part) {
    w.put<int16_t>(int16_t(r.bad ? Code::InvalidRequest : Code::UnknownTopicOrPartition));
    w.put<int64_t>(0);
    return w.buf;
  }
  w.put<int16_t>(int16_t(Code::None));
  w.put<int64_t>(ts == kEarliest ? part->log().logStartOffset() : part->highWatermark());
  return w.buf;
}

}  // namespace ob
