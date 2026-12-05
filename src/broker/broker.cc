#include "broker/broker.h"

#include <time.h>

#include <algorithm>
#include <filesystem>
#include <optional>
#include <fstream>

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
  needsTruncation_ = (leaderId_ != selfId_);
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
  startedMs_ = nowMs();
  // Broker epoch: bumped on every start, so a fenced broker that comes back
  // is recognisably a new incarnation.
  {
    std::ifstream in(dir_ + "/broker.epoch");
    if (in) in >> brokerEpoch_;
    ++brokerEpoch_;
    std::ofstream out(dir_ + "/broker.epoch", std::ios::trunc);
    out << brokerEpoch_ << "\n";
  }
  {
    std::ifstream in(dir_ + "/producer.id");
    if (in) in >> nextProducerSeq_;
  }
  seedLeadershipFromConfig();
  if (Err e = loadPersisted(); e != Err::OK) return e;
  // Adopt follower roles immediately, but never self-promote on startup.
  for (auto& [k, l] : leadership_)
    if (l.leaderId != id_) applyOneLocally(l);
  leadershipDirty_ = true;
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
    case Api::Heartbeat: return doHeartbeat(r);
    case Api::OffsetForLeaderEpoch: return doOffsetForLeaderEpoch(r);
    case Api::InitProducerId: return doInitProducerId(r);
    case Api::FaultInject: return doFaultInject(r);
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

  // Idempotence: recognise a retry of a batch we already wrote.
  int64_t pid = load<int64_t>(p + hdr::kProducerId);
  int16_t pepoch = load<int16_t>(p + hdr::kProducerEpoch);
  int32_t bseq = load<int32_t>(p + hdr::kBaseSequence);
  int32_t cnt = load<int32_t>(p + hdr::kRecordCount);
  uint32_t bcrc = load<uint32_t>(p + hdr::kCrc);
  auto dd = part->checkProducer(pid, pepoch, bseq, cnt, bcrc);
  if (dd.code != Code::None) return produceResp(dd.code, -1);
  int64_t base, last;
  if (dd.duplicate) {
    // Append NOTHING; answer with the offset the original batch got. The
    // original may still be uncommitted (its first attempt timed out), so the
    // retry goes through the same acks gate below -- confirming it here
    // immediately would acknowledge a record only the leader holds (I1).
    part->noteDuplicateBlocked();
    base = dd.cachedBaseOffset;
    last = base + cnt - 1;
  } else {
    std::vector<uint8_t> batch(p, p + n);
    auto res = part->log().append(batch, part->leaderEpoch());
    if (res.err != Err::OK) return produceResp(codeOf(res.err), -1);
    base = res.value;
    last = part->log().logEndOffset() - 1;
    part->recordProduce(pid, pepoch, bseq, cnt, bcrc, base);
    part->recomputeHighWatermark();
  }

  // Fault injection: the write really happened; only the reply is lost.
  if (dropProduceResponses_ > 0) {
    --dropProduceResponses_;
    return std::nullopt;
  }
  if (acks == 0) return std::nullopt;                      // no response at all
  if (acks != -1) return produceResp(Code::None, base);    // leader append is enough
  if (part->highWatermark() > last) return produceResp(Code::None, base);
  // acks=all: one response, sent once the ISR has it.
  parkedProduce_.push_back({connId, corrId, topic, idx, base, last, nowMs() + timeoutMs});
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
  maybeRunController(t);

  for (size_t i = 0; i < parkedProduce_.size();) {
    auto& pp = parkedProduce_[i];
    Partition* part = partition(pp.topic, pp.partition);
    bool committed = part && part->highWatermark() > pp.lastOffset;
    bool lost = part && part->isrSize() < cfg_.minInsyncReplicas;
    bool expired = t >= pp.deadlineMs;
    if (committed || lost || expired || !part) {
      Code c = committed ? Code::None
               : lost    ? Code::NotEnoughReplicas
                         : Code::RequestTimedOut;  // appended, but not yet committed
      // The response field is the BASE offset. Returning lastOffset here
      // shifted every committed batch's reported offsets forward by its own
      // length, so the producer recorded offsets that do not exist.
      out.push_back({pp.connId, pp.corrId,
                     produceResp(c, committed ? pp.baseOffset : -1)});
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
    w.put<int32_t>(b.id == id_ && boundPort_ ? boundPort_ : b.port);
  }
  std::map<std::string, std::vector<const PartitionAssignment*>> byTopic;
  for (auto& p : cluster_.partitions) byTopic[p.topic].push_back(&p);
  w.put<int32_t>(int32_t(byTopic.size()));
  for (auto& [name, parts] : byTopic) {
    w.putStr(name);
    w.put<int32_t>(int32_t(parts.size()));
    for (auto* a : parts) {
      // Current leadership, NOT the static assignment: after an election the
      // config's leaderId is stale, and a client told the old leader will
      // retry against a dead broker until its delivery timeout.
      int32_t leaderId = a->leaderId, epoch = 0;
      auto it = leadership_.find({a->topic, a->index});
      if (it != leadership_.end()) {
        leaderId = it->second.leaderId;
        epoch = it->second.leaderEpoch;
      }
      if (Partition* local = partition(a->topic, a->index))
        epoch = std::max(epoch, local->leaderEpoch());
      w.put<int32_t>(a->index);
      w.put<int32_t>(leaderId);
      w.put<int32_t>(epoch);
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
  w.put<int8_t>(part->needsTruncation() ? 1 : 0);
  w.put<int32_t>(part->log().lastEpoch());
  w.put<int64_t>(part->lastTruncatedTo());
  w.put<int64_t>(part->duplicatesBlocked());
  auto em = part->log().epochMap();
  w.put<int32_t>(int32_t(em.size()));
  for (auto& [e, start] : em) {
    w.put<int32_t>(e);
    w.put<int64_t>(start);
  }
  return w.buf;
}

std::vector<uint8_t> Broker::doOffsetForLeaderEpoch(Reader& r) {
  std::string topic = r.getStr();
  int32_t idx = r.get<int32_t>();
  int32_t epoch = r.get<int32_t>();
  Writer w;
  Partition* part = partition(topic, idx);
  if (r.bad || !part) {
    w.put<int16_t>(int16_t(r.bad ? Code::InvalidRequest : Code::UnknownTopicOrPartition));
    w.put<int64_t>(0);
    return w.buf;
  }
  // Only the leader knows where an epoch ended.
  if (!part->isLeader()) {
    w.put<int16_t>(int16_t(Code::NotLeaderOrFollower));
    w.put<int64_t>(0);
    return w.buf;
  }
  w.put<int16_t>(int16_t(Code::None));
  w.put<int64_t>(part->log().endOffsetForEpoch(epoch));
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

// ---- leadership transitions ------------------------------------------------

namespace ob {

bool Partition::becomeLeader(int32_t epoch, const std::vector<int32_t>& isr) {
  // Idempotent: the controller re-confirms every tick, and re-running the
  // transition would reset follower progress each time.
  if (leaderId_ == selfId_ && epoch == leaderEpoch_ && confirmed_) return false;
  bool changed = (leaderId_ != selfId_) || (epoch != leaderEpoch_);
  confirmed_ = true;
  leaderId_ = selfId_;
  leaderEpoch_ = epoch;
  int64_t now = nowMs();
  // A new leader starts every other replica out of sync and lets them prove
  // themselves by fetching. Otherwise a replica that is actually far behind
  // would hold the high-water mark hostage from the first tick.
  for (int32_t r : replicas_) {
    if (r == selfId_) continue;
    Follower& f = followers_[r];
    f.lastCaughtUpMs = now;
    f.inSync = std::find(isr.begin(), isr.end(), r) != isr.end();
    f.leo = std::min(f.leo, log_->logEndOffset());
  }
  // The high-water mark never moves backwards (I4), but a fresh leader cannot
  // claim more than it actually holds.
  hw_ = std::min(hw_, log_->logEndOffset());
  needsTruncation_ = false;
  // Dedupe state is reconstructed from our own copy of the log, so a retry
  // that lands on a NEW leader after a failover is still recognised.
  rebuildProducerState();
  recomputeHighWatermark();
  return changed;
}

bool Partition::becomeFollower(int32_t leaderId, int32_t epoch) {
  // Idempotent: the controller re-confirms every tick, and re-running this
  // would re-arm truncation forever.
  if (leaderId_ == leaderId && epoch == leaderEpoch_ && confirmed_) return false;
  bool changed = (leaderId_ != leaderId) || (epoch != leaderEpoch_);
  leaderId_ = leaderId;
  leaderEpoch_ = epoch;
  confirmed_ = true;
  followers_.clear();
  hw_ = std::min(hw_, log_->logEndOffset());
  // Always re-validate against the new leader before appending anything: this
  // replica may hold records from a leadership it no longer has.
  needsTruncation_ = true;
  return changed;
}

// ---- membership ------------------------------------------------------------

std::vector<int32_t> Broker::liveBrokers() const {
  int64_t now = nowMs();
  std::vector<int32_t> out{id_};
  for (auto& [bid, st] : peers_)
    if (now - st.lastSeenMs <= cfg_.brokerSessionTimeoutMs) out.push_back(bid);
  std::sort(out.begin(), out.end());
  return out;
}

int32_t Broker::controllerId() const {
  auto live = liveBrokers();
  return live.empty() ? id_ : live.front();
}

void Broker::notePeerAlive(int32_t brokerId, int64_t now) {
  if (brokerId == id_) return;
  peers_[brokerId].lastSeenMs = now;
}

std::vector<PartitionReport> Broker::selfReport() {
  std::vector<PartitionReport> out;
  for (Partition* p : allPartitions()) {
    PartitionReport r;
    r.topic = p->topic();
    r.index = p->index();
    r.isLeader = p->isLeader();
    r.leaderId = p->leaderId();
    r.leaderEpoch = p->leaderEpoch();
    r.logEndOffset = p->log().logEndOffset();
    r.lastEpoch = p->log().lastEpoch();
    if (r.isLeader) r.isr = p->isr();
    out.push_back(std::move(r));
  }
  return out;
}

bool Broker::takeLeadershipDirty() {
  bool d = leadershipDirty_;
  leadershipDirty_ = false;
  return d;
}

void Broker::seedLeadershipFromConfig() {
  for (auto& a : cluster_.partitions) {
    LeaderAndIsr l;
    l.topic = a.topic;
    l.index = a.index;
    l.leaderId = a.leaderId;
    l.leaderEpoch = 0;
    l.isr = a.replicas;
    leadership_[{a.topic, a.index}] = std::move(l);
  }
}

Err Broker::loadPersisted() {
  std::ifstream f(dir_ + "/metadata");
  if (!f) return Err::OK;  // first start
  int32_t ce = 0;
  f >> ce;
  controllerEpoch_ = std::max(controllerEpoch_, ce);
  std::string topic;
  while (f >> topic) {
    LeaderAndIsr l;
    l.topic = topic;
    int32_t n = 0;
    if (!(f >> l.index >> l.leaderId >> l.leaderEpoch >> n)) break;
    for (int32_t i = 0; i < n; ++i) {
      int32_t r = 0;
      f >> r;
      l.isr.push_back(r);
    }
    auto it = leadership_.find({l.topic, l.index});
    // Persisted epochs win over the config's seed values.
    if (it == leadership_.end() || l.leaderEpoch >= it->second.leaderEpoch)
      leadership_[{l.topic, l.index}] = std::move(l);
  }
  return Err::OK;
}

void Broker::persist() {
  std::ofstream f(dir_ + "/metadata.tmp", std::ios::trunc);
  if (!f) return;
  f << controllerEpoch_ << "\n";
  for (auto& [k, l] : leadership_) {
    f << l.topic << " " << l.index << " " << l.leaderId << " " << l.leaderEpoch << " "
      << l.isr.size();
    for (int32_t r : l.isr) f << " " << r;
    f << "\n";
  }
  f.close();
  std::error_code ec;
  fs::rename(dir_ + "/metadata.tmp", dir_ + "/metadata", ec);
}

void Broker::applyOneLocally(const LeaderAndIsr& l) {
  Partition* p = partition(l.topic, l.index);
  if (!p) return;
  // Never move backwards in leader epoch.
  if (l.leaderEpoch < p->leaderEpoch()) return;
  bool changed = (l.leaderId == id_) ? p->becomeLeader(l.leaderEpoch, l.isr)
                                     : p->becomeFollower(l.leaderId, l.leaderEpoch);
  if (changed) leadershipDirty_ = true;
}

bool Broker::applyLeadership(const std::vector<LeaderAndIsr>& v, int32_t ctrlEpoch) {
  if (ctrlEpoch < controllerEpoch_) return false;  // stale controller
  controllerEpoch_ = ctrlEpoch;
  bool any = false;
  for (auto& l : v) {
    auto it = leadership_.find({l.topic, l.index});
    if (it != leadership_.end() && l.leaderEpoch < it->second.leaderEpoch) continue;
    leadership_[{l.topic, l.index}] = l;
    applyOneLocally(l);
    any = true;
  }
  if (any) persist();
  return any;
}

void Broker::maybeRunController(int64_t /*now*/) {
  auto live = liveBrokers();
  // A controller must see a MAJORITY of the configured brokers before it acts.
  // Without this, a broker that has not yet heard from anyone (at startup, or
  // when isolated) sees live = {self}, declares itself controller, finds every
  // other leader "dead" and seizes every partition. With three brokers all
  // starting at once, all three would do it simultaneously.
  if (live.size() * 2 <= cluster_.brokers.size()) {
    wasController_ = false;
    return;
  }
  // Give inbound heartbeats time to arrive before imposing any decision: a
  // freshly started broker's own leadership map is stale. A single-broker
  // cluster has no peers to hear from, so waiting would only delay it.
  if (cluster_.brokers.size() > 1 && nowMs() - startedMs_ < cfg_.brokerSessionTimeoutMs) {
    wasController_ = false;
    return;
  }
  bool amController = !live.empty() && live.front() == id_;
  if (!amController) {
    wasController_ = false;
    return;
  }
  if (!wasController_) {
    // Taking over: bump the controller epoch so a stale controller's commands
    // are rejected by everyone else.
    ++controllerEpoch_;
    wasController_ = true;
    leadershipDirty_ = true;
  }

  auto isLive = [&](int32_t b) {
    return std::find(live.begin(), live.end(), b) != live.end();
  };
  bool changed = false;
  for (auto& a : cluster_.partitions) {
    auto key = std::make_pair(a.topic, a.index);
    LeaderAndIsr& cur = leadership_[key];
    if (cur.topic.empty()) {
      cur.topic = a.topic;
      cur.index = a.index;
      cur.leaderId = a.leaderId;
      cur.isr = a.replicas;
    }
    // Adopt any leadership NEWER than our record, as reported by the brokers
    // themselves -- from FOLLOWERS as well as leaders. A controller that has
    // just restarted holds a stale map, and if only a follower of the newer
    // leadership survives, nobody claims leadership to contradict it.
    for (auto& [bid, ps] : peers_) {
      auto rit = ps.reports.find(key);
      if (rit == ps.reports.end()) continue;
      const PartitionReport& rep = rit->second;
      if (rep.leaderEpoch > cur.leaderEpoch) {
        cur.leaderId = rep.leaderId;
        cur.leaderEpoch = rep.leaderEpoch;
        if (rep.isLeader) cur.isr = rep.isr;
        changed = true;
      } else if (rep.leaderEpoch == cur.leaderEpoch && rep.isLeader) {
        cur.isr = rep.isr;
      }
    }
    // Trust the current leader's own report of the ISR, if it is still alive.
    if (isLive(cur.leaderId)) {
      // Confirm the standing decision so a broker that has just started, or
      // just become controller, actually takes up the leadership it is owed.
      applyOneLocally(cur);
      auto pit = peers_.find(cur.leaderId);
      const PartitionReport* rep = nullptr;
      if (cur.leaderId == id_) {
        Partition* p = partition(a.topic, a.index);
        if (p && p->isLeader()) {
          cur.isr = p->isr();
        }
      } else if (pit != peers_.end()) {
        auto rit = pit->second.reports.find(key);
        if (rit != pit->second.reports.end() && rit->second.isLeader) rep = &rit->second;
        if (rep) cur.isr = rep->isr;
      }
      continue;  // leader healthy, nothing to elect
    }

    // Leader is gone. Elect from the last known ISR, preferring the most
    // up-to-date log: highest epoch actually on disk, then highest offset.
    // Ordering by assignment alone can crown a replica whose log stops at an
    // older epoch, which silently discards a later leadership's records.
    // nullopt means "we have no report from this replica", which is different
    // from an EMPTY log (lastEpoch -1, offset 0) -- an empty replica is a
    // perfectly good candidate, and treating the two alike leaves a brand new
    // partition permanently leaderless.
    auto replicaState = [&](int32_t r) -> std::optional<std::pair<int32_t, int64_t>> {
      if (r == id_) {
        Partition* p = partition(a.topic, a.index);
        if (!p) return std::nullopt;
        return std::pair{p->log().lastEpoch(), p->log().logEndOffset()};
      }
      auto pit = peers_.find(r);
      if (pit == peers_.end()) return std::nullopt;
      auto rit = pit->second.reports.find(key);
      if (rit == pit->second.reports.end()) return std::nullopt;
      return std::pair{rit->second.lastEpoch, rit->second.logEndOffset};
    };
    auto pick = [&](bool requireIsr) {
      int32_t best = 0;
      std::optional<std::pair<int32_t, int64_t>> bestState;
      for (int32_t r : a.replicas) {
        if (!isLive(r)) continue;
        if (requireIsr && std::find(cur.isr.begin(), cur.isr.end(), r) == cur.isr.end()) continue;
        auto st = replicaState(r);
        if (!st) continue;
        if (!bestState || *st > *bestState) bestState = st, best = r;
      }
      return best;
    };
    int32_t winner = pick(/*requireIsr=*/true);
    if (winner == 0) {
      // No live member of the recorded ISR. Fall back only to a replica whose
      // log already carries the newest epoch anyone reports, so a stale
      // replica can never win: that would be an unclean election.
      std::optional<int32_t> newest;
      for (int32_t r : a.replicas) {
        if (!isLive(r)) continue;
        if (auto st = replicaState(r); st && (!newest || st->first > *newest)) newest = st->first;
      }
      int32_t cand = pick(/*requireIsr=*/false);
      if (cand && newest) {
        auto st = replicaState(cand);
        if (st && st->first == *newest) winner = cand;
      }
    }
    if (winner == 0) continue;  // partition stays offline rather than lose data
    std::vector<int32_t> newIsr;
    for (int32_t r : cur.isr)
      if (isLive(r)) newIsr.push_back(r);
    if (newIsr.empty()) newIsr.push_back(winner);
    cur.leaderId = winner;
    cur.leaderEpoch += 1;
    cur.isr = newIsr;
    applyOneLocally(cur);
    changed = true;
  }
  if (changed) persist();
}

std::vector<uint8_t> Broker::doHeartbeat(Reader& r) {
  int32_t peerId = r.get<int32_t>();
  int32_t peerEpoch = r.get<int32_t>();
  int32_t n = r.get<int32_t>();
  std::vector<PartitionReport> reports;
  for (int32_t i = 0; i < n && !r.bad; ++i) {
    PartitionReport pr;
    pr.topic = r.getStr();
    pr.index = r.get<int32_t>();
    pr.isLeader = r.get<int8_t>() != 0;
    pr.leaderId = r.get<int32_t>();
    pr.leaderEpoch = r.get<int32_t>();
    pr.logEndOffset = r.get<int64_t>();
    pr.lastEpoch = r.get<int32_t>();
    int32_t ni = r.get<int32_t>();
    for (int32_t j = 0; j < ni && !r.bad; ++j) pr.isr.push_back(r.get<int32_t>());
    reports.push_back(std::move(pr));
  }
  Writer w;
  if (r.bad) {
    w.put<int16_t>(int16_t(Code::InvalidRequest));
    return w.buf;
  }
  PeerState& ps = peers_[peerId];
  // A revived broker must re-register before it is believed again (fencing).
  if (peerEpoch < ps.brokerEpoch) {
    w.put<int16_t>(int16_t(Code::StaleBrokerEpoch));
    return w.buf;
  }
  if (peerEpoch > ps.brokerEpoch) ps.reports.clear();
  ps.brokerEpoch = peerEpoch;
  ps.lastSeenMs = nowMs();
  for (auto& pr : reports) ps.reports[{pr.topic, pr.index}] = pr;

  const bool amController = isController();
  w.put<int16_t>(int16_t(Code::None));
  w.put<int32_t>(id_);
  w.put<int32_t>(controllerId());
  w.put<int32_t>(controllerEpoch_);
  w.put<int8_t>(amController ? 1 : 0);
  if (amController) {
    w.put<int32_t>(int32_t(leadership_.size()));
    for (auto& [k, l] : leadership_) {
      w.putStr(l.topic);
      w.put<int32_t>(l.index);
      w.put<int32_t>(l.leaderId);
      w.put<int32_t>(l.leaderEpoch);
      w.put<int32_t>(int32_t(l.isr.size()));
      for (int32_t i : l.isr) w.put<int32_t>(i);
    }
  }
  return w.buf;
}

}  // namespace ob

// ---- idempotent producers --------------------------------------------------

namespace ob {

Partition::DedupeResult Partition::checkProducer(int64_t pid, int16_t epoch, int32_t baseSeq,
                                                 int32_t count, uint32_t crc) const {
  DedupeResult out;
  if (pid < 0) return out;  // producer is not idempotent; nothing to check
  auto it = producers_.find(pid);
  if (it == producers_.end()) {
    // A producer we have never seen must start a fresh sequence.
    if (baseSeq != 0) {
      out.code = Code::UnknownProducerId;
    }
    return out;
  }
  const ProducerState& st = it->second;
  if (epoch < st.epoch) {
    out.code = Code::InvalidProducerEpoch;  // a zombie from an older incarnation
    return out;
  }
  if (epoch > st.epoch) return out;  // new incarnation; its sequence restarts

  const int32_t lastSeq = baseSeq + count - 1;
  for (const auto& e : st.recent) {
    if (e.baseSeq != baseSeq || e.lastSeq != lastSeq) continue;
    if (e.crc != crc) {
      // Same sequence range, DIFFERENT records. The sender reused a sequence
      // number for a new batch, which happens when it gave up on one whose
      // outcome it never learned. Accepting this as a duplicate would hand
      // back offsets holding something else entirely.
      out.code = Code::OutOfOrderSequence;
      return out;
    }
    // Exactly the batch we already wrote: a retry after a lost response.
    out.duplicate = true;
    out.cachedBaseOffset = e.baseOffset;
    return out;
  }
  if (baseSeq == st.lastSeq + 1) return out;  // the expected next batch
  if (baseSeq > st.lastSeq + 1) {
    out.code = Code::OutOfOrderSequence;  // an earlier batch has not arrived
    return out;
  }
  // Older than anything cached: treat as a duplicate we can no longer place.
  out.code = Code::OutOfOrderSequence;
  return out;
}

void Partition::recordProduce(int64_t pid, int16_t epoch, int32_t baseSeq, int32_t count,
                              uint32_t crc, int64_t baseOffset) {
  if (pid < 0) return;
  ProducerState& st = producers_[pid];
  if (epoch > st.epoch) {
    st.epoch = epoch;
    st.lastSeq = -1;
    st.recent.clear();
  }
  st.lastSeq = baseSeq + count - 1;
  st.recent.push_back({baseSeq, st.lastSeq, crc, baseOffset});
  // Bounded: only enough history to recognise a retry of anything that could
  // still be in flight.
  while (st.recent.size() > kRecentBatches) st.recent.pop_front();
}

void Partition::rebuildProducerState() {
  producers_.clear();
  const int64_t leo = log_->logEndOffset();
  // Only the tail can contain a batch whose retry is still possible.
  int64_t off = std::max(log_->logStartOffset(), leo - 10000);
  while (off < leo) {
    auto res = log_->read(off, 1 << 20);
    if (res.err != Err::OK || res.value.empty()) break;
    const auto& data = res.value;
    size_t pos = 0;
    int64_t advanced = off;
    while (pos + hdr::kSize <= data.size()) {
      int32_t len = load<int32_t>(data.data() + pos + hdr::kBatchLength);
      size_t total = hdr::kLogOverhead + size_t(len);
      if (pos + total > data.size()) break;
      const uint8_t* b = data.data() + pos;
      int64_t base = load<int64_t>(b + hdr::kBaseOffset);
      int64_t pid = load<int64_t>(b + hdr::kProducerId);
      int16_t pepoch = load<int16_t>(b + hdr::kProducerEpoch);
      int32_t bseq = load<int32_t>(b + hdr::kBaseSequence);
      int32_t cnt = load<int32_t>(b + hdr::kRecordCount);
      uint32_t bcrc = load<uint32_t>(b + hdr::kCrc);
      if (pid >= 0 && bseq >= 0) recordProduce(pid, pepoch, bseq, cnt, bcrc, base);
      advanced = base + load<int32_t>(b + hdr::kLastOffsetDelta) + 1;
      pos += total;
    }
    if (advanced <= off) break;
    off = advanced;
  }
}

int64_t Broker::allocateProducerId() {
  // Globally unique without any coordination: the broker id is baked into the
  // high bits, so two brokers can never hand out the same id.
  int64_t local = ++nextProducerSeq_;
  std::ofstream out(dir_ + "/producer.id", std::ios::trunc);
  out << local << "\n";
  return (int64_t(id_) << 40) | local;
}

std::vector<uint8_t> Broker::doInitProducerId(Reader& r) {
  (void)r;
  Writer w;
  w.put<int16_t>(int16_t(Code::None));
  w.put<int64_t>(allocateProducerId());
  w.put<int16_t>(0);  // producer epoch; bumped only with a transactional id
  return w.buf;
}

std::vector<uint8_t> Broker::doFaultInject(Reader& r) {
  int32_t kind = r.get<int32_t>();
  int32_t count = r.get<int32_t>();
  Writer w;
  if (r.bad || Fault(kind) != Fault::DropProduceResponse) {
    w.put<int16_t>(int16_t(Code::InvalidRequest));
    return w.buf;
  }
  dropProduceResponses_ = count;
  w.put<int16_t>(int16_t(Code::None));
  return w.buf;
}

}  // namespace ob
