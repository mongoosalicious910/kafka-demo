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

static std::string partDir(const std::string& root, const std::string& topic, int32_t p) {
  return root + "/" + topic + "-" + std::to_string(p);
}

Err Broker::validateConfig() const {
  if (cfg_.replicaFetchMaxBytes < int32_t(kMaxBatchSize)) return Err::INVALID_CONFIG;
  return Err::OK;
}

Err Broker::openExistingTopics() {
  if (Err e = validateConfig(); e != Err::OK) return e;
  std::error_code ec;
  fs::create_directories(dir_, ec);
  for (auto& e : fs::directory_iterator(dir_, ec)) {
    if (!e.is_directory()) continue;
    std::string n = e.path().filename().string();
    auto dash = n.rfind('-');
    if (dash == std::string::npos) continue;
    std::string topic = n.substr(0, dash);
    int32_t p = 0;
    try {
      p = std::stoi(n.substr(dash + 1));
    } catch (...) {
      continue;
    }
    auto [err, log] = Log::open(e.path().string());
    if (err != Err::OK) return err;
    auto& parts = topics_[topic];
    if (int(parts.size()) <= p) parts.resize(p + 1);
    parts[p] = std::make_unique<Partition>(std::move(log));
  }
  return Err::OK;
}

Code Broker::createTopic(const std::string& name, int32_t partitions) {
  if (name.empty() || name.find('/') != std::string::npos || partitions <= 0)
    return Code::InvalidRequest;
  if (topics_.count(name)) return Code::TopicAlreadyExists;
  std::vector<std::unique_ptr<Partition>> parts;
  for (int32_t p = 0; p < partitions; ++p) {
    std::error_code ec;
    fs::create_directories(partDir(dir_, name, p), ec);
    auto [err, log] = Log::open(partDir(dir_, name, p));
    if (err != Err::OK) return codeOf(err);
    parts.push_back(std::make_unique<Partition>(std::move(log)));
  }
  topics_[name] = std::move(parts);
  return Code::None;
}

Partition* Broker::partition(const std::string& topic, int32_t p) {
  auto it = topics_.find(topic);
  if (it == topics_.end() || p < 0 || p >= int(it->second.size())) return nullptr;
  return it->second[p].get();
}

std::optional<std::vector<uint8_t>> Broker::onRequest(int connId, Api api, int32_t corrId,
                                                      Reader& r) {
  switch (api) {
    case Api::Produce: return doProduce(r);
    case Api::Fetch: return doFetch(connId, corrId, r);
    case Api::Metadata: return doMetadata(r);
    case Api::CreateTopic: return doCreateTopic(r);
    case Api::ListOffsets: return doListOffsets(r);
  }
  Writer w;
  w.put<int16_t>(int16_t(Code::InvalidRequest));
  return w.buf;
}

std::vector<uint8_t> Broker::doProduce(Reader& r) {
  ProduceReq q;
  q.acks = r.get<int16_t>();
  q.timeoutMs = r.get<int32_t>();
  q.topic = r.getStr();
  q.partition = r.get<int32_t>();
  auto [p, n] = r.getBytes();
  Writer w;
  if (r.bad) {
    w.put<int16_t>(int16_t(Code::InvalidRequest));
    w.put<int64_t>(-1);
    return w.buf;
  }
  Partition* part = partition(q.topic, q.partition);
  if (!part) {
    w.put<int16_t>(int16_t(Code::UnknownTopicOrPartition));
    w.put<int64_t>(-1);
    return w.buf;
  }
  if (size_t(n) > kMaxBatchSize) {
    w.put<int16_t>(int16_t(Code::BatchTooLarge));
    w.put<int64_t>(-1);
    return w.buf;
  }
  std::vector<uint8_t> batch(p, p + n);
  auto res = part->log().append(batch, part->leaderEpoch());
  if (res.err != Err::OK) {
    w.put<int16_t>(int16_t(codeOf(res.err)));
    w.put<int64_t>(-1);
    return w.buf;
  }
  // Single broker: it is the whole ISR, so the record commits on append.
  part->setHighWatermark(part->log().logEndOffset());
  w.put<int16_t>(int16_t(Code::None));
  w.put<int64_t>(res.value);
  return w.buf;
}

std::optional<std::vector<uint8_t>> Broker::tryFetch(const FetchReq& q, bool force) {
  Writer w;
  Partition* part = partition(q.topic, q.partition);
  if (!part) {
    w.put<int16_t>(int16_t(Code::UnknownTopicOrPartition));
    w.put<int64_t>(0);
    w.put<int64_t>(0);
    w.put<int32_t>(0);
    return w.buf;
  }
  Log& log = part->log();
  int64_t hw = part->highWatermark();
  if (q.fetchOffset < log.logStartOffset() || q.fetchOffset > log.logEndOffset()) {
    w.put<int16_t>(int16_t(Code::OffsetOutOfRange));
    w.put<int64_t>(hw);
    w.put<int64_t>(log.logStartOffset());
    w.put<int32_t>(0);
    return w.buf;
  }
  // I2: never serve above the high-water mark.
  std::vector<uint8_t> data;
  if (q.fetchOffset < hw) {
    auto res = log.read(q.fetchOffset, q.maxBytes);
    if (res.err != Err::OK) {
      w.put<int16_t>(int16_t(codeOf(res.err)));
      w.put<int64_t>(hw);
      w.put<int64_t>(log.logStartOffset());
      w.put<int32_t>(0);
      return w.buf;
    }
    data = std::move(res.value);
    // Trim any batch that starts at or past the high-water mark.
    size_t keep = 0;
    while (keep + hdr::kSize <= data.size()) {
      int64_t base = load<int64_t>(data.data() + keep);
      int32_t len = load<int32_t>(data.data() + keep + hdr::kBatchLength);
      size_t total = hdr::kLogOverhead + size_t(len);
      if (base >= hw || keep + total > data.size()) break;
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
  // Long poll: park without holding a thread. Woken by a produce that moves
  // the high-water mark, or by the deadline.
  parked_.push_back({connId, corrId, std::move(q), nowMs() + q.maxWaitMs});
  parked_n_.store(int(parked_.size()), std::memory_order_release);
  return std::nullopt;
}

void Broker::collectReady(std::vector<Deferred>& out) {
  int64_t t = nowMs();
  for (size_t i = 0; i < parked_.size();) {
    auto& pf = parked_[i];
    bool expired = t >= pf.deadlineMs;
    auto resp = tryFetch(pf.req, expired);
    if (resp) {
      out.push_back({pf.connId, pf.corrId, std::move(*resp)});
      parked_[i] = std::move(parked_.back());
      parked_.pop_back();
      parked_n_.store(int(parked_.size()), std::memory_order_release);
    } else {
      ++i;
    }
  }
}

void Broker::dropConnection(int connId) {
  std::erase_if(parked_, [&](const ParkedFetch& p) { return p.connId == connId; });
  parked_n_.store(int(parked_.size()), std::memory_order_release);
}

std::vector<uint8_t> Broker::doMetadata(Reader& r) {
  int32_t n = r.get<int32_t>();
  std::vector<std::string> want;
  for (int32_t i = 0; i < n && !r.bad; ++i) want.push_back(r.getStr());
  Writer w;
  w.put<int16_t>(int16_t(Code::None));
  w.put<int32_t>(id_);
  w.putStr(host_);
  w.put<int32_t>(port_);
  std::vector<const std::pair<const std::string, std::vector<std::unique_ptr<Partition>>>*> sel;
  for (auto& kv : topics_)
    if (want.empty() || std::find(want.begin(), want.end(), kv.first) != want.end())
      sel.push_back(&kv);
  w.put<int32_t>(int32_t(sel.size()));
  for (auto* kv : sel) {
    w.putStr(kv->first);
    w.put<int32_t>(int32_t(kv->second.size()));
    for (size_t p = 0; p < kv->second.size(); ++p) {
      w.put<int32_t>(int32_t(p));
      w.put<int32_t>(id_);                              // leader: only broker
      w.put<int32_t>(kv->second[p]->leaderEpoch());
    }
  }
  return w.buf;
}

std::vector<uint8_t> Broker::doCreateTopic(Reader& r) {
  std::string name = r.getStr();
  int32_t parts = r.get<int32_t>();
  (void)r.get<int16_t>();  // replicationFactor, ignored until milestone 3
  Writer w;
  w.put<int16_t>(int16_t(r.bad ? Code::InvalidRequest : createTopic(name, parts)));
  return w.buf;
}

std::vector<uint8_t> Broker::doListOffsets(Reader& r) {
  std::string topic = r.getStr();
  int32_t p = r.get<int32_t>();
  int64_t ts = r.get<int64_t>();
  Writer w;
  Partition* part = partition(topic, p);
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
