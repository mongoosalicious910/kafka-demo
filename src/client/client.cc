#include "client/client.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <thread>

#include "broker/broker.h"  // nowMs

namespace ob {

int32_t murmur2(const std::string& key) {
  const uint32_t m = 0x5bd1e995;
  const int r = 24;
  int32_t len = int32_t(key.size());
  uint32_t h = uint32_t(0x9747b28c) ^ uint32_t(len);
  const uint8_t* d = reinterpret_cast<const uint8_t*>(key.data());
  int32_t i = 0;
  for (; len - i >= 4; i += 4) {
    uint32_t k = uint32_t(d[i]) | (uint32_t(d[i + 1]) << 8) | (uint32_t(d[i + 2]) << 16) |
                 (uint32_t(d[i + 3]) << 24);
    k *= m;
    k ^= k >> r;
    k *= m;
    h *= m;
    h ^= k;
  }
  switch (len - i) {
    case 3: h ^= uint32_t(d[i + 2]) << 16; [[fallthrough]];
    case 2: h ^= uint32_t(d[i + 1]) << 8; [[fallthrough]];
    case 1: h ^= uint32_t(d[i]); h *= m;
  }
  h ^= h >> 13;
  h *= m;
  h ^= h >> 15;
  return int32_t(h);
}

int32_t partitionForKey(const std::string& key, int32_t numPartitions) {
  return (murmur2(key) & 0x7fffffff) % numPartitions;
}

// ---- Conn -----------------------------------------------------------------

Err Conn::connect(const std::string& host, int32_t port) {
  close();
  fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd_ < 0) return Err::IO;
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(port));
  if (::inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) return close(), Err::INVALID_CONFIG;
  if (eintr([&] { return ::connect(fd_, reinterpret_cast<sockaddr*>(&a), sizeof a); }) != 0)
    return close(), Err::IO;
  int one = 1;
  ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  return Err::OK;
}

void Conn::close() {
  if (fd_ >= 0) ::close(fd_);
  fd_ = -1;
}

Res<std::vector<uint8_t>> Conn::call(Api api, const std::vector<uint8_t>& body, int32_t timeoutMs) {
  if (fd_ < 0) return {Err::IO, {}};
  int32_t corr = nextCorr_++;
  Writer w;
  w.put<int32_t>(int32_t(8 + body.size()));
  w.put<int16_t>(int16_t(api));
  w.put<int16_t>(0);
  w.put<int32_t>(corr);
  w.buf.insert(w.buf.end(), body.begin(), body.end());

  size_t sent = 0;
  while (sent < w.buf.size()) {
    ssize_t n = eintr([&] { return ::write(fd_, w.buf.data() + sent, w.buf.size() - sent); });
    if (n <= 0) return {Err::IO, {}};
    sent += size_t(n);
  }

  // Read one whole frame, honouring the caller's deadline.
  int64_t deadline = nowMs() + (timeoutMs > 0 ? timeoutMs : 1);
  std::vector<uint8_t> in;
  auto readMore = [&]() -> bool {
    int wait = int(deadline - nowMs());
    if (wait <= 0) return false;
    pollfd pf{fd_, POLLIN, 0};
    int rc = eintr([&] { return ::poll(&pf, 1, wait); });
    if (rc <= 0) return false;
    uint8_t tmp[64 * 1024];
    ssize_t n = eintr([&] { return ::read(fd_, tmp, sizeof tmp); });
    if (n <= 0) return false;
    in.insert(in.end(), tmp, tmp + n);
    return true;
  };
  for (;;) {
    if (in.size() >= 4) {
      int32_t len = load<int32_t>(in.data());
      if (len < 4 || len > kMaxFrame) return {Err::IO, {}};
      if (in.size() >= 4 + size_t(len)) {
        const uint8_t* base = in.data();
        Reader r(base + 4, size_t(len));
        int32_t got = r.get<int32_t>();
        if (r.bad || got != corr) return {Err::IO, {}};
        return {Err::OK, std::vector<uint8_t>(r.p, base + 4 + len)};
      }
    }
    if (!readMore()) return {Err::IO, {}};
  }
}

Res<PartitionDesc> describePartition(Conn& c, const std::string& topic, int32_t partition,
                                     int32_t timeoutMs) {
  Writer w;
  w.putStr(topic);
  w.put<int32_t>(partition);
  auto res = c.call(Api::DescribePartition, w.buf, timeoutMs);
  if (res.err != Err::OK) return {res.err, {}};
  Reader r(res.value.data(), res.value.size());
  if (Code(r.get<int16_t>()) != Code::None) return {Err::IO, {}};
  PartitionDesc d;
  d.brokerId = r.get<int32_t>();
  d.leaderId = r.get<int32_t>();
  d.leaderEpoch = r.get<int32_t>();
  d.isLeader = r.get<int8_t>() != 0;
  d.logStartOffset = r.get<int64_t>();
  d.logEndOffset = r.get<int64_t>();
  d.highWatermark = r.get<int64_t>();
  int32_t n = r.get<int32_t>();
  for (int32_t i = 0; i < n && !r.bad; ++i) d.isr.push_back(r.get<int32_t>());
  d.truncating = r.get<int8_t>() != 0;
  d.lastEpoch = r.get<int32_t>();
  d.lastTruncatedTo = r.get<int64_t>();
  d.duplicatesBlocked = r.get<int64_t>();
  int32_t ne = r.get<int32_t>();
  for (int32_t i = 0; i < ne && !r.bad; ++i) {
    int32_t e = r.get<int32_t>();
    d.epochs.push_back({e, r.get<int64_t>()});
  }
  return r.bad ? Res<PartitionDesc>{Err::IO, {}} : Res<PartitionDesc>{Err::OK, std::move(d)};
}

Res<PartitionDesc> describePartition(const std::string& host, int32_t port,
                                     const std::string& topic, int32_t partition,
                                     int32_t timeoutMs) {
  Conn c;
  if (Err e = c.connect(host, port); e != Err::OK) return {e, {}};
  return describePartition(c, topic, partition, timeoutMs);
}

// ---- Producer -------------------------------------------------------------

Conn* Producer::connFor(int32_t brokerId) {
  auto it = conns_.find(brokerId);
  if (it != conns_.end() && it->second->ok()) return it->second.get();
  auto ba = brokers_.find(brokerId);
  if (ba == brokers_.end()) return nullptr;
  auto c = std::make_unique<Conn>();
  if (c->connect(ba->second.first, ba->second.second) != Err::OK) return nullptr;
  Conn* raw = c.get();
  conns_[brokerId] = std::move(c);
  return raw;
}

Conn* Producer::anyConn() {
  for (auto& [id, c] : conns_)
    if (c->ok()) return c.get();
  for (auto& [id, addr] : brokers_)
    if (Conn* c = connFor(id)) return c;
  for (auto& [host, port] : boot_) {
    auto c = std::make_unique<Conn>();
    if (c->connect(host, port) != Err::OK) continue;
    Conn* raw = c.get();
    conns_[-int32_t(conns_.size()) - 1] = std::move(c);  // bootstrap slot
    return raw;
  }
  return nullptr;
}

Err Producer::connect() {
  if (Err e = refreshMetadata(); e != Err::OK) return e;
  if (cfg_.enableIdempotence) return initProducerId();
  return Err::OK;
}

Err Producer::initProducerId() {
  Conn* c = anyConn();
  if (!c) return Err::IO;
  Writer w;
  auto res = c->call(Api::InitProducerId, w.buf, cfg_.timeoutMs);
  if (res.err != Err::OK) return res.err;
  Reader r(res.value.data(), res.value.size());
  if (Code(r.get<int16_t>()) != Code::None) return Err::IO;
  pid_ = r.get<int64_t>();
  pepoch_ = r.get<int16_t>();
  nextSeq_.clear();
  return r.bad ? Err::IO : Err::OK;
}

Err Producer::refreshMetadata() {
  Conn* c = anyConn();
  if (!c) return Err::IO;
  Writer w;
  w.put<int32_t>(0);  // all topics
  auto res = c->call(Api::Metadata, w.buf, 5000);
  if (res.err != Err::OK) {
    conns_.clear();
    return res.err;
  }
  Reader r(res.value.data(), res.value.size());
  if (Code(r.get<int16_t>()) != Code::None) return Err::IO;
  int32_t nb = r.get<int32_t>();
  brokers_.clear();
  for (int32_t i = 0; i < nb && !r.bad; ++i) {
    int32_t id = r.get<int32_t>();
    std::string host = r.getStr();
    int32_t port = r.get<int32_t>();
    brokers_[id] = {host, port};
  }
  int32_t nt = r.get<int32_t>();
  partitions_.clear();
  leaders_.clear();
  for (int32_t i = 0; i < nt && !r.bad; ++i) {
    std::string name = r.getStr();
    int32_t np = r.get<int32_t>();
    for (int32_t p = 0; p < np && !r.bad; ++p) {
      int32_t idx = r.get<int32_t>();
      int32_t leaderId = r.get<int32_t>();
      (void)r.get<int32_t>();  // leaderEpoch
      leaders_[{name, idx}] = leaderId;
    }
    partitions_[name] = np;
  }
  return r.bad ? Err::IO : Err::OK;
}

int32_t Producer::leaderOf(const std::string& topic, int32_t partition) {
  auto it = leaders_.find({topic, partition});
  return it == leaders_.end() ? 0 : it->second;
}

int32_t Producer::partitionCount(const std::string& topic) {
  auto it = partitions_.find(topic);
  return it == partitions_.end() ? 0 : it->second;
}

int32_t Producer::partitionFor(const std::string& topic, const std::optional<std::string>& key) {
  int32_t np = partitionCount(topic);
  if (np <= 0) return 0;
  if (key) return partitionForKey(*key, np);
  // Sticky: stay on one partition until its batch is flushed, so null-key
  // records still travel in large batches.
  auto it = sticky_.find(topic);
  if (it == sticky_.end()) return sticky_[topic] = 0;
  return it->second;
}

Err Producer::send(const std::string& topic, std::optional<std::string> key, std::string value,
                   std::vector<RecordMeta>* out) {
  int32_t np = partitionCount(topic);
  if (np <= 0) {
    if (Err e = refreshMetadata(); e != Err::OK) return e;
    np = partitionCount(topic);
    if (np <= 0) return Err::INVALID_CONFIG;
  }
  int32_t p = partitionFor(topic, key);
  auto& b = accum_[{topic, p}];
  if (b.records.empty()) b.firstMs = nowMs();
  b.bytes += value.size() + (key ? key->size() : 0) + 16;
  b.records.push_back(Record{std::move(key), std::move(value)});
  if (b.bytes >= size_t(cfg_.batchBytes)) return sendBatch(topic, p, b, out);
  return Err::OK;
}

Err Producer::sendBatch(const std::string& topic, int32_t partition, Batch& b,
                        std::vector<RecordMeta>* out) {
  if (b.records.empty()) return Err::OK;
  RecordBatch rb;
  rb.records = std::move(b.records);
  const size_t n = rb.records.size();
  b = Batch{};
  if (auto it = sticky_.find(topic); it != sticky_.end() && it->second == partition) {
    int32_t np = partitionCount(topic);
    if (np > 0) it->second = (partition + 1) % np;
  }

  const auto key = std::make_pair(topic, partition);
  const int64_t deadline = nowMs() + cfg_.deliveryTimeoutMs;

  // The batch is re-encoded each attempt. A plain retry re-stamps the SAME
  // producer id and sequence, so the bytes are identical and the broker
  // recognises it; only an identity reset changes them.
  for (;;) {
    const int32_t seq = cfg_.enableIdempotence ? nextSeq_[key] : -1;
    if (cfg_.enableIdempotence) {
      rb.producerId = pid_;
      rb.producerEpoch = pepoch_;
      rb.baseSequence = seq;
    }
    auto bytes = encode(rb);
    Writer w;
    w.put<int16_t>(cfg_.acks);
    w.put<int32_t>(cfg_.timeoutMs);
    w.putStr(topic);
    w.put<int32_t>(partition);
    w.putBytes(bytes.data(), bytes.size());

    int32_t leaderId = leaderOf(topic, partition);
    Conn* c = leaderId ? connFor(leaderId) : nullptr;
    if (c) {
      // Never block past the delivery deadline: a request timeout longer than
      // the delivery timeout makes the delivery timeout unenforceable, and a
      // lost response would then never be retried at all.
      int32_t wait = int32_t(std::min<int64_t>(cfg_.timeoutMs, deadline - nowMs()));
      if (wait <= 0) return Err::IO;
      auto res = c->call(Api::Produce, w.buf, wait);
      if (res.err == Err::OK) {
        Reader r(res.value.data(), res.value.size());
        Code code = Code(r.get<int16_t>());
        int64_t base = r.get<int64_t>();
        if (!r.bad) {
          if (code == Code::None) {
            // Only a successful batch advances the sequence. A batch still
            // being retried must keep the number it already has.
            if (cfg_.enableIdempotence) nextSeq_[key] = seq + int32_t(n);
            if (out)
              for (size_t i = 0; i < n; ++i) out->push_back({topic, partition, base + int64_t(i)});
            return Err::OK;
          }
          if (code == Code::BatchTooLarge) return Err::BATCH_TOO_LARGE;
          if (code == Code::UnknownProducerId || code == Code::InvalidProducerEpoch ||
              code == Code::OutOfOrderSequence) {
            // Our sequence no longer lines up with what the leader knows --
            // typically because uncommitted records were discarded by a
            // failover. Take a fresh identity and start a new sequence.
            // Deduplication of THIS batch is given up, as in Kafka.
            if (nowMs() >= deadline) return Err::IO;
            if (initProducerId() != Err::OK) {
              std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.retryBackoffMs));
              refreshMetadata();
            }
            continue;
          }
          // NotLeader / NotEnoughReplicas / RequestTimedOut are all retryable
          // with the SAME bytes. Giving up on a timed-out batch is what makes
          // the next batch reuse its sequence number for different records.
          if (code != Code::NotLeaderOrFollower && code != Code::NotEnoughReplicas &&
              code != Code::RequestTimedOut)
            return Err::IO;
        }
      } else {
        conns_.erase(leaderId);  // socket is bad; redial next attempt
      }
    }
    if (nowMs() >= deadline) return Err::IO;
    std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.retryBackoffMs));
    refreshMetadata();
  }
}

Err Producer::flush(std::vector<RecordMeta>* out) {
  for (auto& [k, b] : accum_) {
    if (b.records.empty()) continue;
    if (Err e = sendBatch(k.first, k.second, b, out); e != Err::OK) return e;
  }
  return Err::OK;
}

// ---- Consumer -------------------------------------------------------------

Err Consumer::refreshMetadata() {
  auto parse = [&](Conn& c) -> bool {
    Writer w;
    w.put<int32_t>(0);
    auto res = c.call(Api::Metadata, w.buf, 5000);
    if (res.err != Err::OK) return false;
    Reader r(res.value.data(), res.value.size());
    if (Code(r.get<int16_t>()) != Code::None) return false;
    int32_t nb = r.get<int32_t>();
    brokers_.clear();
    for (int32_t i = 0; i < nb && !r.bad; ++i) {
      int32_t id = r.get<int32_t>();
      std::string host = r.getStr();
      int32_t port = r.get<int32_t>();
      brokers_[id] = {host, port};
    }
    int32_t nt = r.get<int32_t>();
    for (int32_t i = 0; i < nt && !r.bad; ++i) {
      std::string name = r.getStr();
      int32_t np = r.get<int32_t>();
      for (int32_t p = 0; p < np && !r.bad; ++p) {
        int32_t idx = r.get<int32_t>();
        int32_t leaderId = r.get<int32_t>();
        (void)r.get<int32_t>();
        if (name == topic_ && idx == partition_) leaderId_ = leaderId;
      }
    }
    return !r.bad;
  };
  for (auto& [id, c] : conns_)
    if (c->ok() && parse(*c)) return Err::OK;
  for (auto& [id, addr] : brokers_) {
    Conn c;
    if (c.connect(addr.first, addr.second) == Err::OK && parse(c)) return Err::OK;
  }
  for (auto& [host, port] : boot_) {
    Conn c;
    if (c.connect(host, port) == Err::OK && parse(c)) return Err::OK;
  }
  return Err::IO;
}

Conn* Consumer::leaderConn() {
  if (!leaderId_) {
    if (refreshMetadata() != Err::OK) return nullptr;
  }
  auto it = conns_.find(leaderId_);
  if (it != conns_.end() && it->second->ok()) return it->second.get();
  auto ba = brokers_.find(leaderId_);
  if (ba == brokers_.end()) return nullptr;
  auto c = std::make_unique<Conn>();
  if (c->connect(ba->second.first, ba->second.second) != Err::OK) return nullptr;
  Conn* raw = c.get();
  conns_[leaderId_] = std::move(c);
  return raw;
}

Err Consumer::connect() { return refreshMetadata(); }

Res<std::vector<ConsumerRecord>> Consumer::poll(int32_t maxWaitMs, int32_t minBytes) {
  Writer w;
  w.put<int32_t>(kConsumerReplicaId);
  w.put<int32_t>(maxWaitMs);
  w.put<int32_t>(minBytes);
  w.putStr(topic_);
  w.put<int32_t>(partition_);
  w.put<int64_t>(position_);
  w.put<int32_t>(1 << 20);

  Conn* c = leaderConn();
  if (!c) return {Err::IO, {}};
  ++fetches_;
  auto res = c->call(Api::Fetch, w.buf, maxWaitMs + 5000);
  if (res.err != Err::OK) {
    conns_.erase(leaderId_);
    leaderId_ = 0;
    return {res.err, {}};
  }
  Reader r(res.value.data(), res.value.size());
  Code c2 = Code(r.get<int16_t>());
  hw_ = r.get<int64_t>();
  (void)r.get<int64_t>();  // logStartOffset
  auto [p, n] = r.getBytes();
  if (r.bad) return {Err::IO, {}};
  if (c2 == Code::OffsetOutOfRange) return {Err::OFFSET_OUT_OF_RANGE, {}};
  if (c2 == Code::NotLeaderOrFollower || c2 == Code::UnknownTopicOrPartition) {
    // Leadership moved. Drop the stale route and let the caller poll again.
    leaderId_ = 0;
    refreshMetadata();
    return {Err::OK, {}};
  }
  if (c2 != Code::None) return {Err::IO, {}};

  std::vector<ConsumerRecord> out;
  // A fetch returns whole batches, and the first one may start below the
  // requested offset. Drop anything before it.
  const int64_t want = position_;
  size_t pos = 0;
  while (pos + hdr::kSize <= size_t(n)) {
    int32_t len = load<int32_t>(p + pos + hdr::kBatchLength);
    size_t total = hdr::kLogOverhead + size_t(len);
    if (pos + total > size_t(n)) break;
    auto batch = decode(std::span<const uint8_t>(p + pos, total));
    if (!batch) return {Err::INVALID_BATCH, {}};
    for (size_t i = 0; i < batch->records.size(); ++i) {
      int64_t off = batch->baseOffset + int64_t(i);
      if (off < want) continue;
      out.push_back({off, batch->records[i].key, batch->records[i].value});
    }
    pos += total;
  }
  if (!out.empty()) position_ = out.back().offset + 1;
  return {Err::OK, std::move(out)};
}

Res<int64_t> Consumer::listOffset(int64_t timestamp) {
  Writer w;
  w.putStr(topic_);
  w.put<int32_t>(partition_);
  w.put<int64_t>(timestamp);
  Conn* conn = leaderConn();
  if (!conn) return {Err::IO, 0};
  auto res = conn->call(Api::ListOffsets, w.buf, 5000);
  if (res.err != Err::OK) return {res.err, 0};
  Reader r(res.value.data(), res.value.size());
  Code code = Code(r.get<int16_t>());
  int64_t off = r.get<int64_t>();
  if (r.bad || code != Code::None) return {Err::IO, 0};
  return {Err::OK, off};
}

}  // namespace ob
