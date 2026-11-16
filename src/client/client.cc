#include "client/client.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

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

Res<PartitionDesc> describePartition(Conn& c, const std::string& topic, int32_t partition) {
  Writer w;
  w.putStr(topic);
  w.put<int32_t>(partition);
  auto res = c.call(Api::DescribePartition, w.buf, 5000);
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
  return r.bad ? Res<PartitionDesc>{Err::IO, {}} : Res<PartitionDesc>{Err::OK, std::move(d)};
}

Res<PartitionDesc> describePartition(const std::string& host, int32_t port,
                                     const std::string& topic, int32_t partition) {
  Conn c;
  if (Err e = c.connect(host, port); e != Err::OK) return {e, {}};
  return describePartition(c, topic, partition);
}

// ---- Producer -------------------------------------------------------------

Err Producer::connect() {
  if (Err e = conn_.connect(host_, port_); e != Err::OK) return e;
  return refreshMetadata();
}

Code Producer::createTopic(const std::string& topic, int32_t partitions) {
  Writer w;
  w.putStr(topic);
  w.put<int32_t>(partitions);
  w.put<int16_t>(1);
  auto res = conn_.call(Api::CreateTopic, w.buf, cfg_.timeoutMs);
  if (res.err != Err::OK) return Code::IoError;
  Reader r(res.value.data(), res.value.size());
  Code c = Code(r.get<int16_t>());
  if (c == Code::None) refreshMetadata();
  return c;
}

Err Producer::refreshMetadata() {
  Writer w;
  w.put<int32_t>(0);  // all topics
  auto res = conn_.call(Api::Metadata, w.buf, cfg_.timeoutMs);
  if (res.err != Err::OK) return res.err;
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
  size_t n = rb.records.size();
  auto bytes = encode(rb);
  b = Batch{};
  // Rotate the sticky partition once its batch has gone.
  if (auto it = sticky_.find(topic); it != sticky_.end() && it->second == partition) {
    int32_t np = partitionCount(topic);
    if (np > 0) it->second = (partition + 1) % np;
  }
  Writer w;
  w.put<int16_t>(cfg_.acks);
  w.put<int32_t>(cfg_.timeoutMs);
  w.putStr(topic);
  w.put<int32_t>(partition);
  w.putBytes(bytes.data(), bytes.size());
  auto res = conn_.call(Api::Produce, w.buf, cfg_.timeoutMs);
  if (res.err != Err::OK) return res.err;
  Reader r(res.value.data(), res.value.size());
  Code c = Code(r.get<int16_t>());
  int64_t base = r.get<int64_t>();
  if (r.bad) return Err::IO;
  if (c == Code::BatchTooLarge) return Err::BATCH_TOO_LARGE;
  if (c != Code::None) return Err::IO;
  if (out)
    for (size_t i = 0; i < n; ++i)
      out->push_back({topic, partition, base + int64_t(i)});
  return Err::OK;
}

Err Producer::flush(std::vector<RecordMeta>* out) {
  for (auto& [k, b] : accum_) {
    if (b.records.empty()) continue;
    if (Err e = sendBatch(k.first, k.second, b, out); e != Err::OK) return e;
  }
  return Err::OK;
}

// ---- Consumer -------------------------------------------------------------

Err Consumer::connect() { return conn_.connect(host_, port_); }

Res<std::vector<ConsumerRecord>> Consumer::poll(int32_t maxWaitMs, int32_t minBytes) {
  Writer w;
  w.put<int32_t>(kConsumerReplicaId);
  w.put<int32_t>(maxWaitMs);
  w.put<int32_t>(minBytes);
  w.putStr(topic_);
  w.put<int32_t>(partition_);
  w.put<int64_t>(position_);
  w.put<int32_t>(1 << 20);
  ++fetches_;
  auto res = conn_.call(Api::Fetch, w.buf, maxWaitMs + 5000);
  if (res.err != Err::OK) return {res.err, {}};
  Reader r(res.value.data(), res.value.size());
  Code c = Code(r.get<int16_t>());
  hw_ = r.get<int64_t>();
  (void)r.get<int64_t>();  // logStartOffset
  auto [p, n] = r.getBytes();
  if (r.bad) return {Err::IO, {}};
  if (c == Code::OffsetOutOfRange) return {Err::OFFSET_OUT_OF_RANGE, {}};
  if (c != Code::None) return {Err::IO, {}};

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
  auto res = conn_.call(Api::ListOffsets, w.buf, 5000);
  if (res.err != Err::OK) return {res.err, 0};
  Reader r(res.value.data(), res.value.size());
  Code c = Code(r.get<int16_t>());
  int64_t off = r.get<int64_t>();
  if (r.bad || c != Code::None) return {Err::IO, 0};
  return {Err::OK, off};
}

}  // namespace ob
