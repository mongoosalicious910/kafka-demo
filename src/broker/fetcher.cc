#include "broker/fetcher.h"

#include <fcntl.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>

#include "log/record_batch.h"

namespace ob {

ReplicaFetcher::~ReplicaFetcher() {
  for (auto& p : peers_)
    if (p.fd >= 0) ::close(p.fd);
}

void ReplicaFetcher::build() {
  for (auto& p : peers_)
    if (p.fd >= 0) ::close(p.fd);
  peers_.clear();
  for (Partition* part : broker_.allPartitions()) {
    // leaderId(), not isLeader(): a partition awaiting controller confirmation
    // is not yet leader, but must not fetch from itself either.
    if (part->leaderId() == broker_.id()) continue;
    int32_t leader = part->leaderId();
    auto it = std::find_if(peers_.begin(), peers_.end(),
                           [&](const Peer& p) { return p.brokerId == leader; });
    if (it == peers_.end()) {
      const BrokerAddr* a = broker_.cluster().broker(leader);
      if (!a) continue;
      Peer p;
      p.brokerId = a->id;
      p.host = a->host;
      p.port = a->port;
      peers_.push_back(std::move(p));
      it = std::prev(peers_.end());
    }
    it->parts.push_back({part->topic(), part->index()});
  }
}

void ReplicaFetcher::startConnect(Peer& p) {
  p.fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (p.fd < 0) return drop(p, 200);
  int fl = ::fcntl(p.fd, F_GETFL, 0);
  ::fcntl(p.fd, F_SETFL, fl | O_NONBLOCK);
  int one = 1;
  ::setsockopt(p.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(p.port));
  if (::inet_pton(AF_INET, p.host.c_str(), &a.sin_addr) != 1) return drop(p, 1000);
  int rc = ::connect(p.fd, reinterpret_cast<sockaddr*>(&a), sizeof a);
  if (rc != 0 && errno != EINPROGRESS) return drop(p, 200);
  p.connecting = (rc != 0);
  p.in.clear();
  p.out.clear();
  p.inFlight = false;
  if (!p.connecting) sendNext(p);
}

void ReplicaFetcher::drop(Peer& p, int64_t backoffMs) {
  if (p.fd >= 0) ::close(p.fd);
  p.fd = -1;
  p.connecting = false;
  p.inFlight = false;
  p.in.clear();
  p.out.clear();
  p.nextAttemptMs = nowMs() + backoffMs;
}

void ReplicaFetcher::sendNext(Peer& p) {
  if (p.parts.empty() || p.inFlight || p.fd < 0) return;
  auto [topic, idx] = p.parts[p.cursor % p.parts.size()];
  p.cursor = (p.cursor + 1) % p.parts.size();
  Partition* part = broker_.partition(topic, idx);
  if (!part) return;
  p.curTopic = topic;
  p.curPart = idx;
  p.corrId++;

  Writer body;
  Api api;
  if (part->needsTruncation()) {
    // Before appending anything, find out where this replica's last epoch
    // ended according to the CURRENT leader. Truncating to our own
    // high-water mark instead is the classic divergence bug (KIP-101).
    api = Api::OffsetForLeaderEpoch;
    body.putStr(topic);
    body.put<int32_t>(idx);
    body.put<int32_t>(part->log().lastEpoch());
    p.curIsTruncate = true;
  } else {
    api = Api::Fetch;
    body.put<int32_t>(broker_.id());  // replicaId: this is a follower fetch
    body.put<int32_t>(broker_.config().replicaFetchWaitMs);
    body.put<int32_t>(1);
    body.putStr(topic);
    body.put<int32_t>(idx);
    body.put<int64_t>(part->log().logEndOffset());
    body.put<int32_t>(broker_.config().replicaFetchMaxBytes);
    p.curIsTruncate = false;
  }

  Writer w;
  w.put<int32_t>(int32_t(8 + body.buf.size()));
  w.put<int16_t>(int16_t(api));
  w.put<int16_t>(0);
  w.put<int32_t>(p.corrId);
  w.buf.insert(w.buf.end(), body.buf.begin(), body.buf.end());
  p.out.insert(p.out.end(), w.buf.begin(), w.buf.end());
  p.inFlight = true;
}

void ReplicaFetcher::consumeFrame(Peer& p, const uint8_t* body, size_t n) {
  Reader r(body, n);
  (void)r.get<int32_t>();  // correlationId
  Code c = Code(r.get<int16_t>());
  const bool wasTruncate = p.curIsTruncate;
  p.inFlight = false;
  p.curIsTruncate = false;

  Partition* part = broker_.partition(p.curTopic, p.curPart);

  if (wasTruncate) {
    int64_t endOffset = r.get<int64_t>();
    if (r.bad) return drop(p, 200);
    if (!part) return;
    if (c != Code::None) return;  // leader moved again; retry next tick
    int64_t before = part->log().logEndOffset();
    if (endOffset < before) {
      if (part->log().truncateTo(endOffset) != Err::OK) return;
      part->noteTruncation(endOffset);
      ++truncations_;
      std::fprintf(stderr,
                   "[broker %d] TRUNCATE %s-%d: %lld -> %lld (discarded %lld "
                   "uncommitted records past the end of epoch %d)\n",
                   broker_.id(), p.curTopic.c_str(), p.curPart, (long long)before,
                   (long long)endOffset, (long long)(before - endOffset),
                   part->log().lastEpoch());
    }
    part->clearTruncation();
    return;
  }

  int64_t hw = r.get<int64_t>();
  (void)r.get<int64_t>();  // logStartOffset
  auto [data, len] = r.getBytes();
  if (r.bad) return drop(p, 200);
  if (!part) return;
  if (c == Code::NotLeaderOrFollower) return;  // the controller will re-point us
  if (c == Code::OffsetOutOfRange) {
    // Either we ran off the back of the leader's log, or we are ahead of it.
    // Both are answered by re-validating against the leader's epoch map.
    part->requireTruncation();
    return;
  }
  if (c != Code::None) return;

  size_t pos = 0;
  while (pos + hdr::kSize <= size_t(len)) {
    int32_t blen = load<int32_t>(data + pos + hdr::kBatchLength);
    size_t total = hdr::kLogOverhead + size_t(blen);
    if (pos + total > size_t(len)) break;
    // Verbatim: the leader's offsets and epoch are preserved (I4).
    if (part->log().appendReplicated(std::span<const uint8_t>(data + pos, total)) != Err::OK)
      break;
    ++appended_;
    pos += total;
  }
  // The leader's high-water mark; a follower never serves above it.
  part->setHighWatermarkFromLeader(hw);
}

void ReplicaFetcher::onReadable(Peer& p) {
  uint8_t tmp[64 * 1024];
  for (;;) {
    ssize_t n = eintr([&] { return ::read(p.fd, tmp, sizeof tmp); });
    if (n == 0) return drop(p, 200);
    if (n < 0) break;
    p.in.insert(p.in.end(), tmp, tmp + n);
  }
  size_t pos = 0;
  while (p.in.size() - pos >= 4) {
    int32_t len = load<int32_t>(p.in.data() + pos);
    if (len < 4 || len > kMaxFrame) return drop(p, 500);
    if (p.in.size() - pos - 4 < size_t(len)) break;
    consumeFrame(p, p.in.data() + pos + 4, size_t(len));
    pos += 4 + size_t(len);
    if (p.fd < 0) return;
  }
  if (pos) p.in.erase(p.in.begin(), p.in.begin() + pos);
}

void ReplicaFetcher::addPollFds(std::vector<pollfd>& pfds) {
  for (auto& p : peers_) {
    if (p.fd < 0) continue;
    short ev = p.connecting ? POLLOUT : short(POLLIN | (p.out.empty() ? 0 : POLLOUT));
    pfds.push_back({p.fd, ev, 0});
  }
}

void ReplicaFetcher::handleEvents(const pollfd* pfds, size_t n) {
  for (size_t i = 0; i < n; ++i) {
    const pollfd& pf = pfds[i];
    if (!pf.revents) continue;
    auto it = std::find_if(peers_.begin(), peers_.end(),
                           [&](const Peer& p) { return p.fd == pf.fd; });
    if (it == peers_.end()) continue;
    Peer& p = *it;
    if (pf.revents & (POLLERR | POLLHUP)) {
      drop(p, 200);
      continue;
    }
    if (p.connecting && (pf.revents & POLLOUT)) {
      int err = 0;
      socklen_t sl = sizeof err;
      ::getsockopt(p.fd, SOL_SOCKET, SO_ERROR, &err, &sl);
      if (err != 0) {
        drop(p, 200);
        continue;
      }
      p.connecting = false;
      sendNext(p);
    }
    if (p.fd >= 0 && (pf.revents & POLLIN)) onReadable(p);
    if (p.fd >= 0 && (pf.revents & POLLOUT) && !p.out.empty()) {
      size_t sent = 0;
      while (sent < p.out.size()) {
        ssize_t n = eintr([&] { return ::write(p.fd, p.out.data() + sent, p.out.size() - sent); });
        if (n <= 0) break;
        sent += size_t(n);
      }
      if (sent) p.out.erase(p.out.begin(), p.out.begin() + sent);
    }
  }
}

void ReplicaFetcher::tick() {
  int64_t t = nowMs();
  for (auto& p : peers_) {
    if (p.fd < 0) {
      if (t >= p.nextAttemptMs) startConnect(p);
      continue;
    }
    if (!p.connecting && !p.inFlight) sendNext(p);
    if (!p.out.empty()) {
      size_t sent = 0;
      while (sent < p.out.size()) {
        ssize_t n = eintr([&] { return ::write(p.fd, p.out.data() + sent, p.out.size() - sent); });
        if (n <= 0) break;
        sent += size_t(n);
      }
      if (sent) p.out.erase(p.out.begin(), p.out.begin() + sent);
    }
  }
}

}  // namespace ob
