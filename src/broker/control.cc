#include "broker/control.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>

namespace ob {

ControlLink::~ControlLink() {
  for (auto& p : peers_)
    if (p.fd >= 0) ::close(p.fd);
}

void ControlLink::build() {
  for (auto& p : peers_)
    if (p.fd >= 0) ::close(p.fd);
  peers_.clear();
  for (auto& b : broker_.cluster().brokers) {
    if (b.id == broker_.id()) continue;
    Peer p;
    p.brokerId = b.id;
    p.host = b.host;
    p.port = b.port;
    peers_.push_back(std::move(p));
  }
}

void ControlLink::startConnect(Peer& p) {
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
  if (!p.connecting) sendHeartbeat(p);
}

void ControlLink::drop(Peer& p, int64_t backoffMs) {
  if (p.fd >= 0) ::close(p.fd);
  p.fd = -1;
  p.connecting = false;
  p.inFlight = false;
  p.in.clear();
  p.out.clear();
  p.nextAttemptMs = nowMs() + backoffMs;
}

void ControlLink::sendHeartbeat(Peer& p) {
  if (p.fd < 0 || p.inFlight) return;
  auto reports = broker_.selfReport();
  Writer body;
  body.put<int32_t>(broker_.id());
  body.put<int32_t>(broker_.brokerEpoch());
  body.put<int32_t>(int32_t(reports.size()));
  for (auto& r : reports) {
    body.putStr(r.topic);
    body.put<int32_t>(r.index);
    body.put<int8_t>(r.isLeader ? 1 : 0);
    body.put<int32_t>(r.leaderId);
    body.put<int32_t>(r.leaderEpoch);
    body.put<int64_t>(r.logEndOffset);
    body.put<int32_t>(r.lastEpoch);
    body.put<int32_t>(int32_t(r.isr.size()));
    for (int32_t i : r.isr) body.put<int32_t>(i);
  }
  Writer w;
  w.put<int32_t>(int32_t(8 + body.buf.size()));
  w.put<int16_t>(int16_t(Api::Heartbeat));
  w.put<int16_t>(0);
  w.put<int32_t>(++p.corrId);
  w.buf.insert(w.buf.end(), body.buf.begin(), body.buf.end());
  p.out.insert(p.out.end(), w.buf.begin(), w.buf.end());
  p.inFlight = true;
  p.lastSentMs = nowMs();
}

void ControlLink::consumeFrame(Peer& p, const uint8_t* body, size_t n) {
  Reader r(body, n);
  (void)r.get<int32_t>();  // correlationId
  Code c = Code(r.get<int16_t>());
  p.inFlight = false;
  if (r.bad || c == Code::InvalidRequest) return;
  if (c == Code::StaleBrokerEpoch) return;  // we restarted; peer will catch up

  int32_t responderId = r.get<int32_t>();
  (void)r.get<int32_t>();  // responder's view of the controller
  int32_t ctrlEpoch = r.get<int32_t>();
  bool isController = r.get<int8_t>() != 0;
  if (r.bad) return;
  broker_.notePeerAlive(responderId, nowMs());
  broker_.observeControllerEpoch(ctrlEpoch);
  if (!isController) return;

  std::vector<LeaderAndIsr> v;
  int32_t np = r.get<int32_t>();
  for (int32_t i = 0; i < np && !r.bad; ++i) {
    LeaderAndIsr l;
    l.topic = r.getStr();
    l.index = r.get<int32_t>();
    l.leaderId = r.get<int32_t>();
    l.leaderEpoch = r.get<int32_t>();
    int32_t ni = r.get<int32_t>();
    for (int32_t j = 0; j < ni && !r.bad; ++j) l.isr.push_back(r.get<int32_t>());
    v.push_back(std::move(l));
  }
  if (!r.bad) broker_.applyLeadership(v, ctrlEpoch);
}

void ControlLink::onReadable(Peer& p) {
  uint8_t tmp[32 * 1024];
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

void ControlLink::flush(Peer& p) {
  size_t sent = 0;
  while (sent < p.out.size()) {
    ssize_t n = eintr([&] { return ::write(p.fd, p.out.data() + sent, p.out.size() - sent); });
    if (n <= 0) break;
    sent += size_t(n);
  }
  if (sent) p.out.erase(p.out.begin(), p.out.begin() + sent);
}

void ControlLink::addPollFds(std::vector<pollfd>& pfds) {
  for (auto& p : peers_) {
    if (p.fd < 0) continue;
    short ev = p.connecting ? POLLOUT : short(POLLIN | (p.out.empty() ? 0 : POLLOUT));
    pfds.push_back({p.fd, ev, 0});
  }
}

void ControlLink::handleEvents(const pollfd* pfds, size_t n) {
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
      sendHeartbeat(p);
    }
    if (p.fd >= 0 && (pf.revents & POLLIN)) onReadable(p);
    if (p.fd >= 0 && !p.out.empty()) flush(p);
  }
}

void ControlLink::tick() {
  int64_t t = nowMs();
  for (auto& p : peers_) {
    if (p.fd < 0) {
      if (t >= p.nextAttemptMs) startConnect(p);
      continue;
    }
    if (p.connecting) continue;
    // A heartbeat that never comes back must not wedge the link: give up on it
    // after the session timeout and reconnect, so liveness can recover.
    if (p.inFlight && t - p.lastSentMs > broker_.config().brokerSessionTimeoutMs) {
      drop(p, 100);
      continue;
    }
    if (!p.inFlight && t - p.lastSentMs >= broker_.config().heartbeatIntervalMs)
      sendHeartbeat(p);
    if (!p.out.empty()) flush(p);
  }
}

}  // namespace ob
