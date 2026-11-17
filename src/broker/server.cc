#include "broker/server.h"

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>

namespace ob {

static constexpr int kFrameHdr = 4;
static constexpr int kReqHdr = 8;  // apiKey + apiVersion + correlationId

static bool setNonBlocking(int fd) {
  int fl = ::fcntl(fd, F_GETFL, 0);
  return fl >= 0 && ::fcntl(fd, F_SETFL, fl | O_NONBLOCK) == 0;
}

Err Server::listenOn(int32_t port) {
  listenFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listenFd_ < 0) return Err::IO;
  int one = 1;
  ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = htons(uint16_t(port));
  if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) return Err::IO;
  socklen_t sl = sizeof a;
  if (::getsockname(listenFd_, reinterpret_cast<sockaddr*>(&a), &sl) != 0) return Err::IO;
  port_ = ntohs(a.sin_port);
  broker_.setBoundPort(port_);
  if (::listen(listenFd_, 64) != 0) return Err::IO;
  if (!setNonBlocking(listenFd_)) return Err::IO;
  return Err::OK;
}

void Server::acceptNew() {
  for (;;) {
    int fd = eintr([&] { return ::accept(listenFd_, nullptr, nullptr); });
    if (fd < 0) return;
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    setNonBlocking(fd);
    Conn c;
    c.fd = fd;
    c.id = nextConnId_++;
    conns_[fd] = std::move(c);
  }
}

void Server::queue(int connId, int32_t corrId, const std::vector<uint8_t>& body) {
  for (auto& [fd, c] : conns_) {
    if (c.id != connId) continue;
    Writer w;
    w.put<int32_t>(int32_t(sizeof(int32_t) + body.size()));  // frame length
    w.put<int32_t>(corrId);
    c.out.insert(c.out.end(), w.buf.begin(), w.buf.end());
    c.out.insert(c.out.end(), body.begin(), body.end());
    return;
  }
}

bool Server::onReadable(Conn& c) {
  uint8_t tmp[64 * 1024];
  for (;;) {
    ssize_t n = eintr([&] { return ::read(c.fd, tmp, sizeof tmp); });
    if (n == 0) return false;  // peer closed
    if (n < 0) break;          // EAGAIN
    c.in.insert(c.in.end(), tmp, tmp + n);
  }
  size_t pos = 0;
  while (c.in.size() - pos >= kFrameHdr) {
    int32_t len = load<int32_t>(c.in.data() + pos);
    if (len < kReqHdr || len > kMaxFrame) return false;  // malformed; drop peer
    if (c.in.size() - pos - kFrameHdr < size_t(len)) break;
    const uint8_t* p = c.in.data() + pos + kFrameHdr;
    Reader r(p, size_t(len));
    Api api = Api(r.get<int16_t>());
    (void)r.get<int16_t>();  // apiVersion
    int32_t corrId = r.get<int32_t>();
    if (!r.bad) {
      if (auto resp = broker_.onRequest(c.id, api, corrId, r)) queue(c.id, corrId, *resp);
    }
    pos += kFrameHdr + size_t(len);
  }
  if (pos) c.in.erase(c.in.begin(), c.in.begin() + pos);
  return true;
}

void Server::drain(Conn& c) {
  size_t sent = 0;
  while (sent < c.out.size()) {
    ssize_t n = eintr([&] { return ::write(c.fd, c.out.data() + sent, c.out.size() - sent); });
    if (n <= 0) break;
    sent += size_t(n);
  }
  if (sent) c.out.erase(c.out.begin(), c.out.begin() + sent);
}

void Server::closeConn(int fd) {
  auto it = conns_.find(fd);
  if (it == conns_.end()) return;
  broker_.dropConnection(it->second.id);
  ::close(fd);
  conns_.erase(it);
}

void Server::runLoop() {
  running_ = true;
  fetcher_.build();
  control_.build();
  std::vector<Deferred> ready;
  std::vector<pollfd> pfds;
  while (!stop_.load(std::memory_order_acquire)) {
    pfds.clear();
    pfds.push_back({listenFd_, POLLIN, 0});
    for (auto& [fd, c] : conns_)
      pfds.push_back({fd, short(POLLIN | (c.out.empty() ? 0 : POLLOUT)), 0});
    // Outbound replica-fetch sockets share this loop, so only one thread ever
    // appends to a Log.
    const size_t serverFds = pfds.size();
    fetcher_.addPollFds(pfds);
    const size_t afterFetcher = pfds.size();
    control_.addPollFds(pfds);

    int rc = eintr([&] { return ::poll(pfds.data(), pfds.size(), 20); });
    if (rc < 0) break;

    std::vector<int> dead;
    for (size_t i = 0; i < serverFds; ++i) {
      const pollfd& pf = pfds[i];
      if (!pf.revents) continue;
      if (pf.fd == listenFd_) {
        acceptNew();
        continue;
      }
      auto it = conns_.find(pf.fd);
      if (it == conns_.end()) continue;
      if (pf.revents & (POLLIN | POLLHUP | POLLERR)) {
        if (!onReadable(it->second)) {
          dead.push_back(pf.fd);
          continue;
        }
      }
      if (pf.revents & POLLOUT) drain(it->second);
    }
    for (int fd : dead) closeConn(fd);

    fetcher_.handleEvents(pfds.data() + serverFds, afterFetcher - serverFds);
    control_.handleEvents(pfds.data() + afterFetcher, pfds.size() - afterFetcher);
    control_.tick();

    // ISR maintenance, controller election, plus parked produce/fetch whose
    // condition now holds.
    ready.clear();
    broker_.tick(ready);
    // Leadership moved: re-point the replica fetcher at the new leaders.
    if (broker_.takeLeadershipDirty()) fetcher_.build();
    fetcher_.tick();
    for (auto& d : ready) queue(d.connId, d.corrId, d.body);
    for (auto& [fd, c] : conns_)
      if (!c.out.empty()) drain(c);
  }
  for (auto& [fd, c] : conns_) ::close(fd);
  conns_.clear();
  running_ = false;
}

Err Server::start() {
  stop_ = false;
  thread_ = std::thread([this] { runLoop(); });
  while (!running_.load(std::memory_order_acquire)) std::this_thread::yield();
  return Err::OK;
}

void Server::stop() {
  stop_ = true;
  if (thread_.joinable()) thread_.join();
  if (listenFd_ >= 0) {
    ::close(listenFd_);
    listenFd_ = -1;
  }
}

}  // namespace ob
