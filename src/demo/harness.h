#pragma once
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "client/client.h"

namespace obdemo {
namespace fs = std::filesystem;
using namespace std::chrono;

// Starts and controls REAL broker processes. The demo fakes nothing; this is
// the same machinery the failure tests use.
struct Node {
  int32_t id = 0;
  int32_t port = 0;
  pid_t pid = -1;
  fs::path dir;
  bool stopped = false;
  bool dead = false;
};

inline int32_t freePort() {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = 0;
  ::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a);
  socklen_t sl = sizeof a;
  ::getsockname(fd, reinterpret_cast<sockaddr*>(&a), &sl);
  ::close(fd);
  return ntohs(a.sin_port);
}

inline bool canConnect(int32_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(port));
  ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
  bool ok = ::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0;
  ::close(fd);
  return ok;
}

template <class F>
bool waitFor(F pred, int timeoutMs = 20000) {
  auto deadline = steady_clock::now() + milliseconds(timeoutMs);
  while (steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(milliseconds(5));
  }
  return pred();
}

class Harness {
 public:
  Harness(std::string brokerBin, fs::path root)
      : bin_(std::move(brokerBin)), root_(std::move(root)) {}
  ~Harness() { shutdown(); }

  bool launch(int n, const std::string& topic, int32_t parts, int minIsr, int64_t lagMs) {
    topic_ = topic;
    minIsr_ = minIsr;
    lagMs_ = lagMs;
    fs::create_directories(root_);
    std::string cfg;
    for (int i = 0; i < n; ++i) {
      Node nd;
      nd.id = i + 1;
      nd.port = freePort();
      nd.dir = root_ / ("b" + std::to_string(nd.id));
      fs::create_directories(nd.dir);
      nodes.push_back(nd);
      cfg += "broker " + std::to_string(nd.id) + " 127.0.0.1 " + std::to_string(nd.port) + "\n";
    }
    cfg += "topic " + topic + " " + std::to_string(parts) + "\n";
    for (int32_t p = 0; p < parts; ++p) {
      std::string reps;
      for (int i = 0; i < n; ++i) reps += (i ? "," : "") + std::to_string(((p + i) % n) + 1);
      cfg += "partition " + topic + " " + std::to_string(p) + " leader " +
             std::to_string((p % n) + 1) + " replicas " + reps + "\n";
    }
    config_ = (root_ / "cluster.conf").string();
    std::ofstream(config_) << cfg;
    for (auto& nd : nodes) spawn(nd);
    for (auto& nd : nodes)
      if (!waitFor([&] { return canConnect(nd.port); }, 15000)) return false;
    return true;
  }

  void spawn(Node& n) {
    pid_t pid = ::fork();
    if (pid == 0) {
      std::string a1 = "--id=" + std::to_string(n.id), a2 = "--config=" + config_,
                  a3 = "--dir=" + n.dir.string(), a4 = "--min-isr=" + std::to_string(minIsr_),
                  a5 = "--lag-ms=" + std::to_string(lagMs_);
      if (!std::freopen("/dev/null", "w", stdout)) ::_exit(126);
      if (!std::freopen((n.dir.string() + "/broker.log").c_str(), "a", stderr)) ::_exit(126);
      ::execl(bin_.c_str(), bin_.c_str(), a1.c_str(), a2.c_str(), a3.c_str(), a4.c_str(),
              a5.c_str(), nullptr);
      ::_exit(127);
    }
    n.pid = pid;
    n.dead = false;
    n.stopped = false;
  }

  Node& node(int32_t id) {
    for (auto& n : nodes)
      if (n.id == id) return n;
    return nodes[0];
  }
  void pause(int32_t id) {
    ::kill(node(id).pid, SIGSTOP);
    node(id).stopped = true;
  }
  void resume(int32_t id) {
    ::kill(node(id).pid, SIGCONT);
    node(id).stopped = false;
  }
  void kill9(int32_t id) {
    Node& n = node(id);
    if (n.stopped) ::kill(n.pid, SIGCONT);
    ::kill(n.pid, SIGKILL);
    int st;
    ::waitpid(n.pid, &st, 0);
    n.pid = -1;
    n.dead = true;
    conns_.erase(id);
  }
  void restart(int32_t id) {
    Node& n = node(id);
    conns_.erase(id);
    spawn(n);
    waitFor([&] { return canConnect(n.port); }, 15000);
  }
  void shutdown() {
    for (auto& n : nodes)
      if (n.pid > 0) {
        if (n.stopped) ::kill(n.pid, SIGCONT);
        ::kill(n.pid, SIGKILL);
        int st;
        ::waitpid(n.pid, &st, 0);
        n.pid = -1;
      }
  }

  ob::Bootstrap bootstrap() const {
    ob::Bootstrap b;
    for (auto& n : nodes)
      if (!n.dead) b.push_back({"127.0.0.1", n.port});
    return b;
  }
  // Persistent connection per broker. Dialling a fresh socket for every poll
  // burns through ephemeral ports in a couple of minutes and makes the view
  // flicker, which looks exactly like a cluster fault that is not happening.
  // A frozen process still ACCEPTS the connection but never answers, so a
  // normal timeout would stall the whole view for seconds at exactly the
  // moments we pause machines on purpose. Never query a frozen node, and keep
  // the timeout short for everyone else.
  ob::Res<ob::PartitionDesc> describe(int32_t id) {
    Node& n = node(id);
    if (n.dead || n.stopped) return {ob::Err::IO, {}};
    auto& slot = conns_[id];
    if (!slot || !slot->ok()) {
      slot = std::make_unique<ob::Conn>();
      if (slot->connect("127.0.0.1", n.port) != ob::Err::OK) {
        slot.reset();
        return {ob::Err::IO, {}};
      }
    }
    auto r = ob::describePartition(*slot, topic_, 0, 400);
    if (r.err != ob::Err::OK) slot.reset();  // redial next time
    return r;
  }
  void dropConn(int32_t id) { conns_.erase(id); }
  int32_t currentLeader() {
    int32_t best = 0, bestEpoch = -1;
    for (auto& n : nodes) {
      if (n.dead || n.stopped) continue;
      auto d = describe(n.id);
      if (d.err == ob::Err::OK && d.value.isLeader && d.value.leaderEpoch > bestEpoch)
        bestEpoch = d.value.leaderEpoch, best = d.value.brokerId;
    }
    return best;
  }

  std::vector<Node> nodes;
  std::string topic_;

 private:
  std::map<int32_t, std::unique_ptr<ob::Conn>> conns_;
  std::string bin_, config_;
  fs::path root_;
  int minIsr_ = 2;
  int64_t lagMs_ = 30000;
};

}  // namespace obdemo
