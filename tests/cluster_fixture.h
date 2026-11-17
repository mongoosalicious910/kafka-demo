#pragma once
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "client/client.h"

namespace obtest {
namespace fs = std::filesystem;
using namespace std::chrono;

// Wait for a condition rather than sleeping. Returns false on timeout.
template <class F>
bool waitFor(F pred, int timeoutMs = 10000) {
  auto deadline = steady_clock::now() + milliseconds(timeoutMs);
  while (steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(milliseconds(2));
  }
  return pred();
}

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

// A cluster of real broker PROCESSES. Processes, not threads, because the
// acceptance tests need SIGSTOP and SIGKILL on individual brokers.
class Cluster : public ::testing::Test {
 protected:
  struct Node {
    int32_t id = 0;
    int32_t port = 0;
    pid_t pid = -1;
    fs::path dir;
    bool stopped = false;
    bool dead = false;
  };

  void SetUp() override {
    root = fs::temp_directory_path() /
           ("ob-m3-" + std::to_string(::getpid()) + "-" + std::to_string(++seq));
    fs::create_directories(root);
  }
  void TearDown() override {
    for (auto& n : nodes)
      if (n.pid > 0) {
        if (n.stopped) ::kill(n.pid, SIGCONT);
        ::kill(n.pid, SIGKILL);
        int st;
        ::waitpid(n.pid, &st, 0);
      }
    std::error_code ec;
    fs::remove_all(root, ec);
  }

  static std::string brokerBin() {
    if (const char* e = ::getenv("ORDERBUS_BROKER_BIN")) return e;
    return "./orderbus-broker";
  }

  // nParts partitions, each replicated on all nBrokers, leadership spread
  // round-robin.
  void launch(int nBrokers, const std::string& topic, int32_t nParts, int minIsr = 2,
              int64_t lagMs = 1500) {
    topic_ = topic;
    std::string cfg;
    for (int i = 0; i < nBrokers; ++i) {
      Node n;
      n.id = i + 1;
      n.port = freePort();
      n.dir = root / ("b" + std::to_string(n.id));
      fs::create_directories(n.dir);
      nodes.push_back(n);
      cfg += "broker " + std::to_string(n.id) + " 127.0.0.1 " + std::to_string(n.port) + "\n";
    }
    cfg += "topic " + topic + " " + std::to_string(nParts) + "\n";
    for (int32_t p = 0; p < nParts; ++p) {
      std::string reps;
      for (int i = 0; i < nBrokers; ++i)
        reps += (i ? "," : "") + std::to_string(((p + i) % nBrokers) + 1);
      cfg += "partition " + topic + " " + std::to_string(p) + " leader " +
             std::to_string((p % nBrokers) + 1) + " replicas " + reps + "\n";
    }
    configPath = (root / "cluster.conf").string();
    std::ofstream(configPath) << cfg;

    for (auto& n : nodes) spawn(n, minIsr, lagMs);
    for (auto& n : nodes)
      ASSERT_TRUE(waitFor([&] { return canConnect(n.port); }))
          << "broker " << n.id << " never listened on " << n.port;
  }

  void spawn(Node& n, int minIsr, int64_t lagMs) {
    pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      std::string bin = brokerBin();
      std::string a1 = "--id=" + std::to_string(n.id);
      std::string a2 = "--config=" + configPath;
      std::string a3 = "--dir=" + n.dir.string();
      std::string a4 = "--min-isr=" + std::to_string(minIsr);
      std::string a5 = "--lag-ms=" + std::to_string(lagMs);
      ::freopen("/dev/null", "w", stdout);
      ::execl(bin.c_str(), bin.c_str(), a1.c_str(), a2.c_str(), a3.c_str(), a4.c_str(),
              a5.c_str(), nullptr);
      ::_exit(127);
    }
    n.pid = pid;
    n.dead = false;
    n.stopped = false;
    minIsr_ = minIsr;
    lagMs_ = lagMs;
  }

  Node& node(int32_t id) {
    for (auto& n : nodes)
      if (n.id == id) return n;
    ADD_FAILURE() << "no broker " << id;
    return nodes[0];
  }
  // A stalled replica: unresponsive, but the socket stays open. This is what
  // exercises timeout-based ISR detection rather than connection-refused.
  void pause(int32_t id) {
    Node& n = node(id);
    ASSERT_EQ(::kill(n.pid, SIGSTOP), 0);
    n.stopped = true;
  }
  void resume(int32_t id) {
    Node& n = node(id);
    ASSERT_EQ(::kill(n.pid, SIGCONT), 0);
    n.stopped = false;
  }
  void killNode(int32_t id) {
    Node& n = node(id);
    ::kill(n.pid, SIGKILL);
    int st;
    ::waitpid(n.pid, &st, 0);
    n.pid = -1;
    n.dead = true;
  }
  // Restart a killed broker on its original port and data directory.
  void restart(int32_t id) {
    Node& n = node(id);
    ASSERT_TRUE(n.dead) << "broker " << id << " is still running";
    spawn(n, minIsr_, lagMs_);
    ASSERT_TRUE(waitFor([&] { return canConnect(n.port); }))
        << "broker " << id << " never came back on " << n.port;
  }

  int32_t portOf(int32_t id) { return node(id).port; }
  ob::Bootstrap allBrokers() {
    ob::Bootstrap b;
    for (auto& n : nodes)
      if (!n.dead) b.push_back({"127.0.0.1", n.port});
    return b;
  }
  // Ask every live broker who leads this partition. Returns 0 if nobody does.
  int32_t currentLeader(int32_t partition = 0) {
    int32_t best = 0, bestEpoch = -1;
    for (auto& n : nodes) {
      if (n.dead || n.stopped) continue;
      auto d = ob::describePartition("127.0.0.1", n.port, topic_, partition);
      if (d.err != ob::Err::OK) continue;
      if (d.value.isLeader && d.value.leaderEpoch > bestEpoch) {
        bestEpoch = d.value.leaderEpoch;
        best = d.value.brokerId;
      }
    }
    return best;
  }
  int32_t controllerSeenBy(int32_t brokerId) {
    ob::Conn c;
    if (c.connect("127.0.0.1", portOf(brokerId)) != ob::Err::OK) return 0;
    ob::Writer w;
    w.put<int32_t>(999);        // a broker id nobody uses
    w.put<int32_t>(1'000'000);  // very high epoch, so never stale
    w.put<int32_t>(0);
    auto res = c.call(ob::Api::Heartbeat, w.buf, 3000);
    if (res.err != ob::Err::OK) return 0;
    ob::Reader r(res.value.data(), res.value.size());
    if (ob::Code(r.get<int16_t>()) != ob::Code::None) return 0;
    (void)r.get<int32_t>();  // responder id
    return r.get<int32_t>();  // its view of the controller
  }
  int32_t leaderPort(int32_t partition = 0) {
    return portOf((partition % int32_t(nodes.size())) + 1);
  }
  ob::Res<ob::PartitionDesc> describe(int32_t brokerId, int32_t partition = 0) {
    return ob::describePartition("127.0.0.1", portOf(brokerId), topic_, partition);
  }

  fs::path root;
  std::string configPath, topic_;
  std::vector<Node> nodes;
  int minIsr_ = 2;
  int64_t lagMs_ = 1500;
  static int seq;
};
inline int Cluster::seq = 0;

}  // namespace obtest
