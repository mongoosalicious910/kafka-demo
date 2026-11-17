#pragma once
#include <atomic>
#include <cstdint>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "broker/broker.h"
#include "broker/control.h"
#include "broker/fetcher.h"

namespace ob {

// Single-threaded poll() event loop. One thread means the per-partition
// single-writer invariant holds with no locking at all, and parked fetches
// cost a vector entry rather than a blocked thread.
//
// poll() rather than epoll/kqueue: it is POSIX, behaves identically on Linux
// and macOS, and a 3-broker cluster never has enough sockets for the
// difference to matter.
class Server {
 public:
  Server(Broker& b) : broker_(b), fetcher_(b), control_(b) {}
  ~Server() { stop(); }

  Err listenOn(int32_t port);  // port 0 = ephemeral; read back with port()
  int32_t port() const { return port_; }
  void runLoop();                 // blocks until stop()
  Err start();                    // runLoop() on its own thread
  void stop();

 private:
  struct Conn {
    int fd = -1;
    int id = 0;
    std::vector<uint8_t> in, out;
    bool closing = false;
  };
  void acceptNew();
  bool onReadable(Conn& c);
  void drain(Conn& c);
  void queue(int connId, int32_t corrId, const std::vector<uint8_t>& body);
  void closeConn(int fd);

  Broker& broker_;
  ReplicaFetcher fetcher_;
  ControlLink control_;
  int listenFd_ = -1;
  int32_t port_ = 0;
  std::map<int, Conn> conns_;  // by fd
  int nextConnId_ = 1;
  std::atomic<bool> stop_{false};
  std::atomic<bool> running_{false};
  std::thread thread_;
};

}  // namespace ob
