#pragma once
#include <cstdint>
#include <poll.h>

#include <string>
#include <vector>

#include "broker/broker.h"

namespace ob {

// Pulls from the leader of every partition this broker follows, using the
// SAME Fetch RPC consumers use (with replicaId set).
//
// It lives inside the server's poll loop rather than on its own thread: a
// second thread appending to a Log would break the single-writer invariant
// that lets readers run lock-free.
class ReplicaFetcher {
 public:
  explicit ReplicaFetcher(Broker& b) : broker_(b) {}
  ~ReplicaFetcher();

  // Groups the partitions this broker follows by their leader.
  void build();
  void addPollFds(std::vector<pollfd>& pfds);
  void handleEvents(const pollfd* pfds, size_t n);
  void tick();  // reconnect backoff and issuing the next fetch

  int64_t appended() const { return appended_; }
  int64_t truncations() const { return truncations_; }

 private:
  struct Peer {
    int32_t brokerId = 0;
    std::string host;
    int32_t port = 0;
    std::vector<std::pair<std::string, int32_t>> parts;
    size_t cursor = 0;
    int fd = -1;
    bool connecting = false;
    bool inFlight = false;
    bool curIsTruncate = false;  // the in-flight request is OffsetForLeaderEpoch
    int32_t corrId = 0;
    std::string curTopic;
    int32_t curPart = 0;
    std::vector<uint8_t> in, out;
    int64_t nextAttemptMs = 0;
  };
  void startConnect(Peer& p);
  void drop(Peer& p, int64_t backoffMs);
  void sendNext(Peer& p);
  void onReadable(Peer& p);
  void consumeFrame(Peer& p, const uint8_t* body, size_t n);

  Broker& broker_;
  std::vector<Peer> peers_;
  int64_t appended_ = 0;
  int64_t truncations_ = 0;
};

}  // namespace ob
