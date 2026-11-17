#pragma once
#include <poll.h>

#include <cstdint>
#include <string>
#include <vector>

#include "broker/broker.h"

namespace ob {

// One non-blocking connection to every other broker, carrying Heartbeat.
//
// Heartbeat is both the liveness signal and the metadata channel: whichever
// responder claims to be controller returns the leadership map in its reply,
// so there is no separate push protocol to get wrong. Lives in the server's
// poll loop for the same reason the replica fetcher does.
class ControlLink {
 public:
  explicit ControlLink(Broker& b) : broker_(b) {}
  ~ControlLink();
  void build();
  void addPollFds(std::vector<pollfd>& pfds);
  void handleEvents(const pollfd* pfds, size_t n);
  void tick();

 private:
  struct Peer {
    int32_t brokerId = 0;
    std::string host;
    int32_t port = 0;
    int fd = -1;
    bool connecting = false;
    bool inFlight = false;
    int32_t corrId = 0;
    std::vector<uint8_t> in, out;
    int64_t nextAttemptMs = 0;
    int64_t lastSentMs = 0;
  };
  void startConnect(Peer& p);
  void drop(Peer& p, int64_t backoffMs);
  void sendHeartbeat(Peer& p);
  void onReadable(Peer& p);
  void consumeFrame(Peer& p, const uint8_t* body, size_t n);
  void flush(Peer& p);

  Broker& broker_;
  std::vector<Peer> peers_;
};

}  // namespace ob
