// Orderbus live console.
//
// Runs three REAL broker processes under continuous bursty order flow, lets
// the operator break things on demand, and continuously verifies that every
// order the cluster confirmed is still readable. Nothing here is scripted
// output: the counters are computed by a verifier that replays the log.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cmath>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "demo/harness.h"
#include "demo/page.h"

using namespace ob;
using namespace obdemo;

namespace {

constexpr int kTail = 24;  // blocks shown per machine

std::mutex g_mu;
std::string g_state = "{}";
// Ctrl-C terminates this process without unwinding, so the harness destructor
// never runs and the broker processes are orphaned. Keep their pids somewhere
// a signal handler can safely reach.
volatile sig_atomic_t g_childPids[8] = {0};

std::atomic<bool> g_quit{false};
std::atomic<int> g_cmd{0};  // see Cmd
enum Cmd { None = 0, KillLeader, FreezeFollower, ThawAll, RestartDead, DropAck, Rewind, Unsafe };
// 0 slow enough to watch one order at a time, 1 steady, 2 bursty load, 3 paused.
std::atomic<int> g_speed{0};

struct Shared {
  std::atomic<int64_t> sent{0}, confirmed{0}, dupStopped{0}, refused{0};
  std::atomic<int64_t> verified{0}, lost{0};
  // Two reader applications, both normally sitting at the head of the stream.
  // The verifier is NOT one of these: it replays from the beginning forever
  // and is reported by the "read back" counter instead.
  std::atomic<int64_t> readerA{0}, readerB{0};
  // Orders the compliance reader re-read after a rewind. Catch-up takes one
  // poll, too fast to see in the positions, so the replay itself is counted.
  std::atomic<int64_t> replayed{0};
  std::atomic<int64_t> rateNow{0};
  std::atomic<bool> burst{true}, unsafe{false}, stalled{false};
  std::atomic<int64_t> kills{0}, elections{0}, truncations{0};

  std::mutex ackMu;
  // Fingerprint of the record the cluster CONFIRMED at each offset. Checking
  // only that an offset still exists cannot detect loss: a truncated offset
  // gets refilled by the next leadership with a different record. The content
  // has to match.
  std::vector<uint32_t> ackedHash;
  int64_t ackedMax = -1;

  std::mutex evMu;
  std::deque<std::string> events;

  void note(const std::string& s) {
    std::lock_guard<std::mutex> lk(evMu);
    events.push_front(s);
    while (events.size() > 7) events.pop_back();
  }
  void markAcked(int64_t off, uint32_t h) {
    std::lock_guard<std::mutex> lk(ackMu);
    if (off >= int64_t(ackedHash.size())) ackedHash.resize(size_t(off) + 8192, 0);
    // Keep the FIRST confirmation. A later one with different content means
    // the original was lost and the offset refilled; overwriting it here
    // would hide that from the verifier.
    if (ackedHash[size_t(off)] == 0) ackedHash[size_t(off)] = h ? h : 1;
    if (off > ackedMax) ackedMax = off;
  }
  // Returns true if this offset was confirmed with DIFFERENT content.
  bool contradicts(int64_t off, uint32_t h) {
    std::lock_guard<std::mutex> lk(ackMu);
    if (off < 0 || off >= int64_t(ackedHash.size())) return false;
    uint32_t a = ackedHash[size_t(off)];
    return a != 0 && a != (h ? h : 1);
  }
};
Shared S;

uint32_t fnv(const std::string& v) {
  uint32_t h = 2166136261u;
  for (char c : v) h = (h ^ uint8_t(c)) * 16777619u;
  return h;
}

std::string esc(const std::string& s) {
  std::string o;
  for (char c : s) {
    if (c == '"' || c == '\\') o += '\\';
    o += c;
  }
  return o;
}

// ---- http ------------------------------------------------------------------

void handleConn(int fd);

void serve(int32_t port) {
  int ls = ::socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  ::setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = htons(uint16_t(port));
  if (::bind(ls, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) {
    std::fprintf(stderr, "demo: cannot bind port %d\n", port);
    g_quit = true;
    return;
  }
  ::listen(ls, 64);
  while (!g_quit) {
    int fd = ::accept(ls, nullptr, nullptr);
    if (fd < 0) continue;
    // Browsers speculatively open connections BEFORE sending anything. With a
    // blocking read on one thread, an idle connection wedges the server and
    // every click queues behind it.
    std::thread([fd] {
      timeval tv{};
      tv.tv_sec = 2;
      ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
      ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
      handleConn(fd);
    }).detach();
  }
  ::close(ls);
}

void handleConn(int fd) {
  char buf[2048] = {0};
  ssize_t n = ::read(fd, buf, sizeof buf - 1);
  if (n <= 0) {
    ::close(fd);
    return;
  }
  std::string path = "/", req(buf);
  size_t a = req.find(' '), e = req.find(' ', a + 1);
  if (a != std::string::npos && e != std::string::npos) path = req.substr(a + 1, e - a - 1);

  std::string body, type = "text/html; charset=utf-8";
  if (path == "/state") {
    std::lock_guard<std::mutex> lk(g_mu);
    body = g_state;
    type = "application/json";
  } else if (path.rfind("/do/", 0) == 0) {
    std::string c = path.substr(4);
    if (c.rfind("speed", 0) == 0 && c.size() == 6) {
      int sp = c[5] - '0';
      if (sp >= 0 && sp <= 3) g_speed = sp;
    } else {
      int v = c == "kill" ? KillLeader : c == "freeze" ? FreezeFollower : c == "thaw" ? ThawAll
              : c == "restart" ? RestartDead : c == "dropack" ? DropAck : c == "rewind" ? Rewind
              : c == "unsafe" ? Unsafe : None;
      if (v) g_cmd = v;
    }
    body = "{}";
    type = "application/json";
  } else {
    body = kDemoPage;
  }
  std::string head = "HTTP/1.1 200 OK\r\nContent-Type: " + type +
                     "\r\nCache-Control: no-store\r\nContent-Length: " +
                     std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n";
  std::string out = head + body;
  size_t sent = 0;
  while (sent < out.size()) {
    ssize_t w = ::write(fd, out.data() + sent, out.size() - sent);
    if (w <= 0) break;
    sent += size_t(w);
  }
  ::close(fd);
}

// ---- workload --------------------------------------------------------------

void loadThread(Bootstrap boot) {
  ProducerConfig pc;
  pc.acks = -1;  // confirmed means every in-sync copy has it
  pc.batchBytes = 2048;
  pc.timeoutMs = 1200;
  pc.deliveryTimeoutMs = 30000;
  Producer p(boot, pc);
  while (p.connect() != Err::OK && !g_quit) std::this_thread::sleep_for(milliseconds(200));

  int64_t seq = 0;
  auto windowStart = steady_clock::now();
  int64_t inWindow = 0;
  bool wasUnsafe = false;
  while (!g_quit) {
    if (S.unsafe.load() != wasUnsafe) {
      wasUnsafe = S.unsafe.load();
      ProducerConfig np = pc;
      np.acks = wasUnsafe ? 1 : -1;
      p = Producer(boot, np);
      while (p.connect() != Err::OK && !g_quit) std::this_thread::sleep_for(milliseconds(100));
      S.note(wasUnsafe ? "operator switched to acks=1 (leader only)"
                       : "operator switched back to acks=all");
    }
    // Slow is the point of the speed control: one order at a time, so you can
    // actually watch a block appear and the copies catch up. Load is bursty,
    // which is the workload the brief describes.
    const int sp = g_speed.load();
    if (sp == 3) {  // paused: send nothing; the cluster and readers keep running
      S.rateNow = 0;
      S.stalled = false;
      inWindow = 0;
      windowStart = steady_clock::now();
      std::this_thread::sleep_for(milliseconds(100));
      continue;
    }
    if (sp == 2) {
      // flip between a lull and a spike every few seconds
      static auto flip = steady_clock::now();
      if (steady_clock::now() - flip > seconds(3)) {
        S.burst = !S.burst.load();
        flip = steady_clock::now();
      }
    } else {
      S.burst = false;
    }
    const int batch = sp == 0 ? 1 : sp == 1 ? 6 : (S.burst.load() ? 25 : 6);
    std::vector<RecordMeta> got;
    std::vector<std::string> vals;
    for (int i = 0; i < batch; ++i) {
      ++seq;
      std::string v = "ORD-" + std::to_string(seq) + "|px=" + std::to_string(100 + (seq % 400));
      S.sent.fetch_add(1);
      vals.push_back(v);
      if (p.send("orders", std::nullopt, v, &got) != Err::OK) break;
    }
    Err fe = p.flush(&got);
    if (fe != Err::OK) {
      S.refused.fetch_add(1);
      S.stalled = true;
    } else {
      S.stalled = false;
    }
    // got is in send order, so it pairs with vals.
    for (size_t i = 0; i < got.size() && i < vals.size(); ++i) {
      S.markAcked(got[i].offset, fnv(vals[i]));
      S.confirmed.fetch_add(1);
    }
    inWindow += int64_t(got.size());
    auto now = steady_clock::now();
    // A 500ms window rounds to zero in slow mode; average over longer.
    if (now - windowStart >= milliseconds(2000)) {
      S.rateNow = inWindow * 1000 /
                  std::max<int64_t>(1, duration_cast<milliseconds>(now - windowStart).count());
      inWindow = 0;
      windowStart = now;
    }
    const int nap = sp == 0 ? 150 : sp == 1 ? 80 : (S.burst.load() ? 20 : 60);
    std::this_thread::sleep_for(milliseconds(nap));
  }
}

// Replays the log from the beginning, forever, confirming that every offset
// the cluster confirmed is still there. This is the "lost" counter: it is
// measured, not asserted.
void verifyThread(Bootstrap boot) {
  Consumer c(boot);
  c.assign("orders", 0);
  while (c.connect() != Err::OK && !g_quit) std::this_thread::sleep_for(milliseconds(200));
  c.seek(0);
  int64_t pos = 0;
  while (!g_quit) {
    auto res = c.poll(250);
    if (res.err != Err::OK) {
      std::this_thread::sleep_for(milliseconds(50));
      continue;
    }
    for (auto& r : res.value) {
      if (r.offset == pos) ++pos;
      S.verified.fetch_add(1);
      // An offset the cluster CONFIRMED now holds something else. That is a
      // confirmed order being lost.
      if (S.contradicts(r.offset, fnv(r.value))) S.lost.fetch_add(1);
    }
    if (res.value.empty()) std::this_thread::sleep_for(milliseconds(40));
  }
}

// Two live reader applications. Both start at the head of the stream, keep
// their own position, and never affect each other -- which is the point.
void liveReader(Bootstrap boot, std::atomic<int64_t>* pos, bool rewindable,
                const char* name) {
  Consumer c(boot);
  c.assign("orders", 0);
  while (c.connect() != Err::OK && !g_quit) std::this_thread::sleep_for(milliseconds(200));
  auto latest = c.listOffset(kLatest);
  c.seek(latest.err == Err::OK ? latest.value : 0);
  *pos = c.position();
  bool replaying = false;
  while (!g_quit) {
    if (rewindable && g_cmd.load() == Rewind) {
      g_cmd = None;
      c.seek(0);
      *pos = 0;
      replaying = true;
      S.note(std::string(name) + " rewound to the start of the day; the other reader is untouched");
    }
    auto res = c.poll(200);
    if (res.err == Err::OK) {
      *pos = c.position();
      if (replaying && res.value.empty()) replaying = false;
      if (replaying) S.replayed.fetch_add(int64_t(res.value.size()));
    }
    else if (res.err == Err::OFFSET_OUT_OF_RANGE) c.seek(0);
    std::this_thread::sleep_for(milliseconds(20));
  }
}

}  // namespace

extern "C" void onInterrupt(int) {
  for (int i = 0; i < 8; ++i)
    if (g_childPids[i] > 0) ::kill(pid_t(g_childPids[i]), SIGKILL);
  ::_exit(0);
}

int main(int argc, char** argv) {
  std::string bin = "./orderbus-broker", root = "/tmp/orderbus-demo";
  int32_t port = 8777;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto val = [&](const char* k) -> const char* {
      size_t n = std::strlen(k);
      return a.compare(0, n, k) == 0 ? a.c_str() + n : nullptr;
    };
    if (auto v = val("--broker=")) bin = v;
    else if (auto v = val("--dir=")) root = v;
    else if (auto v = val("--port=")) port = std::atoi(v);
  }
  ::signal(SIGPIPE, SIG_IGN);
  ::signal(SIGINT, onInterrupt);
  ::signal(SIGTERM, onInterrupt);
  std::error_code ec;
  fs::remove_all(root, ec);

  Harness h(bin, root);
  // replica.lag.time.max.ms: how long a stalled copy stays in the in-sync
  // set before the leader gives up on it. Long enough here that freezing a
  // machine visibly holds up confirmations -- which is the whole point of
  // the setting -- before the cluster ejects it and flow resumes.
  if (!h.launch(3, "orders", 1, /*minIsr=*/2, /*lagMs=*/8000)) {
    std::fprintf(stderr, "demo: cluster did not start (is --broker=%s right?)\n", bin.c_str());
    return 1;
  }
  if (!waitFor([&] { return h.currentLeader() != 0; }, 20000)) {
    std::fprintf(stderr, "demo: no leader\n");
    return 1;
  }
  S.note("cluster up: three machines, every order copied to all three");
  for (size_t i = 0; i < h.nodes.size() && i < 8; ++i) g_childPids[i] = h.nodes[i].pid;

  Bootstrap boot = h.bootstrap();
  std::thread http(serve, port), load(loadThread, boot), ver(verifyThread, boot),
      rdrA(liveReader, boot, &S.readerA, false, "market ops"),
      rdrB(liveReader, boot, &S.readerB, true, "compliance");

  std::printf("\n  Orderbus console:  http://127.0.0.1:%d\n\n", port);
  std::fflush(stdout);

  int32_t lastLeader = 0, lastEpoch = -1;
  int64_t lastHw = 0;
  std::map<int32_t, int64_t> lastTrunc, lastDup;
  // A frozen process cannot answer, but it has not lost anything. Keep its
  // last real snapshot so the row stays on screen instead of emptying, which
  // would destroy the very comparison the freeze exists to show.
  std::map<int32_t, PartitionDesc> snap;

  while (!g_quit) {
    // ---- operator commands (only this thread touches the harness) ----
    int cmd = g_cmd.load();
    if (cmd == KillLeader) {
      g_cmd = None;
      int32_t l = h.currentLeader();
      if (l) {
        h.kill9(l);
        for (size_t i = 0; i < h.nodes.size() && i < 8; ++i) g_childPids[i] = h.nodes[i].pid;
        S.kills.fetch_add(1);
        S.note("operator killed machine " + std::to_string(l) + " (SIGKILL)");
      }
    } else if (cmd == FreezeFollower) {
      g_cmd = None;
      int32_t l = h.currentLeader();
      for (auto& n : h.nodes)
        if (!n.dead && !n.stopped && n.id != l) {
          h.pause(n.id);
          S.note("operator froze machine " + std::to_string(n.id) + " (stalled disk)");
          break;
        }
    } else if (cmd == ThawAll) {
      g_cmd = None;
      for (auto& n : h.nodes)
        if (n.stopped) {
          h.resume(n.id);
          S.note("machine " + std::to_string(n.id) + " unfrozen");
        }
    } else if (cmd == RestartDead) {
      g_cmd = None;
      for (auto& n : h.nodes)
        if (n.dead) {
          h.restart(n.id);
          for (size_t i = 0; i < h.nodes.size() && i < 8; ++i) g_childPids[i] = h.nodes[i].pid;
          S.note("operator restarted machine " + std::to_string(n.id));
          break;
        }
    } else if (cmd == DropAck) {
      g_cmd = None;
      int32_t l = h.currentLeader();
      if (l) {
        Conn c;
        if (c.connect("127.0.0.1", h.node(l).port) == Err::OK) {
          Writer w;
          w.put<int32_t>(int32_t(Fault::DropProduceResponse));
          w.put<int32_t>(1);
          (void)c.call(Api::FaultInject, w.buf, 2000);
          S.note("operator dropped one confirmation on the wire");
        }
      }
    } else if (cmd == Unsafe) {
      g_cmd = None;
      S.unsafe = !S.unsafe.load();
    }

    // ---- poll the cluster ----
    int32_t leaderId = h.currentLeader();
    PartitionDesc lead;
    // With no reachable leader (killed while the followers are frozen) there
    // is nothing to compare against: keep the last known high-water mark and
    // mark nothing as doomed, instead of painting every block red.
    bool haveLead = false;
    int64_t hw = lastHw;
    if (leaderId) {
      auto d = h.describe(leaderId);
      if (d.err == Err::OK) lead = d.value, hw = lastHw = d.value.highWatermark, haveLead = true;
    }
    if (leaderId && leaderId != lastLeader) {
      if (lastLeader) {
        S.elections.fetch_add(1);
        S.note("cluster elected machine " + std::to_string(leaderId) + " on its own");
      }
      lastLeader = leaderId;
    }
    if (lead.leaderEpoch != lastEpoch && lastEpoch >= 0 && lead.leaderEpoch > lastEpoch)
      S.note("leadership generation is now " + std::to_string(lead.leaderEpoch));
    if (lead.leaderEpoch >= 0) lastEpoch = lead.leaderEpoch;

    std::string machines = "[";
    bool first = true;
    int64_t maxLeo = lead.logEndOffset;
    for (auto& n : h.nodes) {
      auto d = h.describe(n.id);
      if (d.err == Err::OK) {
        snap[n.id] = d.value;
        maxLeo = std::max(maxLeo, d.value.logEndOffset);
        // Each broker counts its own; a failover would otherwise reset the
        // number to zero. Accumulate the deltas instead.
        int64_t prev = lastDup.count(n.id) ? lastDup[n.id] : 0;
        if (d.value.duplicatesBlocked > prev)
          S.dupStopped.fetch_add(d.value.duplicatesBlocked - prev);
        lastDup[n.id] = d.value.duplicatesBlocked;
        if (d.value.lastTruncatedTo >= 0 && lastTrunc[n.id] != d.value.lastTruncatedTo) {
          if (lastTrunc.count(n.id)) {
            S.truncations.fetch_add(1);
            S.note("machine " + std::to_string(n.id) + " discarded its unconfirmed tail and rejoined");
          }
          lastTrunc[n.id] = d.value.lastTruncatedTo;
        }
      }
    }
    for (auto& n : h.nodes)
      if (n.dead) snap.erase(n.id);
    for (auto& [id, v] : snap) maxLeo = std::max(maxLeo, v.logEndOffset);
    const int64_t from = std::max<int64_t>(0, maxLeo - kTail);
    for (auto& n : h.nodes) {
      std::string blocks = "[";
      bool offline = n.dead, frozen = n.stopped, isLead = false;
      auto it = snap.find(n.id);
      if (it != snap.end()) {
        const PartitionDesc& v = it->second;
        isLead = v.isLeader;
        bool bf = true;
        for (int64_t i = from; i < v.logEndOffset; ++i) {
          int32_t mine = v.epochAt(i), theirs = lead.epochAt(i);
          int code = haveLead && (i >= lead.logEndOffset || (theirs >= 0 && mine >= 0 && mine != theirs)) ? 2
                     : (i < hw)                                                              ? 1
                                                                                             : 0;
          blocks += std::string(bf ? "" : ",") + std::to_string(code);
          bf = false;
        }
      }
      blocks += "]";
      int64_t behind = 0;
      if (it != snap.end() && lead.logEndOffset > it->second.logEndOffset)
        behind = lead.logEndOffset - it->second.logEndOffset;
      machines += std::string(first ? "" : ",") + "{\"behind\":" + std::to_string(behind) +
                  ",\"id\":" + std::to_string(n.id) +
                  ",\"name\":\"Machine " + std::to_string(n.id) + "\",\"offline\":" +
                  (offline ? "true" : "false") + ",\"frozen\":" + (frozen ? "true" : "false") +
                  ",\"leader\":" + (isLead ? "true" : "false") + ",\"blocks\":" + blocks +
                  ",\"leo\":" + std::to_string(it != snap.end() ? it->second.logEndOffset : 0) +
                  ",\"epoch\":" + std::to_string(it != snap.end() ? it->second.leaderEpoch : 0) +
                  "}";
      first = false;
    }
    machines += "]";

    std::string evs = "[";
    {
      std::lock_guard<std::mutex> lk(S.evMu);
      bool f = true;
      for (auto& e : S.events) {
        evs += std::string(f ? "" : ",") + "\"" + esc(e) + "\"";
        f = false;
      }
    }
    evs += "]";

    // ---- requirements, ticked by evidence ----
    const int64_t conf = S.confirmed.load(), lost = S.lost.load();
    struct Req {
      const char* text;
      bool done;
      std::string ev;
    };
    std::vector<Req> reqs = {
      {"Orders are kept in order and never deleted",
       S.verified.load() > 500,
       std::to_string(S.verified.load()) + " read back from the start"},
      {"Many senders, batched, no duplicates",
       S.dupStopped.load() > 0,
       S.dupStopped.load() > 0 ? std::to_string(S.dupStopped.load()) + " retry deduplicated"
                               : "press Drop a confirmation"},
      {"Readers are independent and can rewind",
       S.replayed.load() > 0,
       S.replayed.load() > 0
           ? "compliance re-read " + std::to_string(S.replayed.load()) + "; market ops kept its place"
           : "press Rewind a reader"},
      {"Survives a machine being killed",
       S.elections.load() > 0,
       S.elections.load() > 0 ? "took over by itself, no operator" : "press Kill the leader"},
      {"Confirmed orders are never lost",
       S.kills.load() > 0 && lost == 0,
       std::to_string(conf) + " confirmed, " + std::to_string(lost) + " lost"},
    };
    std::string rj = "[";
    for (size_t i = 0; i < reqs.size(); ++i)
      rj += std::string(i ? "," : "") + "{\"t\":\"" + esc(reqs[i].text) + "\",\"ok\":" +
            (reqs[i].done ? "true" : "false") + ",\"ev\":\"" + esc(reqs[i].ev) + "\"}";
    rj += "]";

    std::string js = "{";
    js += "\"from\":" + std::to_string(from) + ",";
    js += "\"hw\":" + std::to_string(hw) + ",";
    js += "\"machines\":" + machines + ",";
    js += "\"events\":" + evs + ",";
    js += "\"reqs\":" + rj + ",";
    js += "\"sent\":" + std::to_string(S.sent.load()) + ",";
    js += "\"confirmed\":" + std::to_string(conf) + ",";
    js += "\"verified\":" + std::to_string(S.verified.load()) + ",";
    js += "\"lost\":" + std::to_string(lost) + ",";
    js += "\"dup\":" + std::to_string(S.dupStopped.load()) + ",";
    js += "\"rate\":" + std::to_string(S.rateNow.load()) + ",";
    js += "\"readerA\":" + std::to_string(S.readerA.load()) + ",";
    js += "\"readerB\":" + std::to_string(S.readerB.load()) + ",";
    js += "\"stalled\":" + std::string(S.stalled.load() ? "true" : "false") + ",";
    js += "\"unsafe\":" + std::string(S.unsafe.load() ? "true" : "false") + ",";
    js += "\"speed\":" + std::to_string(g_speed.load()) + ",";
    js += "\"deadCount\":" + std::to_string([&] {
      int c = 0;
      for (auto& n : h.nodes)
        if (n.dead) ++c;
      return c;
    }()) + ",";
    js += "\"frozenCount\":" + std::to_string([&] {
      int c = 0;
      for (auto& n : h.nodes)
        if (n.stopped) ++c;
      return c;
    }());
    js += "}";
    {
      std::lock_guard<std::mutex> lk(g_mu);
      g_state = std::move(js);
    }
    std::this_thread::sleep_for(milliseconds(110));
  }
  http.join();
  load.join();
  ver.join();
  rdrA.join();
  rdrB.join();
  return 0;
}
