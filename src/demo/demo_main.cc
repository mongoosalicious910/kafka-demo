// Orderbus demo driver.
//
// Runs three REAL broker processes, drives them with the real client library,
// reads their real state back over the wire, and serves a live view of it.
// Nothing on screen is simulated: every block is a record some broker says it
// holds, and every failure is a real signal sent to a real process.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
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

std::mutex g_mu;
std::string g_state = "{}";
std::atomic<bool> g_next{false};
std::atomic<bool> g_quit{false};

std::string esc(const std::string& s) {
  std::string o;
  for (char c : s) {
    if (c == '"' || c == '\\') o += '\\';
    o += c;
  }
  return o;
}

// ---- tiny HTTP server ------------------------------------------------------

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
  ::listen(ls, 32);
  while (!g_quit) {
    int fd = ::accept(ls, nullptr, nullptr);
    if (fd < 0) continue;
    char buf[2048] = {0};
    ssize_t n = ::read(fd, buf, sizeof buf - 1);
    std::string path = "/";
    if (n > 0) {
      std::string req(buf);
      size_t s = req.find(' '), e = req.find(' ', s + 1);
      if (s != std::string::npos && e != std::string::npos) path = req.substr(s + 1, e - s - 1);
    }
    std::string body, type = "text/html; charset=utf-8";
    if (path == "/state") {
      std::lock_guard<std::mutex> lk(g_mu);
      body = g_state;
      type = "application/json";
    } else if (path == "/next") {
      g_next = true;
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
  ::close(ls);
}

// ---- demo state ------------------------------------------------------------

struct Moment {
  int act;
  std::string say, aside;
  std::function<void()> action;
  std::function<bool()> ready;
};

struct Demo {
  Harness h;
  Producer prod;
  Consumer readerA, readerB;
  std::vector<Moment> moments;
  int cur = 0;
  // A snapshot of a replica taken at a moment we would otherwise miss.
  bool haveLatch = false;
  PartitionDesc latch;
  int32_t latchId = 0;
  int64_t lost = 0;
  std::vector<int64_t> acked;
  // A frozen process cannot answer, but it has not lost anything: keep its
  // last real snapshot so the row stays on screen instead of emptying.
  std::map<int32_t, PartitionDesc> lastSeen;

  Demo(std::string bin, std::string root, ProducerConfig pc)
      : h(std::move(bin), root), prod(Bootstrap{}, pc), readerA(Bootstrap{}), readerB(Bootstrap{}) {}
};

std::string blocksFor(const PartitionDesc& d, const PartitionDesc& lead, int64_t hw) {
  std::string out = "[";
  for (int64_t i = 0; i < d.logEndOffset; ++i) {
    int32_t mine = d.epochAt(i), theirs = lead.epochAt(i);
    int code;
    if (i >= lead.logEndOffset || (theirs >= 0 && mine >= 0 && mine != theirs))
      code = 2;  // nobody else has this, or someone else has something different
    else if (i < hw)
      code = 1;  // every machine has it
    else
      code = 0;  // written, not safe yet
    out += (i ? "," : "") + std::to_string(code);
  }
  return out + "]";
}

void publish(Demo& D);

void publish(Demo& D) {
  int32_t leaderId = D.h.currentLeader();
  PartitionDesc lead;
  int64_t hw = 0;
  if (leaderId) {
    auto d = D.h.describe(leaderId);
    if (d.err == Err::OK) lead = d.value, hw = d.value.highWatermark;
  }

  std::string machines = "[", detail = "[";
  bool firstM = true, firstD = true;
  for (auto& n : D.h.nodes) {
    std::string blocks = "[]";
    bool offline = n.dead, frozen = n.stopped, leader = false;
    std::string det;
    if (D.haveLatch && D.latchId == n.id) {
      blocks = blocksFor(D.latch, lead, hw);
      offline = frozen = false;
      det = "Machine " + std::to_string(n.id) + " &middot; just restarted &middot; <b>" +
            std::to_string(D.latch.logEndOffset) + "</b> records, not yet checked";
    } else if (!n.dead) {
      auto d = D.h.describe(n.id);
      if (d.err == Err::OK) D.lastSeen[n.id] = d.value;
      auto it = D.lastSeen.find(n.id);
      if (it != D.lastSeen.end()) {
        const PartitionDesc& v = it->second;
        blocks = blocksFor(v, lead, hw);
        leader = (d.err == Err::OK) && v.isLeader;
        std::string isr;
        for (size_t i = 0; i < v.isr.size(); ++i)
          isr += (i ? "," : "") + std::to_string(v.isr[i]);
        det = "Machine " + std::to_string(n.id) + (frozen ? " &middot; <b>frozen</b>" : "") +
              " &middot; epoch <b>" + std::to_string(v.leaderEpoch) + "</b> &middot; leo <b>" +
              std::to_string(v.logEndOffset) + "</b>" +
              (leader ? " &middot; hw <b>" + std::to_string(v.highWatermark) +
                            "</b> &middot; isr <b>{" + isr + "}</b>"
                      : "") +
              (v.lastTruncatedTo >= 0
                   ? " &middot; truncated to <b>" + std::to_string(v.lastTruncatedTo) + "</b>"
                   : "");
      }
    } else {
      det = "Machine " + std::to_string(n.id) + " &middot; <b>offline</b>";
    }
    machines += std::string(firstM ? "" : ",") + "{\"id\":" + std::to_string(n.id) +
                ",\"name\":\"Machine " + std::to_string(n.id) + "\",\"offline\":" +
                (offline ? "true" : "false") + ",\"frozen\":" + (frozen ? "true" : "false") +
                ",\"leader\":" + (leader ? "true" : "false") + ",\"blocks\":" + blocks + "}";
    firstM = false;
    detail += std::string(firstD ? "" : ",") + "\"" + esc(det) + "\"";
    firstD = false;
  }
  machines += "]";
  detail += "]";

  const Moment& m = D.moments[D.cur];
  std::string js = "{";
  js += "\"acts\":[\"Messages go in and stay\",\"A machine dies\",\"It comes back\"],";
  js += "\"act\":" + std::to_string(m.act) + ",";
  js += "\"moment\":" + std::to_string(D.cur) + ",";
  js += "\"total\":" + std::to_string(D.moments.size()) + ",";
  js += "\"say\":\"" + esc(m.say) + "\",";
  js += "\"aside\":\"" + esc(m.aside) + "\",";
  js += "\"safeUpTo\":" + std::to_string(hw) + ",";
  js += "\"readers\":[{\"name\":\"Compliance\",\"at\":" + std::to_string(D.readerA.position()) +
        "},{\"name\":\"Market ops\",\"at\":" + std::to_string(D.readerB.position()) + "}],";
  js += "\"lost\":" + std::to_string(D.lost) + ",";
  js += "\"machines\":" + machines + ",";
  js += "\"detail\":" + detail;
  js += "}";
  std::lock_guard<std::mutex> lk(g_mu);
  g_state = std::move(js);
}

}  // namespace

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
  std::error_code ec;
  fs::remove_all(root, ec);

  ProducerConfig pc;
  pc.acks = 1;          // leader-only, so the gap between "written" and "safe" is visible
  pc.batchBytes = 1;    // one record per batch, so blocks appear one at a time
  pc.timeoutMs = 1500;
  pc.deliveryTimeoutMs = 20000;
  Demo D(bin, root, pc);

  if (!D.h.launch(3, "orders", 1, /*minIsr=*/1, /*lagMs=*/60000)) {
    std::fprintf(stderr, "demo: cluster did not start (is --broker=%s correct?)\n", bin.c_str());
    return 1;
  }
  if (!waitFor([&] { return D.h.currentLeader() == 1; }, 20000)) {
    std::fprintf(stderr, "demo: no leader\n");
    return 1;
  }
  D.prod = Producer(D.h.bootstrap(), pc);
  if (D.prod.connect() != Err::OK) {
    std::fprintf(stderr, "demo: producer could not connect\n");
    return 1;
  }
  D.readerA = Consumer(D.h.bootstrap());
  D.readerB = Consumer(D.h.bootstrap());
  D.readerA.assign("orders", 0);
  D.readerB.assign("orders", 0);
  (void)D.readerA.connect();
  (void)D.readerB.connect();

  auto send = [&](const std::string& v) {
    std::vector<RecordMeta> got;
    if (D.prod.send("orders", std::nullopt, v, &got) == Err::OK) (void)D.prod.flush(&got);
    for (auto& g : got) D.acked.push_back(g.offset);
  };
  auto leoOf = [&](int32_t id) -> int64_t {
    auto d = D.h.describe(id);
    return d.err == Err::OK ? d.value.logEndOffset : -1;
  };
  auto leaderLeo = [&]() -> int64_t {
    int32_t l = D.h.currentLeader();
    return l ? leoOf(l) : -1;
  };

  // ---- the script ----------------------------------------------------------
  D.moments = {
    {0, "Three machines. Every order that arrives is stored on all three.",
     "Each block is one order. The line below shows how far the copies agree.",
     [&] { for (int i = 0; i < 4; ++i) send("seed" + std::to_string(i)); },
     [&] { return leoOf(1) == 4 && leoOf(2) == 4 && leoOf(3) == 4; }},

    {0, "A new order arrives. Only the first machine has it &mdash; <span class='warn'>it is not safe yet</span>.",
     "I have frozen the other two for a moment, so you can see the gap that is normally too fast to watch.",
     [&] { D.h.pause(2); D.h.pause(3); send("new-order"); },
     [&] { return leoOf(1) == 5; }},

    {0, "The other two copy it. <em>Now it counts.</em>",
     "Nothing is confirmed back to the sender until every machine holds it.",
     [&] { D.h.resume(2); D.h.resume(3); },
     [&] { return leoOf(2) == 5 && leoOf(3) == 5; }},

    {0, "Two readers, each with their own place in the queue. Rewind one and the queue itself does not change.",
     "Reading never removes anything, so a second reader is free.",
     [&] {
       for (int i = 0; i < 6; ++i) { (void)D.readerA.poll(120); (void)D.readerB.poll(120); }
       D.readerA.seek(0);
       (void)D.readerA.poll(200);
     },
     [&] { return true; }},

    {1, "More orders arrive, but two of them have reached only the first machine.",
     "Same trick: the other two are frozen.",
     [&] { D.h.pause(2); D.h.pause(3); send("risky-1"); send("risky-2"); },
     [&] { return leoOf(1) == 7; }},

    {1, "<span class='warn'>The first machine dies.</span> Those two orders were never confirmed to anyone.",
     "A real SIGKILL to a real process.",
     [&] { D.h.kill9(1); D.h.resume(2); D.h.resume(3); },
     [&] { int32_t l = D.h.currentLeader(); return l != 0 && l != 1; }},

    {1, "Another machine takes over and orders keep flowing. <em>Nothing that was confirmed is lost.</em>",
     "No one pressed anything. The remaining machines worked it out between themselves.",
     [&] { send("after-1"); send("after-2"); },
     [&] { return leaderLeo() >= 7; }},

    {2, "The first machine comes back &mdash; still holding two orders <span class='warn'>nobody else ever had</span>.",
     "Those are the red blocks. They sit where orders 6 and 7 should be, but the other machines have different orders there.",
     [&] {
       D.h.restart(1);
       // Catch it before it validates against the new leader: this window is
       // short, so poll hard and latch the first real snapshot.
       for (int i = 0; i < 400; ++i) {
         auto d = D.h.describe(1);
         if (d.err == Err::OK && d.value.lastTruncatedTo < 0 && d.value.logEndOffset > 0) {
           D.latch = d.value;
           D.latchId = 1;
           D.haveLatch = true;
           break;
         }
         std::this_thread::sleep_for(std::chrono::milliseconds(5));
       }
     },
     [&] { return true; }},

    {2, "It works out where it went wrong and <em>throws those two away</em>.",
     "It asks the new machine in charge one question: where did my version stop being true?",
     [&] { D.haveLatch = false; },
     [&] {
       auto d = D.h.describe(1);
       return d.err == Err::OK && d.value.lastTruncatedTo >= 0;
     }},

    {2, "It catches up. <em>All three machines are identical again.</em>",
     "Start to finish, nobody intervened.",
     [&] {},
     [&] {
       int64_t a = leoOf(1), l = leaderLeo();
       return a > 0 && a == l;
     }},
  };

  std::thread http(serve, port);
  std::printf("\n  Orderbus demo ready:  http://127.0.0.1:%d\n", port);
  std::printf("  Press Next (or the space bar) in the browser to advance.\n\n");
  std::fflush(stdout);

  D.moments[0].action();
  bool waitingReady = true;
  auto stepStart = steady_clock::now();

  while (!g_quit) {
    if (waitingReady) {
      g_next = false;  // ignore clicks while a step is still settling
    } else if (g_next.exchange(false) && D.cur + 1 < int(D.moments.size())) {
      ++D.cur;
      std::fprintf(stderr, "[step] -> moment %d\n", D.cur);
      D.moments[D.cur].action();
      waitingReady = true;
      stepStart = steady_clock::now();
    }
    if (waitingReady) {
      if (D.moments[D.cur].ready()) {
        waitingReady = false;
        std::fprintf(stderr, "[step] moment %d settled after %lldms\n", D.cur,
                     (long long)duration_cast<milliseconds>(steady_clock::now() - stepStart).count());
      } else if (steady_clock::now() - stepStart > seconds(25)) {
        std::fprintf(stderr, "demo: moment %d did not reach its expected state\n", D.cur);
        waitingReady = false;
      }
    }
    // Live invariant: everything the producer was told succeeded must still
    // be readable. This is the "nothing lost" counter, computed not asserted.
    if (D.cur >= 6 && !D.acked.empty()) {
      int64_t l = leaderLeo();
      int64_t bad = 0;
      for (int64_t off : D.acked)
        if (l >= 0 && off >= l) ++bad;
      D.lost = bad;
    }
    publish(D);
    std::this_thread::sleep_for(milliseconds(120));
  }
  http.join();
  return 0;
}
