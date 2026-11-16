#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "broker/server.h"

using namespace ob;

static Server* g_server = nullptr;
static void onSignal(int) {
  if (g_server) g_server->stop();
}

int main(int argc, char** argv) {
  int32_t id = 1, port = 0;
  std::string dir = "./data";
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto val = [&](const char* k) -> const char* {
      size_t n = std::strlen(k);
      return a.compare(0, n, k) == 0 ? a.c_str() + n : nullptr;
    };
    if (auto v = val("--id=")) id = std::atoi(v);
    else if (auto v = val("--port=")) port = std::atoi(v);
    else if (auto v = val("--dir=")) dir = v;
    else {
      std::fprintf(stderr, "usage: %s [--id=N] [--port=N] [--dir=PATH]\n", argv[0]);
      return 2;
    }
  }
  Broker broker(id, "127.0.0.1", port, dir);
  if (broker.openExistingTopics() != Err::OK) {
    std::fprintf(stderr, "failed to open %s\n", dir.c_str());
    return 1;
  }
  Server server(broker);
  if (server.listenOn(port) != Err::OK) {
    std::fprintf(stderr, "failed to listen on %d\n", port);
    return 1;
  }
  g_server = &server;
  std::signal(SIGINT, onSignal);
  std::signal(SIGTERM, onSignal);
  std::signal(SIGPIPE, SIG_IGN);
  std::printf("broker %d listening on 127.0.0.1:%d dir=%s\n", id, server.port(), dir.c_str());
  std::fflush(stdout);
  server.runLoop();
  return 0;
}
