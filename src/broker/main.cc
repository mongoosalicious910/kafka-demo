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
  int32_t id = 0;
  std::string dir, configPath;
  BrokerConfig cfg;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto val = [&](const char* k) -> const char* {
      size_t n = std::strlen(k);
      return a.compare(0, n, k) == 0 ? a.c_str() + n : nullptr;
    };
    if (auto v = val("--id=")) id = std::atoi(v);
    else if (auto v = val("--dir=")) dir = v;
    else if (auto v = val("--config=")) configPath = v;
    else if (auto v = val("--min-isr=")) cfg.minInsyncReplicas = std::atoi(v);
    else if (auto v = val("--lag-ms=")) cfg.replicaLagTimeMaxMs = std::atoll(v);
    else {
      std::fprintf(stderr,
                   "usage: %s --id=N --config=PATH [--dir=PATH] [--min-isr=N] [--lag-ms=N]\n",
                   argv[0]);
      return 2;
    }
  }
  if (id <= 0 || configPath.empty()) {
    std::fprintf(stderr, "--id and --config are required\n");
    return 2;
  }
  if (dir.empty()) dir = "./data-" + std::to_string(id);

  auto cc = ClusterConfig::parseFile(configPath);
  if (cc.err != Err::OK) {
    std::fprintf(stderr, "bad cluster config %s\n", configPath.c_str());
    return 1;
  }
  const BrokerAddr* self = cc.value.broker(id);
  if (!self) {
    std::fprintf(stderr, "broker %d is not in the cluster config\n", id);
    return 1;
  }

  Broker broker(id, dir, std::move(cc.value), cfg);
  if (Err e = broker.openPartitions(); e != Err::OK) {
    std::fprintf(stderr, "failed to open partitions in %s (err %d)\n", dir.c_str(), int(e));
    return 1;
  }
  Server server(broker);
  if (server.listenOn(self->port) != Err::OK) {
    std::fprintf(stderr, "failed to listen on %d\n", self->port);
    return 1;
  }
  g_server = &server;
  std::signal(SIGINT, onSignal);
  std::signal(SIGTERM, onSignal);
  std::signal(SIGPIPE, SIG_IGN);
  std::printf("broker %d listening on %s:%d dir=%s\n", id, self->host.c_str(), server.port(),
              dir.c_str());
  std::fflush(stdout);
  server.runLoop();
  return 0;
}
