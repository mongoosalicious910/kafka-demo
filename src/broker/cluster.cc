#include "broker/cluster.h"

#include <fstream>
#include <sstream>

namespace ob {

static std::vector<int32_t> parseIds(const std::string& csv) {
  std::vector<int32_t> out;
  std::stringstream ss(csv);
  std::string tok;
  while (std::getline(ss, tok, ','))
    if (!tok.empty()) out.push_back(std::stoi(tok));
  return out;
}

Res<ClusterConfig> ClusterConfig::parse(const std::string& text) {
  ClusterConfig c;
  std::stringstream in(text);
  std::string line;
  while (std::getline(in, line)) {
    if (auto h = line.find('#'); h != std::string::npos) line.resize(h);
    std::stringstream ls(line);
    std::string kind;
    if (!(ls >> kind)) continue;
    try {
      if (kind == "broker") {
        BrokerAddr b;
        if (!(ls >> b.id >> b.host >> b.port)) return {Err::INVALID_CONFIG, {}};
        c.brokers.push_back(b);
      } else if (kind == "topic") {
        std::string name;
        int32_t n = 0;
        if (!(ls >> name >> n) || n <= 0) return {Err::INVALID_CONFIG, {}};
        c.topics[name] = n;
      } else if (kind == "partition") {
        PartitionAssignment p;
        std::string kLeader, kReplicas, ids;
        if (!(ls >> p.topic >> p.index >> kLeader >> p.leaderId >> kReplicas >> ids))
          return {Err::INVALID_CONFIG, {}};
        if (kLeader != "leader" || kReplicas != "replicas") return {Err::INVALID_CONFIG, {}};
        p.replicas = parseIds(ids);
        if (p.replicas.empty()) return {Err::INVALID_CONFIG, {}};
        c.partitions.push_back(std::move(p));
      } else {
        return {Err::INVALID_CONFIG, {}};
      }
    } catch (...) {
      return {Err::INVALID_CONFIG, {}};
    }
  }
  if (c.brokers.empty() || c.partitions.empty()) return {Err::INVALID_CONFIG, {}};
  // Every replica and leader must name a declared broker.
  for (auto& p : c.partitions) {
    if (!c.broker(p.leaderId)) return {Err::INVALID_CONFIG, {}};
    for (int32_t r : p.replicas)
      if (!c.broker(r)) return {Err::INVALID_CONFIG, {}};
  }
  return {Err::OK, std::move(c)};
}

Res<ClusterConfig> ClusterConfig::parseFile(const std::string& path) {
  std::ifstream f(path);
  if (!f) return {Err::IO, {}};
  std::stringstream ss;
  ss << f.rdbuf();
  return parse(ss.str());
}

const BrokerAddr* ClusterConfig::broker(int32_t id) const {
  for (auto& b : brokers)
    if (b.id == id) return &b;
  return nullptr;
}

std::vector<const PartitionAssignment*> ClusterConfig::assignmentsFor(int32_t brokerId) const {
  std::vector<const PartitionAssignment*> out;
  for (auto& p : partitions)
    for (int32_t r : p.replicas)
      if (r == brokerId) {
        out.push_back(&p);
        break;
      }
  return out;
}

}  // namespace ob
