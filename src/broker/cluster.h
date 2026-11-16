#pragma once
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "log/common.h"

namespace ob {

// Static cluster layout, read identically by every broker. Milestone 4
// replaces the leader fields with controller-driven election; the replica
// assignment stays.
//
// Format (one directive per line, '#' comments):
//   broker    <id> <host> <port>
//   topic     <name> <partitionCount>
//   partition <topic> <index> leader <id> replicas <id,id,id>
struct BrokerAddr {
  int32_t id = 0;
  std::string host;
  int32_t port = 0;
};

struct PartitionAssignment {
  std::string topic;
  int32_t index = 0;
  int32_t leaderId = 0;
  std::vector<int32_t> replicas;
};

struct ClusterConfig {
  std::vector<BrokerAddr> brokers;
  std::map<std::string, int32_t> topics;
  std::vector<PartitionAssignment> partitions;

  static Res<ClusterConfig> parseFile(const std::string& path);
  static Res<ClusterConfig> parse(const std::string& text);
  const BrokerAddr* broker(int32_t id) const;
  // Assignments where this broker holds a replica.
  std::vector<const PartitionAssignment*> assignmentsFor(int32_t brokerId) const;
};

}  // namespace ob
