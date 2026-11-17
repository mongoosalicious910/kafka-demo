#include "proto/protocol.h"

namespace ob {

Code codeOf(Err e) {
  switch (e) {
    case Err::OK: return Code::None;
    case Err::OFFSET_OUT_OF_RANGE: return Code::OffsetOutOfRange;
    case Err::INVALID_BATCH: return Code::InvalidBatch;
    case Err::BATCH_TOO_LARGE: return Code::BatchTooLarge;
    case Err::INVALID_CONFIG: return Code::InvalidRequest;
    case Err::IO: return Code::IoError;
  }
  return Code::Unknown;
}

const char* codeName(Code c) {
  switch (c) {
    case Code::None: return "NONE";
    case Code::Unknown: return "UNKNOWN";
    case Code::OffsetOutOfRange: return "OFFSET_OUT_OF_RANGE";
    case Code::InvalidBatch: return "INVALID_BATCH";
    case Code::BatchTooLarge: return "BATCH_TOO_LARGE";
    case Code::UnknownTopicOrPartition: return "UNKNOWN_TOPIC_OR_PARTITION";
    case Code::TopicAlreadyExists: return "TOPIC_ALREADY_EXISTS";
    case Code::IoError: return "IO_ERROR";
    case Code::InvalidRequest: return "INVALID_REQUEST";
    case Code::NotEnoughReplicas: return "NOT_ENOUGH_REPLICAS";
    case Code::NotLeaderOrFollower: return "NOT_LEADER_OR_FOLLOWER";
    case Code::StaleBrokerEpoch: return "STALE_BROKER_EPOCH";
    case Code::NotController: return "NOT_CONTROLLER";
    case Code::OutOfOrderSequence: return "OUT_OF_ORDER_SEQUENCE_NUMBER";
    case Code::InvalidProducerEpoch: return "INVALID_PRODUCER_EPOCH";
    case Code::UnknownProducerId: return "UNKNOWN_PRODUCER_ID";
    case Code::RequestTimedOut: return "REQUEST_TIMED_OUT";
  }
  return "?";
}

}  // namespace ob
