#pragma once

#include "proto/raft.pb.h"

#include <string>
#include <vector>

namespace simple_raft {

class RaftMessageSender {
 public:
  virtual ~RaftMessageSender() = default;
  virtual void write(int32_t ordinal, RaftMessage msg) = 0;
};

}  // namespace simple_raft
