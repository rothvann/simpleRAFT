#pragma once

#include "proto/raft.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <memory>
#include <string>

namespace simple_raft {

class RaftClient {
 public:
  explicit RaftClient(std::shared_ptr<grpc::Channel> channel);

  bool write(const std::string& key, const std::string& value,
             std::string* leader_id = nullptr);
  bool read(const std::string& key, std::string* value,
            std::string* leader_id = nullptr);

 private:
  std::unique_ptr<Raft::Stub> stub_;
};

}  // namespace simple_raft
