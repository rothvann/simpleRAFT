#pragma once

#include "proto/raft.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <functional>
#include <memory>
#include <string>

namespace simple_raft {

class RaftClient {
 public:
  RaftClient();
  explicit RaftClient(std::string addr);
  explicit RaftClient(std::shared_ptr<grpc::Channel> channel);

  bool write(const std::string& key, const std::string& value,
             std::string* leader_id = nullptr);
  bool read(const std::string& key, std::string* value,
            std::string* leader_id = nullptr);

 private:
  void setTargetAddress(const std::string& addr);
  static std::string resolveLeaderAddress(const std::string& current_addr,
                                          const std::string& leader_id);
  bool performWithRetry(
      const std::function<bool(grpc::ClientReaderWriter<RaftMessage, RaftMessage>*,
                               std::string&,
                               std::string*)>& op,
      std::string* leader_id,
      std::string* value);
  std::string initialTargetAddress() const;

  std::string addr_;
  std::string leader_hint_;
  std::unique_ptr<Raft::Stub> stub_;
};

}  // namespace simple_raft
