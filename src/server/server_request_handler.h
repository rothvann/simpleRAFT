#pragma once

#include "src/server/request_handler.h"
#include "src/server/raft_state.h"
#include "proto/raft.pb.h"
#include "proto/raft.grpc.pb.h"

#include <grpcpp/grpcpp.h>
#include <iostream>

namespace simple_raft {

class ServerRequestHandler
    : public server_utils::RequestHandler<
          RaftMessage, RaftMessage,
          grpc::ServerAsyncReaderWriter<RaftMessage, RaftMessage>,
          grpc::ServerContext> {
 public:
  using Base = server_utils::RequestHandler<
      RaftMessage, RaftMessage,
      grpc::ServerAsyncReaderWriter<RaftMessage, RaftMessage>,
      grpc::ServerContext>;

  ServerRequestHandler(
      server_utils::HandlerId id,
      std::unique_ptr<grpc::ServerContext> ctx,
      std::unique_ptr<grpc::ServerAsyncReaderWriter<RaftMessage, RaftMessage>> stream,
      RaftState* raftState,
      std::array<std::unique_ptr<server_utils::HandlerTag>, 4> tags)
      : Base(id, std::move(ctx), std::move(stream), std::move(tags)),
        raftState_(raftState) {}

  void handleRead(bool ok) override {
    if (ok) {
      const auto& msg = getMessage();
      const char* type = msg.has_append_entry_request()  ? "AppendEntryRequest"
                       : msg.has_append_entry_response() ? "AppendEntryResponse"
                       : msg.has_request_votes_request() ? "RequestVotesRequest"
                       : msg.has_request_votes_response()? "RequestVotesResponse"
                       : msg.has_write_request()         ? "WriteRequest"
                       : msg.has_read_request()          ? "ReadRequest"
                       :                                   "Unknown";
      std::cerr << "[recv] " << type << " from " << extractPeerIpv4() << "\n";
      auto resp = raftState_->process(msg, msg.replica_id());
      if (resp.has_value()) {
        write(std::move(*resp));
      }
    }
  }

  void handleWrite(bool ok) override {}
  void handleFinish(bool ok) override {}

 private:
  std::string extractPeerIpv4() const {
    const std::string peer = ctx_->peer();  // e.g. "ipv4:127.0.0.1:54321"
    const std::string prefix = "ipv4:";
    if (peer.rfind(prefix, 0) == 0) {
      const std::string rest = peer.substr(prefix.size());
      const auto colon = rest.rfind(':');
      if (colon != std::string::npos) {
        return rest.substr(0, colon);
      }
      return rest;
    }
    return peer;
  }

  RaftState* raftState_;
};

}  // namespace simple_raft
