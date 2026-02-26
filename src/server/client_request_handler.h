#pragma once

#include "proto/raft.pb.h"
#include "proto/raft.grpc.pb.h"
#include "src/server/request_handler.h"

#include <grpcpp/grpcpp.h>

#include <memory>

namespace simple_raft {

class ClientRequestHandler
    : public server_utils::RequestHandler<
          RaftMessage, RaftMessage,
          grpc::ClientAsyncReaderWriter<RaftMessage, RaftMessage>,
          grpc::ClientContext> {
 public:
  using Base = server_utils::RequestHandler<
      RaftMessage, RaftMessage,
      grpc::ClientAsyncReaderWriter<RaftMessage, RaftMessage>,
      grpc::ClientContext>;

  ClientRequestHandler(
      server_utils::HandlerId id,
      std::unique_ptr<grpc::ClientContext> ctx,
      std::unique_ptr<grpc::ClientAsyncReaderWriter<RaftMessage, RaftMessage>> stream,
      std::array<std::unique_ptr<server_utils::HandlerTag>, 4> tags)
      : Base(id, std::move(ctx), std::move(stream), std::move(tags)) {}

  void handleRead(bool ok) override {}
  void handleWrite(bool ok) override {}
  void handleFinish(bool ok) override {}

 private:
};

}  // namespace simple_raft
