#pragma once

#include "src/server/request_handler.h"
#include "src/server/server_request_handler.h"
#include "proto/raft.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <memory>
#include <unordered_map>

namespace simple_raft {

class ServerHandlerManager {
 public:
  using ServiceType = Raft::AsyncService;

  explicit ServerHandlerManager(RaftState* raftState) : raftState_(raftState) {}

  void registerService(ServiceType* service,
                       grpc::ServerCompletionQueue* completionQueue) {
    service_ = service;
    completionQueue_ = completionQueue;
    listenForConnection();
  }

  void process(void* tag, bool ok) {
    if (tag == nullptr) {
      if (ok) {
        server_utils::HandlerId id = nextId_++;
        auto tags = server_utils::makeTags(id);
        auto handler = std::make_unique<ServerRequestHandler>(
            id, std::move(pendingCtx_), std::move(pendingStream_), raftState_,
            std::move(tags));
        auto* ptr = handler.get();
        idToHandler_[id] = ptr;
        handlers_.emplace(id, std::move(handler));
        ptr->dispatch(server_utils::Operation::CONNECT, ok);
      }
      listenForConnection();
      return;
    }

    auto* handlerTag = reinterpret_cast<server_utils::HandlerTag*>(tag);
    auto op = handlerTag->op;
    auto id = handlerTag->id;

    auto it = idToHandler_.find(id);
    if (it == idToHandler_.end()) {
      return;
    }
    auto* handler = it->second;

    handler->dispatch(op, ok);

    if (handler->stopped()) {
      idToHandler_.erase(id);
      handlers_.erase(id);
    }
  }

 private:
  void listenForConnection() {
    pendingCtx_ = std::make_unique<grpc::ServerContext>();
    pendingStream_ = std::make_unique<
        grpc::ServerAsyncReaderWriter<RaftMessage, RaftMessage>>(
        pendingCtx_.get());
    service_->RequestConnect(pendingCtx_.get(), pendingStream_.get(),
                             completionQueue_, completionQueue_, nullptr);
  }

  RaftState* raftState_;
  ServiceType* service_;
  grpc::ServerCompletionQueue* completionQueue_;

  std::unique_ptr<grpc::ServerContext> pendingCtx_;
  std::unique_ptr<grpc::ServerAsyncReaderWriter<RaftMessage, RaftMessage>>
      pendingStream_;

  server_utils::HandlerId nextId_ = 1;
  std::unordered_map<server_utils::HandlerId, server_utils::RequestHandlerBase*>
      idToHandler_;
  std::unordered_map<server_utils::HandlerId,
                     std::unique_ptr<server_utils::RequestHandlerBase>>
      handlers_;
};

}  // namespace simple_raft
