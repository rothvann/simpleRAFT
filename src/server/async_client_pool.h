#pragma once

#include "proto/raft.grpc.pb.h"
#include "src/server/client_request_handler.h"
#include "src/server/raft_message_sender.h"

#include <grpcpp/grpcpp.h>

#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace simple_raft {

class AsyncClientPool : public RaftMessageSender {
 public:
  AsyncClientPool(std::string port,
                  std::vector<std::string> ensemble,
                  int32_t self_ordinal)
      : port_(std::move(port)) {
    for (int32_t i = 0; i < static_cast<int32_t>(ensemble.size()); ++i) {
      if (i == self_ordinal) continue;
      ordinalToPeer_[i] = ensemble[static_cast<size_t>(i)];
    }
  }

  ~AsyncClientPool() {
    completionQueue_.Shutdown();
    if (ioThread_.joinable()) {
      ioThread_.join();
    }
  }

  void run() {
    ioThread_ = std::thread([&]() {
      void* tag;
      bool ok;

      while (true) {
        bool shutdown = !completionQueue_.Next(&tag, &ok);
        if (shutdown) {
          break;
        }
        process(tag, ok);
      }
    });
  }

  void write(int32_t ordinal, RaftMessage msg) override {
    auto it = ordinalToPeer_.find(ordinal);
    if (it == ordinalToPeer_.end()) {
      return;
    }
    const std::string full_addr = it->second + ":" + port_;
    auto* handler = ensureClient(full_addr);
    if (handler == nullptr) {
      return;
    }
    handler->write(std::move(msg));
  }

 private:
  ClientRequestHandler* ensureClient(const std::string& address) {
    std::lock_guard<std::mutex> lock(handlersLock_);
    auto it = connections_.find(address);
    if (it != connections_.end()) {
      return it->second.handler.get();
    }

    auto channel =
        grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    auto stub = Raft::NewStub(channel);
    auto ctx = std::make_unique<grpc::ClientContext>();

    server_utils::HandlerId id = nextId_++;
    auto tags = server_utils::makeTags(id);
    void* connectTag =
        tags[static_cast<size_t>(server_utils::Operation::CONNECT)].get();
    auto stream = stub->AsyncConnect(ctx.get(), &completionQueue_, connectTag);

    auto handler = std::make_unique<ClientRequestHandler>(
        id, std::move(ctx), std::move(stream), std::move(tags));

    auto* handlerPtr = handler.get();
    idToHandler_[id] = handlerPtr;
    idToAddress_[id] = address;
    connections_.emplace(
        address,
        Connection{std::move(channel), std::move(stub), std::move(handler)});

    return handlerPtr;
  }

  void process(void* tag, bool ok) {
    auto* handlerTag = reinterpret_cast<server_utils::HandlerTag*>(tag);
    auto op = handlerTag->op;
    auto id = handlerTag->id;

    ClientRequestHandler* handler = nullptr;
    {
      std::lock_guard<std::mutex> lock(handlersLock_);
      auto it = idToHandler_.find(id);
      if (it == idToHandler_.end()) {
        return;
      }
      handler = it->second;
    }

    handler->dispatch(op, ok);

    if (handler->stopped()) {
      std::lock_guard<std::mutex> lock(handlersLock_);
      auto addrIt = idToAddress_.find(id);
      if (addrIt != idToAddress_.end()) {
        connections_.erase(addrIt->second);
        idToAddress_.erase(addrIt);
      }
      idToHandler_.erase(id);
    }
  }

  struct Connection {
    std::shared_ptr<grpc::Channel> channel;
    std::unique_ptr<Raft::Stub> stub;
    std::unique_ptr<ClientRequestHandler> handler;
  };

  std::string port_;
  std::unordered_map<int32_t, std::string> ordinalToPeer_;
  std::unordered_map<std::string, Connection> connections_;
  grpc::CompletionQueue completionQueue_;
  std::thread ioThread_;

  std::mutex handlersLock_;
  server_utils::HandlerId nextId_ = 1;
  std::unordered_map<server_utils::HandlerId, ClientRequestHandler*> idToHandler_;
  std::unordered_map<server_utils::HandlerId, std::string> idToAddress_;
};

}  // namespace simple_raft
