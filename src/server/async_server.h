#pragma once

#include <grpcpp/grpcpp.h>
#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <thread>
#include <vector>

namespace server_utils {

template <typename Manager>
class AsyncServer {
 public:
  AsyncServer(size_t numIoThreads, const std::string& serverAddress,
              std::shared_ptr<Manager> requestHandlerManager)
      : serverAddress_(serverAddress),
        numIoThreads_(numIoThreads),
        requestHandlerManager_(requestHandlerManager),
        service_() {
    init();
  }

  ~AsyncServer() {
    server_->Shutdown(std::chrono::system_clock::now());

    for (auto& completionQueue : completionQueues_) {
      completionQueue->Shutdown();
    }
    for (auto& t : ioThreadPool_) t.join();
  }

  void run() {
    server_ = builder_.BuildAndStart();
    for (size_t i = 0; i < numIoThreads_; i++) {
      ioThreadPool_.emplace_back([&, i]() {
        void* tag;
        bool ok;

        auto* completionQueue = completionQueues_[i].get();
        requestHandlerManager_->registerService(&service_, completionQueue);
        while (true) {
          bool shutdown = !completionQueue->Next(&tag, &ok);

          if (shutdown) {
            break;
          }

          requestHandlerManager_->process(tag, ok);
        }
      });
    }
  }

 private:
  void init() {
    builder_.AddListeningPort(serverAddress_,
                              grpc::InsecureServerCredentials());
    builder_.RegisterService(&service_);

    for (size_t i = 0; i < numIoThreads_; i++) {
      auto cq = builder_.AddCompletionQueue();
      completionQueues_.emplace_back(std::move(cq));
    }
  }

  std::string serverAddress_;
  size_t numIoThreads_;
  std::vector<std::thread> ioThreadPool_;
  std::shared_ptr<Manager> requestHandlerManager_;
  typename Manager::ServiceType service_;

  grpc::ServerBuilder builder_;

  std::vector<std::unique_ptr<grpc::ServerCompletionQueue>> completionQueues_;
  std::unique_ptr<grpc::Server> server_;
};

}  // namespace server_utils
