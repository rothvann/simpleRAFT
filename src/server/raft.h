#pragma once

#include "src/server/async_server.h"
#include "src/server/server_handler_manager.h"
#include "src/server/raft_state.h"
#include "src/server/timer.h"

#include <chrono>
#include <memory>
#include <random>
#include <string>

namespace simple_raft {

struct TimerConfig {
  std::chrono::milliseconds electionTimeoutMin{150};
  std::chrono::milliseconds electionTimeoutMax{300};
  std::chrono::milliseconds heartbeatInterval{5};
};

class RaftServer {
 public:
  RaftServer(std::string address, RaftState* raftState,
             TimerConfig config = {})
      : address_(std::move(address)),
        raftState_(raftState),
        config_(config),
        electionTimer_([this] {
          raftState_->sendRequestVotes();
          electionTimer_.reset(randomElectionTimeout());
        }),
        heartbeatTimer_([this] {
          raftState_->sendAppendEntries();
          heartbeatTimer_.reset(config_.heartbeatInterval);
        }) {
    raftState_->resetElectionTimer_ = [this] {
      electionTimer_.reset(randomElectionTimeout());
    };
  }

  void start() {
    auto manager = std::make_shared<ServerHandlerManager>(raftState_);
    server_ = std::make_unique<server_utils::AsyncServer<ServerHandlerManager>>(
        1, address_, std::move(manager));
    server_->run();
    electionTimer_.start(randomElectionTimeout());
    heartbeatTimer_.start(config_.heartbeatInterval);
  }

 private:
  std::chrono::milliseconds randomElectionTimeout() {
    thread_local std::mt19937 rng(std::random_device{}());
    thread_local std::uniform_int_distribution<int> dist(
        static_cast<int>(config_.electionTimeoutMin.count()),
        static_cast<int>(config_.electionTimeoutMax.count()));
    return std::chrono::milliseconds(dist(rng));
  }

  std::string address_;
  RaftState* raftState_;
  TimerConfig config_;
  std::unique_ptr<server_utils::AsyncServer<ServerHandlerManager>> server_;

  Timer electionTimer_;
  Timer heartbeatTimer_;
};

}  // namespace simple_raft
