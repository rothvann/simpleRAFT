#pragma once

#include "proto/raft.pb.h"
#include "src/server/raft_message_sender.h"

#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <vector>

namespace simple_raft {

class RaftState {
 public:
  enum class Role {
    FOLLOWER = 0,
    CANDIDATE = 1,
    LEADER = 2,
  };

  RaftState(std::string id,
            int32_t ordinal,
            int32_t numReplicas,
            RaftMessageSender& sender);

  std::optional<RaftMessage> process(const RaftMessage& msg,
                                     int32_t sender_ordinal);
  Role getRole() const;
  void setRole(Role role);
  void sendAppendEntries();
  void sendRequestVotes();

  // Called by the timer layer when a valid leader/candidate is heard from.
  std::function<void()> resetElectionTimer_;

 private:
  std::string id_;
  std::vector<int32_t> peerOrdinals_;
  int32_t ordinal_ = -1;
  Role role_ = Role::FOLLOWER;
  int32_t currentTerm_ = 0;
  std::string votedFor_;
  std::string leaderId_;
  std::vector<LogEntry> log_;
  int64_t commitIndex_ = -1;
  int64_t lastApplied_ = -1;
  std::unordered_map<std::string, std::string> kvStore_;
  std::unordered_set<int32_t> votesGranted_;
  std::unordered_map<int32_t, int64_t> nextIndex_;
  std::unordered_map<int32_t, int64_t> matchIndex_;
  RaftMessageSender& sender_;
  mutable std::mutex stateMutex_;

  void handleAppendEntriesRequest(const AppendEntryRequest& req,
                                  int32_t sender_ordinal);
  bool logMatches(int64_t prevIndex, int32_t prevTerm) const;
  void appendEntries(int64_t prevIndex,
                     const google::protobuf::RepeatedPtrField<LogEntry>& entries);
  void handleRequestVoteRequest(const RequestVotesRequest& req,
                                int32_t sender_ordinal);
  void handleAppendEntriesResponse(const AppendEntryResponse& resp,
                                   int32_t sender_ordinal);
  void handleRequestVoteResponse(const RequestVotesResponse& resp,
                                 int32_t sender_ordinal);
  WriteResponse handleWriteRequest(const WriteRequest& req);
  ReadResponse handleReadRequest(const ReadRequest& req);
  bool isCandidateLogUpToDate(int64_t candidateLastIndex,
                              int32_t candidateLastTerm) const;
  void sendRequestVoteResponse(int32_t sender_ordinal,
                               const RequestVotesResponse& resp);
  void sendAppendEntriesResponse(int32_t sender_ordinal,
                                 const AppendEntryResponse& resp);
  void sendTo(int32_t ordinal, RaftMessage msg);
  void broadcast(const RaftMessage& msg);
  void sendWriteResponse(int32_t sender_ordinal,
                         const WriteResponse& resp);
  void sendReadResponse(int32_t sender_ordinal,
                        const ReadResponse& resp);
  void applyCommittedLocked();
  void advanceCommitIndexLocked();
};

}  // namespace simple_raft
