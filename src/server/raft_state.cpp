#include "src/server/raft_state.h"

#include <algorithm>
#include <iostream>

namespace simple_raft {

// ── Construction / setup ─────────────────────────────────────────────────────

RaftState::RaftState(std::string id,
                     int32_t ordinal,
                     int32_t numReplicas,
                     RaftMessageSender& sender)
    : id_(std::move(id)), ordinal_(ordinal), sender_(sender) {
  peerOrdinals_.reserve(static_cast<size_t>(numReplicas > 0 ? numReplicas - 1 : 0));
  for (int32_t i = 0; i < numReplicas; ++i) {
    if (i == ordinal_) continue;
    peerOrdinals_.push_back(i);
  }
}

// ── Public interface ──────────────────────────────────────────────────────────

std::optional<RaftMessage> RaftState::process(const RaftMessage& msg,
                                              int32_t sender_ordinal) {
  if (msg.has_append_entry_request()) {
    handleAppendEntriesRequest(msg.append_entry_request(),
                               sender_ordinal);
    return std::nullopt;
  }
  if (msg.has_append_entry_response()) {
    handleAppendEntriesResponse(msg.append_entry_response(),
                                sender_ordinal);
    return std::nullopt;
  }
  if (msg.has_request_votes_request()) {
    handleRequestVoteRequest(msg.request_votes_request(),
                             sender_ordinal);
    return std::nullopt;
  }
  if (msg.has_request_votes_response()) {
    handleRequestVoteResponse(msg.request_votes_response(),
                              sender_ordinal);
    return std::nullopt;
  }
  if (msg.has_write_request()) {
    WriteResponse resp = handleWriteRequest(msg.write_request());
    RaftMessage out;
    *out.mutable_write_response() = std::move(resp);
    out.set_replica_id(ordinal_);
    return out;
  }
  if (msg.has_read_request()) {
    ReadResponse resp = handleReadRequest(msg.read_request());
    RaftMessage out;
    *out.mutable_read_response() = std::move(resp);
    out.set_replica_id(ordinal_);
    return out;
  }
  return std::nullopt;
}

RaftState::Role RaftState::getRole() const {
  std::lock_guard<std::mutex> lock(stateMutex_);
  return role_;
}

void RaftState::setRole(Role role) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  role_ = role;
}

// ── Outbound RPCs (leader-initiated) ─────────────────────────────────────────

void RaftState::sendAppendEntries() {
  std::lock_guard<std::mutex> lock(stateMutex_);
  if (role_ != Role::LEADER) return;
  AppendEntryRequest req;
  req.set_term(currentTerm_);
  req.set_leader_id(id_);
  req.set_leader_commit(commitIndex_);

  const int64_t lastIndex = static_cast<int64_t>(log_.size()) - 1;
  for (int32_t peerOrdinal : peerOrdinals_) {
    int64_t nextIdx = lastIndex + 1;
    auto it = nextIndex_.find(peerOrdinal);
    if (it != nextIndex_.end()) {
      nextIdx = it->second;
    }

    const int64_t prevIndex = nextIdx - 1;
    req.set_prev_log_index(prevIndex);
    req.set_prev_log_term(prevIndex >= 0
                              ? log_[static_cast<size_t>(prevIndex)].term()
                              : 0);

    req.clear_entries();
    for (int64_t i = nextIdx; i <= lastIndex; ++i) {
      *req.add_entries() = log_[static_cast<size_t>(i)];
    }

    RaftMessage msg;
    *msg.mutable_append_entry_request() = req;
    msg.set_replica_id(ordinal_);
    sendTo(peerOrdinal, std::move(msg));
  }
}

void RaftState::sendRequestVotes() {
  std::lock_guard<std::mutex> lock(stateMutex_);
  if (role_ == Role::LEADER) return;
  currentTerm_ += 1;
  role_ = Role::CANDIDATE;
  votedFor_ = id_;
  votesGranted_.clear();
  votesGranted_.insert(ordinal_);

  RequestVotesRequest req;
  req.set_term(currentTerm_);
  req.set_candidate_id(id_);
  const int64_t lastIndex = static_cast<int64_t>(log_.size()) - 1;
  req.set_last_log_index(lastIndex);
  req.set_last_log_term(lastIndex >= 0
                            ? log_[static_cast<size_t>(lastIndex)].term()
                            : 0);

  RaftMessage msg;
  *msg.mutable_request_votes_request() = req;
  msg.set_replica_id(ordinal_);
  broadcast(msg);
}

// ── AppendEntries ─────────────────────────────────────────────────────────────

void RaftState::handleAppendEntriesRequest(const AppendEntryRequest& req,
                                           int32_t sender_ordinal) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  AppendEntryResponse resp;
  resp.set_term(currentTerm_);
  resp.set_success(false);

  if (req.term() < currentTerm_) {
    sendAppendEntriesResponse(sender_ordinal, resp);
    return;
  }

  // Valid leader heard from — reset election timer.
  if (resetElectionTimer_) resetElectionTimer_();

  if (req.term() > currentTerm_) {
    currentTerm_ = req.term();
    role_ = Role::FOLLOWER;
    votedFor_.clear();
    resp.set_term(currentTerm_);
  }
  leaderId_ = req.leader_id();

  if (!logMatches(req.prev_log_index(), req.prev_log_term())) {
    sendAppendEntriesResponse(sender_ordinal, resp);
    return;
  }

  appendEntries(req.prev_log_index(), req.entries());

  if (req.leader_commit() > commitIndex_) {
    const int64_t lastIndex = static_cast<int64_t>(log_.size()) - 1;
    commitIndex_ = std::min(req.leader_commit(), lastIndex);
    applyCommittedLocked();
  }

  resp.set_success(true);
  sendAppendEntriesResponse(sender_ordinal, resp);
}

void RaftState::handleAppendEntriesResponse(const AppendEntryResponse& resp,
                                            int32_t sender_ordinal) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  if (role_ != Role::LEADER) {
    return;
  }
  if (resp.term() > currentTerm_) {
    currentTerm_ = resp.term();
    role_ = Role::FOLLOWER;
    votedFor_.clear();
    return;
  }

  const int64_t lastIndex = static_cast<int64_t>(log_.size()) - 1;
  if (resp.success()) {
    matchIndex_[sender_ordinal] = lastIndex;
    nextIndex_[sender_ordinal] = lastIndex + 1;
  } else {
    auto it = nextIndex_.find(sender_ordinal);
    if (it == nextIndex_.end()) {
      nextIndex_[sender_ordinal] = lastIndex;
    } else if (it->second > 0) {
      it->second -= 1;
    }
    return;
  }

  advanceCommitIndexLocked();
}

bool RaftState::logMatches(int64_t prevIndex, int32_t prevTerm) const {
  if (prevIndex < 0) return true;
  if (prevIndex >= static_cast<int64_t>(log_.size())) return false;
  return log_[static_cast<size_t>(prevIndex)].term() == prevTerm;
}

void RaftState::appendEntries(
    int64_t prevIndex,
    const google::protobuf::RepeatedPtrField<LogEntry>& entries) {
  size_t insertPos = static_cast<size_t>(prevIndex + 1);
  size_t i = 0;
  while (i < entries.size() && insertPos + i < log_.size()) {
    if (log_[insertPos + i].term() != entries.Get(static_cast<int>(i)).term()) {
      log_.erase(log_.begin() + static_cast<long>(insertPos + i), log_.end());
      break;
    }
    ++i;
  }
  for (; i < static_cast<size_t>(entries.size()); ++i) {
    log_.push_back(entries.Get(static_cast<int>(i)));
  }
}

void RaftState::advanceCommitIndexLocked() {
  if (role_ != Role::LEADER) return;

  const int64_t lastIndex = static_cast<int64_t>(log_.size()) - 1;
  for (int64_t N = lastIndex; N > commitIndex_; --N) {
    int replicas = 1;
    for (int32_t peerOrdinal : peerOrdinals_) {
      auto it = matchIndex_.find(peerOrdinal);
      if (it != matchIndex_.end() && it->second >= N) {
        ++replicas;
      }
    }
    if (replicas > static_cast<int>(peerOrdinals_.size()) / 2 &&
        log_[static_cast<size_t>(N)].term() == currentTerm_) {
      commitIndex_ = N;
      applyCommittedLocked();
      break;
    }
  }
}

void RaftState::applyCommittedLocked() {
  while (lastApplied_ < commitIndex_) {
    ++lastApplied_;
    const auto& entry = log_[static_cast<size_t>(lastApplied_)];
    kvStore_[entry.key()] = entry.value();
  }
}

// ── RequestVote ───────────────────────────────────────────────────────────────

void RaftState::handleRequestVoteRequest(const RequestVotesRequest& req,
                                         int32_t sender_ordinal) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  RequestVotesResponse resp;
  resp.set_term(currentTerm_);
  resp.set_vote_granted(false);

  if (req.term() < currentTerm_) {
    sendRequestVoteResponse(sender_ordinal, resp);
    return;
  }

  if (req.term() > currentTerm_) {
    currentTerm_ = req.term();
    votedFor_.clear();
    role_ = Role::FOLLOWER;
    resp.set_term(currentTerm_);
  }

  const bool upToDate = isCandidateLogUpToDate(req.last_log_index(),
                                               req.last_log_term());
  if ((votedFor_.empty() || votedFor_ == req.candidate_id()) && upToDate) {
    votedFor_ = req.candidate_id();
    resp.set_vote_granted(true);
    if (resetElectionTimer_) resetElectionTimer_();
  }

  sendRequestVoteResponse(sender_ordinal, resp);
}

void RaftState::handleRequestVoteResponse(const RequestVotesResponse& resp,
                                          int32_t sender_ordinal) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  if (role_ != Role::CANDIDATE) return;
  if (resp.term() > currentTerm_) {
    currentTerm_ = resp.term();
    role_ = Role::FOLLOWER;
    votedFor_.clear();
    votesGranted_.clear();
    return;
  }
  if (!resp.vote_granted() || resp.term() != currentTerm_) return;

  votesGranted_.insert(sender_ordinal);
  const int majority = static_cast<int>(peerOrdinals_.size()) / 2 + 1;
  if (static_cast<int>(votesGranted_.size()) >= majority) {
    role_ = Role::LEADER;
    leaderId_ = id_;
    nextIndex_.clear();
    matchIndex_.clear();
    const int64_t next = static_cast<int64_t>(log_.size());
    for (int32_t peerOrdinal : peerOrdinals_) {
      nextIndex_[peerOrdinal] = next;
      matchIndex_[peerOrdinal] = -1;
    }
  }
}

bool RaftState::isCandidateLogUpToDate(int64_t candidateLastIndex,
                                       int32_t candidateLastTerm) const {
  const int64_t lastIndex = static_cast<int64_t>(log_.size()) - 1;
  const int32_t lastTerm =
      lastIndex >= 0 ? log_[static_cast<size_t>(lastIndex)].term() : 0;
  if (candidateLastTerm != lastTerm) return candidateLastTerm > lastTerm;
  return candidateLastIndex >= lastIndex;
}

// ── Client requests ───────────────────────────────────────────────────────────

WriteResponse RaftState::handleWriteRequest(const WriteRequest& req) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  WriteResponse resp;
  resp.set_success(false);
  resp.set_leader_id(role_ == Role::LEADER ? id_ : leaderId_);

  if (role_ != Role::LEADER) {
    return resp;
  }

  LogEntry entry;
  entry.set_term(currentTerm_);
  entry.set_key(req.key());
  entry.set_value(req.value());
  log_.push_back(std::move(entry));

  resp.set_success(true);
  return resp;
}

ReadResponse RaftState::handleReadRequest(const ReadRequest& req) {
  std::lock_guard<std::mutex> lock(stateMutex_);
  ReadResponse resp;
  resp.set_leader_id(role_ == Role::LEADER ? id_ : leaderId_);
  auto it = kvStore_.find(req.key());
  if (it != kvStore_.end()) {
    resp.set_value(it->second);
  } else {
    resp.set_value("");
  }
  return resp;
}

// ── Network helpers ───────────────────────────────────────────────────────────

void RaftState::sendTo(int32_t ordinal, RaftMessage msg) {
  sender_.write(ordinal, std::move(msg));
}

void RaftState::broadcast(const RaftMessage& msg) {
  for (int32_t peerOrdinal : peerOrdinals_) {
    sendTo(peerOrdinal, RaftMessage(msg));
  }
}

void RaftState::sendAppendEntriesResponse(int32_t sender_ordinal,
                                          const AppendEntryResponse& resp) {
  RaftMessage msg;
  *msg.mutable_append_entry_response() = resp;
  msg.set_replica_id(ordinal_);
  sendTo(sender_ordinal, std::move(msg));
}

void RaftState::sendRequestVoteResponse(int32_t sender_ordinal,
                                        const RequestVotesResponse& resp) {
  RaftMessage msg;
  *msg.mutable_request_votes_response() = resp;
  msg.set_replica_id(ordinal_);
  sendTo(sender_ordinal, std::move(msg));
}

void RaftState::sendWriteResponse(int32_t sender_ordinal,
                                  const WriteResponse& resp) {
  RaftMessage msg;
  *msg.mutable_write_response() = resp;
  msg.set_replica_id(ordinal_);
  sendTo(sender_ordinal, std::move(msg));
}

void RaftState::sendReadResponse(int32_t sender_ordinal,
                                 const ReadResponse& resp) {
  RaftMessage msg;
  *msg.mutable_read_response() = resp;
  msg.set_replica_id(ordinal_);
  sendTo(sender_ordinal, std::move(msg));
}

}  // namespace simple_raft
