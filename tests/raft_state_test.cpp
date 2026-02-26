#include "src/server/raft_state.h"

#include "src/server/raft_message_sender.h"

#include <gtest/gtest.h>

#include <unordered_map>
#include <utility>
#include <vector>

namespace simple_raft {
namespace {

class MockRaftMessageSender final : public RaftMessageSender {
 public:
  void write(int32_t ordinal, RaftMessage msg) override {
    outbox_[ordinal].push_back(std::move(msg));
  }

  std::vector<RaftMessage> takeAll(int32_t ordinal) {
    auto it = outbox_.find(ordinal);
    if (it == outbox_.end()) {
      return {};
    }
    auto out = std::move(it->second);
    outbox_.erase(it);
    return out;
  }

 private:
  std::unordered_map<int32_t, std::vector<RaftMessage>> outbox_;
};

void deliverAll(MockRaftMessageSender& sender,
                int32_t ordinal,
                RaftState& target) {
  auto msgs = sender.takeAll(ordinal);
  for (auto& msg : msgs) {
    target.process(msg, msg.replica_id());
  }
}

RaftState makeNode(int32_t ordinal,
                   int32_t replicas,
                   MockRaftMessageSender& sender) {
  return RaftState(std::to_string(ordinal), ordinal, replicas, sender);
}

int32_t extractRequestVoteTerm(const std::vector<RaftMessage>& msgs) {
  for (const auto& msg : msgs) {
    if (msg.has_request_votes_request()) {
      return msg.request_votes_request().term();
    }
  }
  return -1;
}

RequestVotesResponse takeVoteResponse(MockRaftMessageSender& sender,
                                      int32_t ordinal) {
  auto msgs = sender.takeAll(ordinal);
  for (const auto& msg : msgs) {
    if (msg.has_request_votes_response()) {
      return msg.request_votes_response();
    }
  }
  return RequestVotesResponse();
}

}  // namespace

TEST(RaftStateTest, ElectLeaderWithTwoVotes) {
  MockRaftMessageSender sender;
  RaftState n0 = makeNode(0, 3, sender);
  RaftState n1 = makeNode(1, 3, sender);
  RaftState n2 = makeNode(2, 3, sender);

  n0.sendRequestVotes();

  deliverAll(sender, 1, n1);
  deliverAll(sender, 2, n2);
  deliverAll(sender, 0, n0);

  EXPECT_EQ(n0.getRole(), RaftState::Role::LEADER);
}

TEST(RaftStateTest, CandidateStaysCandidateWithoutMajority) {
  MockRaftMessageSender sender;
  RaftState n0 = makeNode(0, 3, sender);
  RaftState n1 = makeNode(1, 3, sender);
  RaftState n2 = makeNode(2, 3, sender);

  n0.sendRequestVotes();

  deliverAll(sender, 1, n1);
  deliverAll(sender, 2, n2);

  EXPECT_EQ(n0.getRole(), RaftState::Role::CANDIDATE);
}

TEST(RaftStateTest, FollowerGrantsOnlyOneVotePerTerm) {
  MockRaftMessageSender sender;
  RaftState n0 = makeNode(0, 3, sender);
  RaftState n1 = makeNode(1, 3, sender);
  RaftState n2 = makeNode(2, 3, sender);

  n1.sendRequestVotes();
  const int32_t term = extractRequestVoteTerm(sender.takeAll(0));
  ASSERT_GT(term, 0);

  RequestVotesRequest req1;
  req1.set_term(term);
  req1.set_candidate_id("1");
  req1.set_last_log_index(-1);
  req1.set_last_log_term(0);

  RaftMessage msg1;
  *msg1.mutable_request_votes_request() = req1;
  msg1.set_replica_id(1);
  n0.process(msg1, 1);

  auto resp1 = takeVoteResponse(sender, 1);
  ASSERT_TRUE(resp1.vote_granted());
  ASSERT_EQ(resp1.term(), term);

  RequestVotesRequest req2;
  req2.set_term(term);
  req2.set_candidate_id("2");
  req2.set_last_log_index(-1);
  req2.set_last_log_term(0);

  RaftMessage msg2;
  *msg2.mutable_request_votes_request() = req2;
  msg2.set_replica_id(2);
  n0.process(msg2, 2);

  auto resp2 = takeVoteResponse(sender, 2);
  ASSERT_FALSE(resp2.vote_granted());
  ASSERT_EQ(resp2.term(), term);
}

TEST(RaftStateTest, LeaderStepsDownOnHigherTermAppendEntries) {
  MockRaftMessageSender sender;
  RaftState n0 = makeNode(0, 3, sender);
  RaftState n1 = makeNode(1, 3, sender);
  RaftState n2 = makeNode(2, 3, sender);

  n0.sendRequestVotes();
  deliverAll(sender, 1, n1);
  deliverAll(sender, 2, n2);
  deliverAll(sender, 0, n0);
  ASSERT_EQ(n0.getRole(), RaftState::Role::LEADER);

  AppendEntryRequest req;
  req.set_term(2);
  req.set_leader_id("1");
  req.set_prev_log_index(-1);
  req.set_prev_log_term(0);
  req.set_leader_commit(-1);

  RaftMessage msg;
  *msg.mutable_append_entry_request() = req;
  msg.set_replica_id(1);
  n0.process(msg, 1);

  EXPECT_EQ(n0.getRole(), RaftState::Role::FOLLOWER);

  RaftMessage write_msg;
  write_msg.mutable_write_request()->set_key("k3");
  write_msg.mutable_write_request()->set_value("v3");
  auto resp = n0.process(write_msg, 999);
  ASSERT_TRUE(resp.has_value());
  ASSERT_TRUE(resp->has_write_response());
  EXPECT_FALSE(resp->write_response().success());
  EXPECT_EQ(resp->write_response().leader_id(), "1");
}

TEST(RaftStateTest, ReplicatesAndAppliesCommittedEntry) {
  MockRaftMessageSender sender;
  RaftState n0 = makeNode(0, 3, sender);
  RaftState n1 = makeNode(1, 3, sender);
  RaftState n2 = makeNode(2, 3, sender);

  n0.sendRequestVotes();
  deliverAll(sender, 1, n1);
  deliverAll(sender, 2, n2);
  deliverAll(sender, 0, n0);
  ASSERT_EQ(n0.getRole(), RaftState::Role::LEADER);

  RaftMessage write_msg;
  write_msg.mutable_write_request()->set_key("k1");
  write_msg.mutable_write_request()->set_value("v1");
  auto write_resp = n0.process(write_msg, 999);
  ASSERT_TRUE(write_resp.has_value());
  ASSERT_TRUE(write_resp->has_write_response());
  EXPECT_TRUE(write_resp->write_response().success());

  n0.sendAppendEntries();
  deliverAll(sender, 1, n1);
  deliverAll(sender, 2, n2);
  deliverAll(sender, 0, n0);

  RaftMessage read_msg;
  read_msg.mutable_read_request()->set_key("k1");
  auto read_resp = n0.process(read_msg, 999);
  ASSERT_TRUE(read_resp.has_value());
  ASSERT_TRUE(read_resp->has_read_response());
  EXPECT_EQ(read_resp->read_response().value(), "v1");
}

TEST(RaftStateTest, FollowerRedirectsWriteToLeader) {
  MockRaftMessageSender sender;
  RaftState n0 = makeNode(0, 3, sender);
  RaftState n1 = makeNode(1, 3, sender);

  n0.sendRequestVotes();
  deliverAll(sender, 1, n1);
  deliverAll(sender, 0, n0);
  ASSERT_EQ(n0.getRole(), RaftState::Role::LEADER);

  n0.sendAppendEntries();
  deliverAll(sender, 1, n1);

  RaftMessage write_msg;
  write_msg.mutable_write_request()->set_key("k2");
  write_msg.mutable_write_request()->set_value("v2");
  auto resp = n1.process(write_msg, 999);
  ASSERT_TRUE(resp.has_value());
  ASSERT_TRUE(resp->has_write_response());
  EXPECT_FALSE(resp->write_response().success());
  EXPECT_EQ(resp->write_response().leader_id(), "0");
}

}  // namespace simple_raft
